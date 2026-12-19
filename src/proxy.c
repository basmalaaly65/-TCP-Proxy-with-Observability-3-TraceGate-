#include "proxy.h"
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>

/* Tag pointer LSB to distinguish client_fd (0) vs upstream_fd (1) in epoll_event. */
#define TG_EV_TAG_LISTEN   ((void *)0x1)
#define TG_EV_ENCODE(c, is_up) ((void *)(((uintptr_t)(c)) | ((uintptr_t)((is_up) ? 1 : 0))))
#define TG_EV_CONN(ptr)        ((tg_conn_t *)(((uintptr_t)(ptr)) & ~(uintptr_t)1))
#define TG_EV_IS_UP(ptr)       ((((uintptr_t)(ptr)) & 1U) != 0)

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static void epoll_mod_or_add(int epfd, int fd, uint32_t events, void *tag, bool add) {
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events   = events;
    ev.data.ptr = tag;
    if (add) {
        (void)epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev);
    } else {
        if (epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &ev) != 0 && errno == ENOENT) {
            (void)epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev);
        }
    }
}

static void close_pipes(tg_conn_t *c) {
    if (c->pipe_c2u[0] >= 0) { close(c->pipe_c2u[0]); c->pipe_c2u[0] = -1; }
    if (c->pipe_c2u[1] >= 0) { close(c->pipe_c2u[1]); c->pipe_c2u[1] = -1; }
    if (c->pipe_u2c[0] >= 0) { close(c->pipe_u2c[0]); c->pipe_u2c[0] = -1; }
    if (c->pipe_u2c[1] >= 0) { close(c->pipe_u2c[1]); c->pipe_u2c[1] = -1; }
    c->pipe_c2u_len = 0;
    c->pipe_u2c_len = 0;
}

static void update_ringbuf_gauge(tg_proxy_t *p) {
    size_t total = 0;
    for (tg_conn_t *it = p->conns_head; it; it = it->next) {
        total += tg_ringbuf_len(&it->c2u) + tg_ringbuf_len(&it->u2c);
    }
    pthread_mutex_lock(&p->metrics->lock);
    p->metrics->current_ringbuf_bytes = total;
    if (total > p->metrics->peak_ringbuf_bytes) {
        p->metrics->peak_ringbuf_bytes = total;
    }
    pthread_mutex_unlock(&p->metrics->lock);
}

static void conn_list_add(tg_proxy_t *p, tg_conn_t *c) {
    c->prev = NULL;
    c->next = p->conns_head;
    if (p->conns_head) p->conns_head->prev = c;
    p->conns_head = c;
}

static void conn_list_remove(tg_proxy_t *p, tg_conn_t *c) {
    if (c->prev) c->prev->next = c->next;
    else p->conns_head = c->next;
    if (c->next) c->next->prev = c->prev;
    c->prev = NULL;
    c->next = NULL;
}

static void conn_update_events(tg_proxy_t *p, tg_conn_t *c) {
    if (c->state == TG_CONN_CONNECTING) {
        if (c->upstream_fd >= 0) {
            epoll_mod_or_add(p->epoll_fd, c->upstream_fd, EPOLLOUT | EPOLLERR | EPOLLHUP,
                             TG_EV_ENCODE(c, true), false);
        }
        return;
    }

    uint32_t c_ev = EPOLLERR | EPOLLHUP;
    uint32_t u_ev = EPOLLERR | EPOLLHUP;

    if (c->use_zero_copy) {
        if (!c->client_eof && c->pipe_c2u_len < TG_RINGBUF_CAP) c_ev |= EPOLLIN | EPOLLRDHUP;
        if (c->pipe_u2c_len > 0) c_ev |= EPOLLOUT;

        if (!c->upstream_eof && c->pipe_u2c_len < TG_RINGBUF_CAP) u_ev |= EPOLLIN | EPOLLRDHUP;
        if (c->pipe_c2u_len > 0) u_ev |= EPOLLOUT;
    } else {
        /* Explicit backpressure: disarm both EPOLLIN and EPOLLRDHUP when buffer is full
         * to prevent level-triggered EPOLLRDHUP busy-spinning at 100% CPU. */
        if (!c->client_eof && !tg_ringbuf_is_full(&c->c2u)) c_ev |= EPOLLIN | EPOLLRDHUP;
        else if (!c->client_eof && tg_ringbuf_is_full(&c->c2u) && !c->hit_backpressure) {
            c->hit_backpressure = true;
            pthread_mutex_lock(&p->metrics->lock);
            p->metrics->backpressure_events++;
            pthread_mutex_unlock(&p->metrics->lock);
        }

        if (!tg_ringbuf_is_empty(&c->u2c)) c_ev |= EPOLLOUT;

        if (!c->upstream_eof && !tg_ringbuf_is_full(&c->u2c)) u_ev |= EPOLLIN | EPOLLRDHUP;
        else if (!c->upstream_eof && tg_ringbuf_is_full(&c->u2c) && !c->hit_backpressure) {
            c->hit_backpressure = true;
            pthread_mutex_lock(&p->metrics->lock);
            p->metrics->backpressure_events++;
            pthread_mutex_unlock(&p->metrics->lock);
        }

        if (!tg_ringbuf_is_empty(&c->c2u)) u_ev |= EPOLLOUT;
    }

    if (c->client_fd >= 0) {
        epoll_mod_or_add(p->epoll_fd, c->client_fd, c_ev, TG_EV_ENCODE(c, false), false);
    }
    if (c->upstream_fd >= 0) {
        epoll_mod_or_add(p->epoll_fd, c->upstream_fd, u_ev, TG_EV_ENCODE(c, true), false);
    }
}

static void flush_deferred_frees(tg_proxy_t *p) {
    while (p->free_head) {
        tg_conn_t *c = p->free_head;
        p->free_head = c->free_next;
        free(c);
    }
}

static void conn_close(tg_proxy_t *p, tg_conn_t *c, const char *reason) {
    if (c->closed) return;
    c->closed = true;
    conn_list_remove(p, c);

    if (c->client_fd >= 0) {
        epoll_ctl(p->epoll_fd, EPOLL_CTL_DEL, c->client_fd, NULL);
        close(c->client_fd);
        c->client_fd = -1;
    }
    if (c->upstream_fd >= 0) {
        epoll_ctl(p->epoll_fd, EPOLL_CTL_DEL, c->upstream_fd, NULL);
        close(c->upstream_fd);
        c->upstream_fd = -1;
    }
    close_pipes(c);

    uint64_t duration_us = (tg_now_ns() - c->created_ns) / 1000ULL;
    tg_hdr_record(&p->metrics->hdr_e2e, duration_us);

    tg_conn_record_t rec;
    memset(&rec, 0, sizeof(rec));
    rec.id               = c->id;
    rec.ts_ms            = tg_wall_ms();
    rec.bytes_in         = c->bytes_in;
    rec.bytes_out        = c->bytes_out;
    rec.connect_rtt_us   = c->connect_rtt_us;
    rec.ttfb_us          = c->ttfb_us;
    rec.duration_us      = duration_us;
    rec.used_zero_copy   = c->use_zero_copy;
    rec.hit_backpressure = c->hit_backpressure;
    rec.anomaly_flag     = c->anomaly_flag;
    snprintf(rec.client_addr, sizeof(rec.client_addr), "%s", c->client_addr);
    snprintf(rec.close_reason, sizeof(rec.close_reason), "%s", reason ? reason : "eof");

    pthread_mutex_lock(&p->metrics->lock);
    if (p->metrics->active_conns > 0) p->metrics->active_conns--;
    if (c->backend_idx >= 0 && (size_t)c->backend_idx < p->metrics->balancer.count) {
        snprintf(rec.backend_name, sizeof(rec.backend_name), "%s",
                 p->metrics->balancer.items[c->backend_idx].name);
        rec.backend_port = p->metrics->balancer.items[c->backend_idx].port;
        tg_balancer_on_conn_close(&p->metrics->balancer, c->backend_idx, c->bytes_in, c->bytes_out);
    } else {
        snprintf(rec.backend_name, sizeof(rec.backend_name), "none");
    }
    pthread_mutex_unlock(&p->metrics->lock);

    tg_metrics_push_record(p->metrics, &rec);

    tg_ringbuf_free(&c->c2u);
    tg_ringbuf_free(&c->u2c);

    /* Defer free(c) until the end of the current epoll_wait batch to avoid UAF/ABA. */
    c->free_next = p->free_head;
    p->free_head = c;
}

static int start_upstream_connect(tg_proxy_t *p, tg_conn_t *c) {
    uint64_t now_ms = tg_now_ms();
    uint64_t now_ns = tg_now_ns();

    pthread_mutex_lock(&p->metrics->lock);
    int idx = tg_balancer_pick_excluding(&p->metrics->balancer, now_ms, now_ns, c->tried_mask);
    if (idx < 0) {
        p->metrics->rejected_no_backend++;
        pthread_mutex_unlock(&p->metrics->lock);
        return -1;
    }
    if (idx < 32) {
        c->tried_mask |= (1U << idx);
    }
    char host[64];
    uint16_t port = p->metrics->balancer.items[idx].port;
    snprintf(host, sizeof(host), "%s", p->metrics->balancer.items[idx].host);
    tg_balancer_on_conn_start(&p->metrics->balancer, idx);
    pthread_mutex_unlock(&p->metrics->lock);

    int ufd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (ufd < 0) {
        pthread_mutex_lock(&p->metrics->lock);
        tg_balancer_on_conn_failure(&p->metrics->balancer, idx, tg_now_ms());
        tg_balancer_on_conn_close(&p->metrics->balancer, idx, 0, 0);
        pthread_mutex_unlock(&p->metrics->lock);
        return -1;
    }

    int one = 1;
    setsockopt(ufd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
        close(ufd);
        pthread_mutex_lock(&p->metrics->lock);
        tg_balancer_on_conn_failure(&p->metrics->balancer, idx, tg_now_ms());
        tg_balancer_on_conn_close(&p->metrics->balancer, idx, 0, 0);
        pthread_mutex_unlock(&p->metrics->lock);
        return -1;
    }

    c->backend_idx      = idx;
    c->upstream_fd      = ufd;
    c->connect_start_ns = tg_now_ns();
    c->last_active_ms   = tg_now_ms();

    int rc = connect(ufd, (struct sockaddr *)&addr, sizeof(addr));
    if (rc == 0) {
        c->state = TG_CONN_RELAYING;
        c->connect_rtt_us = (tg_now_ns() - c->connect_start_ns) / 1000ULL;
        tg_hdr_record(&p->metrics->hdr_connect, c->connect_rtt_us);
        pthread_mutex_lock(&p->metrics->lock);
        tg_balancer_on_conn_success(&p->metrics->balancer, idx);
        tg_balancer_on_rtt_sample(&p->metrics->balancer, idx, c->connect_rtt_us, tg_now_ns());
        pthread_mutex_unlock(&p->metrics->lock);
        epoll_mod_or_add(p->epoll_fd, ufd, EPOLLIN | EPOLLRDHUP | EPOLLERR | EPOLLHUP,
                         TG_EV_ENCODE(c, true), true);
        epoll_mod_or_add(p->epoll_fd, c->client_fd, EPOLLIN | EPOLLRDHUP | EPOLLERR | EPOLLHUP,
                         TG_EV_ENCODE(c, false), true);
        return 0;
    }
    if (errno == EINPROGRESS) {
        c->state = TG_CONN_CONNECTING;
        epoll_mod_or_add(p->epoll_fd, ufd, EPOLLOUT | EPOLLERR | EPOLLHUP,
                         TG_EV_ENCODE(c, true), true);
        return 0;
    }

    close(ufd);
    c->upstream_fd = -1;
    c->backend_idx = -1;
    pthread_mutex_lock(&p->metrics->lock);
    tg_balancer_on_conn_failure(&p->metrics->balancer, idx, tg_now_ms());
    tg_balancer_on_conn_close(&p->metrics->balancer, idx, 0, 0);
    pthread_mutex_unlock(&p->metrics->lock);
    return -1;
}

static bool try_enable_zero_copy(tg_proxy_t *p, tg_conn_t *c) {
    pthread_mutex_lock(&p->metrics->lock);
    bool want = p->metrics->zero_copy_enabled && (p->metrics->ratelimit.rate_bps <= 0.0);
    pthread_mutex_unlock(&p->metrics->lock);
    if (!want) return false;

    if (pipe2(c->pipe_c2u, O_NONBLOCK | O_CLOEXEC) != 0) {
        pthread_mutex_lock(&p->metrics->lock);
        p->metrics->zero_copy_fallbacks++;
        pthread_mutex_unlock(&p->metrics->lock);
        return false;
    }
    if (pipe2(c->pipe_u2c, O_NONBLOCK | O_CLOEXEC) != 0) {
        close_pipes(c);
        pthread_mutex_lock(&p->metrics->lock);
        p->metrics->zero_copy_fallbacks++;
        pthread_mutex_unlock(&p->metrics->lock);
        return false;
    }
    c->use_zero_copy = true;
    pthread_mutex_lock(&p->metrics->lock);
    p->metrics->zero_copy_conns++;
    pthread_mutex_unlock(&p->metrics->lock);
    return true;
}

static void handle_accept(tg_proxy_t *p) {
    for (;;) {
        struct sockaddr_in caddr;
        socklen_t clen = sizeof(caddr);
        int cfd = accept4(p->listen_fd, (struct sockaddr *)&caddr, &clen,
                          SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (cfd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            break;
        }

        int one = 1;
        setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        pthread_mutex_lock(&p->metrics->lock);
        bool at_cap = (p->metrics->active_conns >= TG_MAX_CONNECTIONS);
        pthread_mutex_unlock(&p->metrics->lock);
        if (at_cap) {
            close(cfd);
            continue;
        }

        tg_conn_t *c = (tg_conn_t *)calloc(1, sizeof(tg_conn_t));
        if (!c) {
            close(cfd);
            continue;
        }
        c->client_fd   = cfd;
        c->upstream_fd = -1;
        c->backend_idx = -1;
        c->pipe_c2u[0] = c->pipe_c2u[1] = -1;
        c->pipe_u2c[0] = c->pipe_u2c[1] = -1;
        c->retries_left = p->max_retries;
        c->created_ns  = tg_now_ns();
        c->last_active_ms = tg_now_ms();
        c->id = ++p->next_conn_id;

        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &caddr.sin_addr, ip, sizeof(ip));
        snprintf(c->client_addr, sizeof(c->client_addr), "%s:%u", ip, ntohs(caddr.sin_port));

        if (tg_ringbuf_init(&c->c2u, TG_RINGBUF_CAP) != 0 ||
            tg_ringbuf_init(&c->u2c, TG_RINGBUF_CAP) != 0) {
            tg_ringbuf_free(&c->c2u);
            tg_ringbuf_free(&c->u2c);
            free(c);
            close(cfd);
            continue;
        }

        pthread_mutex_lock(&p->metrics->lock);
        p->metrics->total_conns++;
        p->metrics->active_conns++;
        pthread_mutex_unlock(&p->metrics->lock);

        conn_list_add(p, c);

        bool connected = false;
        while (c->retries_left >= 0) {
            if (start_upstream_connect(p, c) == 0) {
                connected = true;
                break;
            }
            c->retries_left--;
            if (c->retries_left >= 0) {
                pthread_mutex_lock(&p->metrics->lock);
                p->metrics->retries++;
                pthread_mutex_unlock(&p->metrics->lock);
            }
        }

        if (!connected) {
            pthread_mutex_lock(&p->metrics->lock);
            p->metrics->failed_conns++;
            pthread_mutex_unlock(&p->metrics->lock);
            conn_close(p, c, "no_backend");
            continue;
        }

        if (c->state == TG_CONN_RELAYING) {
            (void)try_enable_zero_copy(p, c);
            conn_update_events(p, c);
        }
    }
}

static void record_ttfb_if_ready(tg_proxy_t *p, tg_conn_t *c) {
    if (c->got_first_byte || c->first_tx_ns == 0) return;
    c->got_first_byte = true;
    uint64_t now_ns = tg_now_ns();
    c->ttfb_us = (now_ns - c->first_tx_ns) / 1000ULL;
    tg_hdr_record(&p->metrics->hdr_ttfb, c->ttfb_us);

    pthread_mutex_lock(&p->metrics->lock);
    bool alarm = tg_anomaly_update(&p->metrics->anomaly, c->ttfb_us);
    if (alarm || p->metrics->anomaly.in_anomaly) {
        c->anomaly_flag = true;
    }
    if (c->backend_idx >= 0 && (size_t)c->backend_idx < p->metrics->balancer.count) {
        tg_balancer_on_rtt_sample(&p->metrics->balancer, c->backend_idx, c->ttfb_us, now_ns);
    }
    pthread_mutex_unlock(&p->metrics->lock);
}

static bool relay_buffered(tg_proxy_t *p, tg_conn_t *c, bool is_up, uint32_t events) {
    uint64_t now_ns = tg_now_ns();

    /* Step 1: Drain readable socket into ring buffer. */
    if ((events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) != 0) {
        if (!is_up && !c->client_eof && !tg_ringbuf_is_full(&c->c2u)) {
            ssize_t n = tg_ringbuf_read_fd(&c->c2u, c->client_fd);
            if (n > 0) {
                if (c->first_tx_ns == 0) c->first_tx_ns = now_ns;
                c->last_active_ms = tg_now_ms();
                c->bytes_in += (uint64_t)n;
                pthread_mutex_lock(&p->metrics->lock);
                p->metrics->bytes_in += (uint64_t)n;
                pthread_mutex_unlock(&p->metrics->lock);
            } else if (n == 0) {
                c->client_eof = true;
            } else if (n == -2) {
                conn_close(p, c, "client_err");
                return false;
            }
        } else if (is_up && !c->upstream_eof && !tg_ringbuf_is_full(&c->u2c)) {
            ssize_t n = tg_ringbuf_read_fd(&c->u2c, c->upstream_fd);
            if (n > 0) {
                record_ttfb_if_ready(p, c);
                c->last_active_ms = tg_now_ms();
                c->bytes_out += (uint64_t)n;
                pthread_mutex_lock(&p->metrics->lock);
                p->metrics->bytes_out += (uint64_t)n;
                pthread_mutex_unlock(&p->metrics->lock);
            } else if (n == 0) {
                c->upstream_eof = true;
            } else if (n == -2) {
                conn_close(p, c, "upstream_err");
                return false;
            }
        }
    }

    /* Step 2: Flush ring buffers toward destination sockets (honoring exact token-bucket quota). */
    if (!tg_ringbuf_is_empty(&c->c2u) && c->upstream_fd >= 0) {
        size_t want = tg_ringbuf_len(&c->c2u);
        pthread_mutex_lock(&p->metrics->lock);
        size_t allow = tg_ratelimit_take(&p->metrics->ratelimit, want, now_ns);
        pthread_mutex_unlock(&p->metrics->lock);
        if (allow > 0) {
            ssize_t w = tg_ringbuf_write_fd_max(&c->c2u, c->upstream_fd, allow);
            if (w == -2) {
                conn_close(p, c, "upstream_err");
                return false;
            }
            if (w > 0) c->last_active_ms = tg_now_ms();
        }
    }

    if (!tg_ringbuf_is_empty(&c->u2c) && c->client_fd >= 0) {
        size_t want = tg_ringbuf_len(&c->u2c);
        pthread_mutex_lock(&p->metrics->lock);
        size_t allow = tg_ratelimit_take(&p->metrics->ratelimit, want, now_ns);
        pthread_mutex_unlock(&p->metrics->lock);
        if (allow > 0) {
            ssize_t w = tg_ringbuf_write_fd_max(&c->u2c, c->client_fd, allow);
            if (w == -2) {
                conn_close(p, c, "client_err");
                return false;
            }
            if (w > 0) c->last_active_ms = tg_now_ms();
        }
    }

    /* Step 3: Propagate RFC half-close (SHUT_WR) once buffer is completely drained. */
    if (c->client_eof && tg_ringbuf_is_empty(&c->c2u) && !c->upstream_shut_wr) {
        if (c->upstream_fd >= 0) shutdown(c->upstream_fd, SHUT_WR);
        c->upstream_shut_wr = true;
    }
    if (c->upstream_eof && tg_ringbuf_is_empty(&c->u2c) && !c->client_shut_wr) {
        if (c->client_fd >= 0) shutdown(c->client_fd, SHUT_WR);
        c->client_shut_wr = true;
    }

    /* Step 4: Tear down cleanly when both directions finished draining. */
    if (c->client_shut_wr && c->upstream_shut_wr) {
        conn_close(p, c, "eof");
        return false;
    }
    if ((events & EPOLLERR) != 0) {
        conn_close(p, c, is_up ? "upstream_err" : "client_err");
        return false;
    }
    return true;
}

static bool splice_direction(tg_proxy_t *p, tg_conn_t *c,
                             int src_fd, int dst_fd, int pipe_rd, int pipe_wr,
                             size_t *pipe_len, bool *src_eof, bool *dst_shut_wr,
                             bool is_c2u) {
    /* Read into kernel pipe via splice(2). */
    if (!(*src_eof) && *pipe_len < TG_RINGBUF_CAP) {
        ssize_t n = splice(src_fd, NULL, pipe_wr, NULL,
                           TG_RINGBUF_CAP - *pipe_len,
                           SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
        if (n > 0) {
            *pipe_len += (size_t)n;
            c->last_active_ms = tg_now_ms();
            if (is_c2u) {
                if (c->first_tx_ns == 0) c->first_tx_ns = tg_now_ns();
                c->bytes_in += (uint64_t)n;
                pthread_mutex_lock(&p->metrics->lock);
                p->metrics->bytes_in += (uint64_t)n;
                p->metrics->zero_copy_bytes += (uint64_t)n;
                pthread_mutex_unlock(&p->metrics->lock);
            } else {
                record_ttfb_if_ready(p, c);
                c->bytes_out += (uint64_t)n;
                pthread_mutex_lock(&p->metrics->lock);
                p->metrics->bytes_out += (uint64_t)n;
                p->metrics->zero_copy_bytes += (uint64_t)n;
                pthread_mutex_unlock(&p->metrics->lock);
            }
        } else if (n == 0) {
            *src_eof = true;
        } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
            if (errno == EINVAL || errno == ENOSYS) {
                /* Kernel/runtime does not support splice on this fd; fall back gracefully. */
                c->use_zero_copy = false;
                close_pipes(c);
                pthread_mutex_lock(&p->metrics->lock);
                p->metrics->zero_copy_fallbacks++;
                pthread_mutex_unlock(&p->metrics->lock);
                return true;
            }
            return false;
        }
    }

    /* Drain kernel pipe into destination socket via splice(2). */
    if (*pipe_len > 0) {
        ssize_t w = splice(pipe_rd, NULL, dst_fd, NULL,
                           *pipe_len, SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
        if (w > 0) {
            *pipe_len -= (size_t)w;
            c->last_active_ms = tg_now_ms();
        } else if (w < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
            if (errno == EINVAL || errno == ENOSYS) {
                c->use_zero_copy = false;
                close_pipes(c);
                pthread_mutex_lock(&p->metrics->lock);
                p->metrics->zero_copy_fallbacks++;
                pthread_mutex_unlock(&p->metrics->lock);
                return true;
            }
            return false;
        }
    }

    if (*src_eof && *pipe_len == 0 && !(*dst_shut_wr)) {
        shutdown(dst_fd, SHUT_WR);
        *dst_shut_wr = true;
    }
    return true;
}

static bool relay_zero_copy(tg_proxy_t *p, tg_conn_t *c, bool is_up, uint32_t events) {
    bool ok1 = splice_direction(p, c, c->client_fd, c->upstream_fd,
                                c->pipe_c2u[0], c->pipe_c2u[1],
                                &c->pipe_c2u_len, &c->client_eof, &c->upstream_shut_wr,
                                true);
    if (!ok1) {
        conn_close(p, c, "splice_err");
        return false;
    }
    if (!c->use_zero_copy) {
        /* Fell back to buffered mode mid-flight (e.g. gVisor ENOSYS/EINVAL). */
        return relay_buffered(p, c, is_up, events);
    }

    bool ok2 = splice_direction(p, c, c->upstream_fd, c->client_fd,
                                c->pipe_u2c[0], c->pipe_u2c[1],
                                &c->pipe_u2c_len, &c->upstream_eof, &c->client_shut_wr,
                                false);
    if (!ok2) {
        conn_close(p, c, "splice_err");
        return false;
    }
    if (!c->use_zero_copy) {
        return relay_buffered(p, c, is_up, events);
    }
    if (c->client_shut_wr && c->upstream_shut_wr) {
        conn_close(p, c, "eof");
        return false;
    }
    return true;
}

static void handle_connecting(tg_proxy_t *p, tg_conn_t *c) {
    int err = 0;
    socklen_t elen = sizeof(err);
    if (getsockopt(c->upstream_fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0) {
        err = errno;
    }

    if (err == 0) {
        c->state = TG_CONN_RELAYING;
        c->connect_rtt_us = (tg_now_ns() - c->connect_start_ns) / 1000ULL;
        tg_hdr_record(&p->metrics->hdr_connect, c->connect_rtt_us);

        pthread_mutex_lock(&p->metrics->lock);
        tg_balancer_on_conn_success(&p->metrics->balancer, c->backend_idx);
        tg_balancer_on_rtt_sample(&p->metrics->balancer, c->backend_idx,
                                  c->connect_rtt_us, tg_now_ns());
        pthread_mutex_unlock(&p->metrics->lock);

        (void)try_enable_zero_copy(p, c);
        epoll_mod_or_add(p->epoll_fd, c->client_fd, EPOLLIN | EPOLLRDHUP | EPOLLERR | EPOLLHUP,
                         TG_EV_ENCODE(c, false), true);
        conn_update_events(p, c);
        return;
    }

    /* Upstream connect failed: notify circuit breaker and retry next healthy backend. */
    int failed_idx = c->backend_idx;
    epoll_ctl(p->epoll_fd, EPOLL_CTL_DEL, c->upstream_fd, NULL);
    close(c->upstream_fd);
    c->upstream_fd = -1;
    c->backend_idx = -1;

    pthread_mutex_lock(&p->metrics->lock);
    tg_balancer_on_conn_failure(&p->metrics->balancer, failed_idx, tg_now_ms());
    tg_balancer_on_conn_close(&p->metrics->balancer, failed_idx, 0, 0);
    pthread_mutex_unlock(&p->metrics->lock);

    while (c->retries_left > 0) {
        c->retries_left--;
        pthread_mutex_lock(&p->metrics->lock);
        p->metrics->retries++;
        pthread_mutex_unlock(&p->metrics->lock);
        if (start_upstream_connect(p, c) == 0) {
            if (c->state == TG_CONN_RELAYING) {
                (void)try_enable_zero_copy(p, c);
                conn_update_events(p, c);
            }
            return;
        }
    }

    pthread_mutex_lock(&p->metrics->lock);
    p->metrics->failed_conns++;
    pthread_mutex_unlock(&p->metrics->lock);
    conn_close(p, c, "connect_failed");
}

static void sweep_timeouts(tg_proxy_t *p, uint64_t now_ms) {
    tg_conn_t *it = p->conns_head;
    while (it) {
        tg_conn_t *next = it->next;
        uint64_t age_ms = now_ms > it->last_active_ms ? (now_ms - it->last_active_ms) : 0;
        if (it->state == TG_CONN_CONNECTING && age_ms > p->connect_timeout_ms) {
            int fidx = it->backend_idx;
            pthread_mutex_lock(&p->metrics->lock);
            tg_balancer_on_conn_failure(&p->metrics->balancer, fidx, now_ms);
            p->metrics->failed_conns++;
            pthread_mutex_unlock(&p->metrics->lock);
            conn_close(p, it, "connect_timeout");
        } else if (it->state == TG_CONN_RELAYING && age_ms > p->idle_timeout_ms) {
            conn_close(p, it, "idle_timeout");
        }
        it = next;
    }
}

int tg_proxy_init(tg_proxy_t *p, tg_metrics_t *metrics,
                  const char *host, uint16_t port) {
    memset(p, 0, sizeof(*p));
    p->metrics            = metrics;
    p->epoll_fd           = -1;
    p->listen_fd          = -1;
    p->connect_timeout_ms = 2000;
    p->idle_timeout_ms    = 30000;
    p->max_retries        = 2;

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) return -1;

    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (set_nonblocking(lfd) != 0) {
        close(lfd);
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (inet_pton(AF_INET, host ? host : "127.0.0.1", &addr.sin_addr) != 1) {
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    }

    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(lfd);
        return -1;
    }
    if (listen(lfd, 512) != 0) {
        close(lfd);
        return -1;
    }

    int epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) {
        close(lfd);
        return -1;
    }

    epoll_mod_or_add(epfd, lfd, EPOLLIN, TG_EV_TAG_LISTEN, true);

    p->listen_fd = lfd;
    p->epoll_fd  = epfd;
    atomic_store(&p->running, true);
    return 0;
}

void tg_proxy_run(tg_proxy_t *p) {
    struct epoll_event events[TG_MAX_EVENTS_BATCH];
    uint64_t last_sweep = tg_now_ms();

    while (atomic_load(&p->running)) {
        int nfds = epoll_wait(p->epoll_fd, events, TG_MAX_EVENTS_BATCH, 100);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            break;
        }

        for (int i = 0; i < nfds; i++) {
            void *tag = events[i].data.ptr;
            if (tag == TG_EV_TAG_LISTEN) {
                handle_accept(p);
                continue;
            }

            tg_conn_t *c = TG_EV_CONN(tag);
            bool is_up   = TG_EV_IS_UP(tag);
            uint32_t ev  = events[i].events;

            /* O(1) closed check — safe because closed connections are deferred until end of batch. */
            if (c->closed) continue;

            if (c->state == TG_CONN_CONNECTING) {
                if (is_up) {
                    handle_connecting(p, c);
                }
                continue;
            }

            bool keep = c->use_zero_copy
                ? relay_zero_copy(p, c, is_up, ev)
                : relay_buffered(p, c, is_up, ev);
            if (keep) {
                conn_update_events(p, c);
            }
        }

        flush_deferred_frees(p);

        uint64_t now_ms = tg_now_ms();
        update_ringbuf_gauge(p);
        tg_metrics_tick(p->metrics, now_ms);

        if (now_ms - last_sweep >= 500) {
            sweep_timeouts(p, now_ms);
            flush_deferred_frees(p);
            last_sweep = now_ms;
        }
    }
}

void tg_proxy_stop(tg_proxy_t *p) {
    if (!p) return;
    atomic_store(&p->running, false);
}

void tg_proxy_destroy(tg_proxy_t *p) {
    if (!p) return;
    while (p->conns_head) {
        conn_close(p, p->conns_head, "shutdown");
    }
    flush_deferred_frees(p);
    if (p->listen_fd >= 0) {
        close(p->listen_fd);
        p->listen_fd = -1;
    }
    if (p->epoll_fd >= 0) {
        close(p->epoll_fd);
        p->epoll_fd = -1;
    }
}

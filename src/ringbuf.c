#include "ringbuf.h"
#include <unistd.h>

int tg_ringbuf_init(tg_ringbuf_t *rb, size_t capacity) {
    if (!rb || capacity == 0) {
        return -1;
    }
    rb->buf = (uint8_t *)malloc(capacity);
    if (!rb->buf) {
        return -1;
    }
    rb->cap  = capacity;
    rb->head = 0;
    rb->tail = 0;
    rb->len  = 0;
    return 0;
}

void tg_ringbuf_free(tg_ringbuf_t *rb) {
    if (!rb) return;
    free(rb->buf);
    rb->buf  = NULL;
    rb->cap  = 0;
    rb->head = 0;
    rb->tail = 0;
    rb->len  = 0;
}

void tg_ringbuf_reset(tg_ringbuf_t *rb) {
    if (!rb) return;
    rb->head = 0;
    rb->tail = 0;
    rb->len  = 0;
}

size_t tg_ringbuf_len(const tg_ringbuf_t *rb) {
    return rb ? rb->len : 0;
}

size_t tg_ringbuf_free_space(const tg_ringbuf_t *rb) {
    return rb ? (rb->cap - rb->len) : 0;
}

bool tg_ringbuf_is_empty(const tg_ringbuf_t *rb) {
    return !rb || rb->len == 0;
}

bool tg_ringbuf_is_full(const tg_ringbuf_t *rb) {
    return rb && rb->len >= rb->cap;
}

size_t tg_ringbuf_push(tg_ringbuf_t *rb, const uint8_t *src, size_t n) {
    if (!rb || !src || n == 0 || rb->len >= rb->cap) {
        return 0;
    }
    size_t avail = rb->cap - rb->len;
    if (n > avail) n = avail;

    /* First contiguous chunk up to the end of the underlying array. */
    size_t first = rb->cap - rb->tail;
    if (first > n) first = n;
    memcpy(rb->buf + rb->tail, src, first);

    /* Wrap-around remainder copied to index 0. */
    size_t second = n - first;
    if (second > 0) {
        memcpy(rb->buf, src + first, second);
    }

    rb->tail = (rb->tail + n) % rb->cap;
    rb->len += n;
    return n;
}

size_t tg_ringbuf_pop(tg_ringbuf_t *rb, uint8_t *dst, size_t n) {
    if (!rb || !dst || n == 0 || rb->len == 0) {
        return 0;
    }
    if (n > rb->len) n = rb->len;

    size_t first = rb->cap - rb->head;
    if (first > n) first = n;
    memcpy(dst, rb->buf + rb->head, first);

    size_t second = n - first;
    if (second > 0) {
        memcpy(dst + first, rb->buf, second);
    }

    rb->head = (rb->head + n) % rb->cap;
    rb->len -= n;
    return n;
}

/*
 * Reads directly into the largest contiguous free slice of the ring buffer.
 * Returns:
 *   > 0 : bytes read
 *     0 : EOF (peer closed write side)
 *    -1 : EAGAIN/EWOULDBLOCK (try again when epoll signals EPOLLIN)
 *    -2 : fatal socket error
 */
ssize_t tg_ringbuf_read_fd(tg_ringbuf_t *rb, int fd) {
    if (!rb || rb->len >= rb->cap) {
        return -1;
    }
    size_t free_bytes = rb->cap - rb->len;
    size_t contig     = rb->cap - rb->tail;
    if (contig > free_bytes) contig = free_bytes;

    ssize_t n;
    do {
        n = read(fd, rb->buf + rb->tail, contig);
    } while (n < 0 && errno == EINTR);

    if (n > 0) {
        rb->tail = (rb->tail + (size_t)n) % rb->cap;
        rb->len += (size_t)n;
        return n;
    }
    if (n == 0) {
        return 0; /* EOF */
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
        return -1;
    }
    return -2;
}

/*
 * Writes directly from the largest contiguous readable slice of the ring buffer.
 * Returns:
 *   > 0 : bytes written
 *    -1 : EAGAIN/EWOULDBLOCK (kernel send buffer full; wait for EPOLLOUT)
 *    -2 : fatal socket error
 */
ssize_t tg_ringbuf_write_fd(tg_ringbuf_t *rb, int fd) {
    return tg_ringbuf_write_fd_max(rb, fd, rb ? rb->cap : 0);
}

ssize_t tg_ringbuf_write_fd_max(tg_ringbuf_t *rb, int fd, size_t max_bytes) {
    if (!rb || rb->len == 0 || max_bytes == 0) {
        return -1;
    }
    size_t contig = rb->cap - rb->head;
    if (contig > rb->len) contig = rb->len;
    if (contig > max_bytes) contig = max_bytes;

    ssize_t n;
    do {
        n = write(fd, rb->buf + rb->head, contig);
    } while (n < 0 && errno == EINTR);

    if (n > 0) {
        rb->head = (rb->head + (size_t)n) % rb->cap;
        rb->len -= (size_t)n;
        /* Re-align empty buffer to index 0 to maximize future contiguous reads. */
        if (rb->len == 0) {
            rb->head = 0;
            rb->tail = 0;
        }
        return n;
    }
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        return -1;
    }
    return -2;
}

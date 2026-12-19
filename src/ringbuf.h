#ifndef TRACEGATE_RINGBUF_H
#define TRACEGATE_RINGBUF_H

#include "common.h"

/*
 * Fixed-capacity circular FIFO byte buffer for non-blocking socket relay.
 *
 * Why a ring buffer instead of linear buffer + memmove()?
 *   - Enqueue (read from socket) and dequeue (write to socket) are O(1) with
 *     zero memory shifting on partial writes.
 *   - Provides natural bounded memory backpressure: when full, the proxy stops
 *     arming EPOLLIN on the producer socket until the consumer drains bytes.
 */
typedef struct {
    uint8_t *buf;
    size_t   cap;
    size_t   head;   /* next index to read/drain from */
    size_t   tail;   /* next index to write/fill into */
    size_t   len;    /* current unread byte count     */
} tg_ringbuf_t;

int    tg_ringbuf_init(tg_ringbuf_t *rb, size_t capacity);
void   tg_ringbuf_free(tg_ringbuf_t *rb);
void   tg_ringbuf_reset(tg_ringbuf_t *rb);

size_t tg_ringbuf_len(const tg_ringbuf_t *rb);
size_t tg_ringbuf_free_space(const tg_ringbuf_t *rb);
bool   tg_ringbuf_is_empty(const tg_ringbuf_t *rb);
bool   tg_ringbuf_is_full(const tg_ringbuf_t *rb);

/* Copies up to n bytes into the ring buffer; returns bytes copied. */
size_t tg_ringbuf_push(tg_ringbuf_t *rb, const uint8_t *src, size_t n);
/* Copies up to n bytes out of the ring buffer; returns bytes copied. */
size_t tg_ringbuf_pop(tg_ringbuf_t *rb, uint8_t *dst, size_t n);

/* Zero-copy I/O helpers directly against non-blocking file descriptors. */
ssize_t tg_ringbuf_read_fd(tg_ringbuf_t *rb, int fd);
ssize_t tg_ringbuf_write_fd(tg_ringbuf_t *rb, int fd);
ssize_t tg_ringbuf_write_fd_max(tg_ringbuf_t *rb, int fd, size_t max_bytes);

#endif /* TRACEGATE_RINGBUF_H */

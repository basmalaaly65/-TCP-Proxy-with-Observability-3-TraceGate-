#ifndef TRACEGATE_METRICS_HTTP_H
#define TRACEGATE_METRICS_HTTP_H

#include "metrics.h"

typedef struct {
    tg_metrics_t  *metrics;
    char           bind_host[64];
    uint16_t       bind_port;
    int            listen_fd;
    pthread_t      thread;
    _Atomic bool   running;
} tg_admin_http_t;

int  tg_admin_http_start(tg_admin_http_t *srv, tg_metrics_t *metrics,
                         const char *host, uint16_t port);
void tg_admin_http_stop(tg_admin_http_t *srv);

#endif /* TRACEGATE_METRICS_HTTP_H */

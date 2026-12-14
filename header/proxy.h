#ifndef PROXY_H
#define PROXY_H

#include <pthread.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

#include "cache.h"

#define PROXY_DEFAULT_PORT 80
#define PROXY_DEFAULT_BACKLOG 128
#define PROXY_DEFAULT_CACHE_SIZE (64 * 1024 * 1024)
#define PROXY_DEFAULT_IO_TIMEOUT_MS 30000
#define PROXY_DEFAULT_SHUTDOWN_TIMEOUT_MS 5000

typedef struct ProxyConfig
{
    uint16_t port;
    int backlog;
    size_t cache_size;
    size_t max_entry_size;
    int io_timeout_ms;
    int shutdown_timeout_ms;
} proxy_config_t;

typedef struct Proxy
{
    proxy_config_t config;
    cache_t* cache;
    int listen_fd;
    int stop_pipe[2];
    atomic_int stopping;
    size_t active_threads;
    size_t workers_finished;
    pthread_mutex_t lock;
    pthread_cond_t threads_finished;
} proxy_t;

void proxy_config_init(proxy_config_t* config);
proxy_t* proxy_init(const proxy_config_t* config);
int proxy_run(proxy_t* proxy);
void proxy_stop(proxy_t* proxy);
int proxy_wait(proxy_t* proxy, int timeout_ms);
void proxy_destroy(proxy_t* proxy);

int proxy_worker_add(proxy_t* proxy);
void proxy_worker_done(proxy_t* proxy);

#endif

#ifndef FETCHER_H
#define FETCHER_H

#include "cache.h"
#include "http.h"
#include "proxy.h"

typedef struct FetcherArgs
{
    proxy_t* proxy;
    cache_entry_t* entry;
    http_request_t request;
    int fd;
} fetcher_args_t;

int fetcher_start(proxy_t* proxy, cache_entry_t* entry, const http_request_t* request);
void* fetcher_routine(void* arg);

#endif

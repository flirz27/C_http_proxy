#ifndef CLIENT_H
#define CLIENT_H

#include <stddef.h>

#include "cache.h"
#include "proxy.h"

typedef struct ClientArgs
{
    proxy_t* proxy;
    int fd;
    cache_entry_t* entry;
    size_t offset;
} client_args_t;

int client_start(proxy_t* proxy, int fd);
void* client_routine(void* arg);

#endif

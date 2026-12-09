#ifndef CACHE_GC_H
#define CACHE_GC_H

#include "cache.h"

int cache_gc_start(cache_t* cache);
int cache_gc_stop(cache_t* cache);
void* cache_gc_routine(void* arg);

#endif

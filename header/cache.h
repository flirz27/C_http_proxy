#ifndef CACHE_H
#define CACHE_H

#include <pthread.h>
#include <stdatomic.h>
#include <stddef.h>
#include <sys/types.h>

#define CACHE_BLOCK_SIZE (16 * 1024)

typedef enum {
    CACHE_LOADING,
    CACHE_COMPLETE,
    CACHE_FAILED
} cache_state_t;

typedef struct CacheBlock
{
    unsigned char data[CACHE_BLOCK_SIZE];
    size_t size;
    struct CacheBlock* next;
} cache_block_t;

typedef struct CacheEntry
{
    char* key;
    cache_block_t* first;
    cache_block_t* last;
    size_t size;
    size_t ref_count;
    unsigned long long last_used;
    cache_state_t state;
    int cacheable;
    int error_code;
    pthread_mutex_t lock;
    pthread_cond_t data_ready;
    struct CacheEntry* next;
} cache_entry_t;

typedef struct Cache
{
    cache_entry_t* first;
    cache_entry_t* retired;
    cache_block_t* free_blocks;
    size_t free_block_count;
    size_t allocated_memory;
    size_t max_memory;
    size_t max_entry_size;
    size_t requested_memory;
    unsigned long long access_count;
    pthread_t monitor_tid;
    pthread_mutex_t lock;
    pthread_mutex_t memory_lock;
    pthread_cond_t memory_needed;
    pthread_cond_t memory_available;
    atomic_int stopping;
    int gc_requested;
    int memory_error;
    int monitor_started;
} cache_t;

cache_t* cache_init(size_t max_memory, size_t max_entry_size);
void cache_stop(cache_t* cache);
void cache_destroy(cache_t* cache);

cache_entry_t* cache_get_or_create(cache_t* cache, const char* key, int* created);
void cache_entry_retain(cache_t* cache, cache_entry_t* entry);
void cache_entry_release(cache_t* cache, cache_entry_t* entry);
void cache_entry_set_cacheable(cache_t* cache, cache_entry_t* entry, int cacheable);

int cache_entry_append(cache_t* cache, cache_entry_t* entry, const void* data, size_t size);
ssize_t cache_entry_read(cache_entry_t* entry, size_t* offset, void* data, size_t size);
void cache_entry_complete(cache_entry_t* entry);
void cache_entry_fail(cache_entry_t* entry, int error_code);

#endif

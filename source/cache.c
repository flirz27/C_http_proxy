#define _POSIX_C_SOURCE 200809L

#include "cache.h"
#include "cache_gc.h"

#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void request_gc(cache_t* cache){
    cache->gc_requested = 1;
    pthread_cond_signal(&cache->memory_needed);
}

static void retire_entry(cache_t* cache, cache_entry_t** link){
    cache_entry_t* entry = *link;
    *link = entry->next;
    entry->cacheable = 0;
    entry->next = cache->retired;
    cache->retired = entry;
    request_gc(cache);
}

static void fail_entry(cache_entry_t* entry, int error_code){
    if(entry->state == CACHE_LOADING){
        entry->state = CACHE_FAILED;
        entry->error_code = error_code;
        pthread_cond_broadcast(&entry->data_ready);
    }
}

static void destroy_entry(cache_entry_t* entry){
    cache_block_t* block = entry->first;
    while(block){
        cache_block_t* next = block->next;
        free(block);
        block = next;
    }
    pthread_cond_destroy(&entry->data_ready);
    pthread_mutex_destroy(&entry->lock);
    free(entry->key);
    free(entry);
}

static cache_entry_t* create_entry(const char* key){
    cache_entry_t* entry = calloc(1, sizeof(*entry));
    if(!entry){
        return NULL;
    }
    entry->key = strdup(key);
    if(!entry->key){
        free(entry);
        return NULL;
    }

    int error = pthread_mutex_init(&entry->lock, NULL);
    if(error){
        free(entry->key);
        free(entry);
        errno = error;
        return NULL;
    }
    error = pthread_cond_init(&entry->data_ready, NULL);
    if(error){
        pthread_mutex_destroy(&entry->lock);
        free(entry->key);
        free(entry);
        errno = error;
        return NULL;
    }

    entry->state = CACHE_LOADING;
    entry->cacheable = 1;
    entry->ref_count = 1;
    return entry;
}

cache_t* cache_init(size_t max_memory, size_t max_entry_size){
    if(max_memory < CACHE_BLOCK_SIZE || !max_entry_size){
        errno = EINVAL;
        return NULL;
    }

    cache_t* cache = calloc(1, sizeof(*cache));
    if(!cache){
        return NULL;
    }
    cache->max_memory = max_memory;
    cache->max_entry_size = max_entry_size;

    int error = pthread_mutex_init(&cache->lock, NULL);
    if(error){
        free(cache);
        errno = error;
        return NULL;
    }
    error = pthread_cond_init(&cache->memory_needed, NULL);
    if(error){
        pthread_mutex_destroy(&cache->lock);
        free(cache);
        errno = error;
        return NULL;
    }
    error = pthread_cond_init(&cache->memory_available, NULL);
    if(error){
        pthread_cond_destroy(&cache->memory_needed);
        pthread_mutex_destroy(&cache->lock);
        free(cache);
        errno = error;
        return NULL;
    }
    if(cache_gc_start(cache) < 0){
        error = errno;
        pthread_cond_destroy(&cache->memory_available);
        pthread_cond_destroy(&cache->memory_needed);
        pthread_mutex_destroy(&cache->lock);
        free(cache);
        errno = error;
        return NULL;
    }
    return cache;
}

void cache_stop(cache_t* cache){
    if(!cache){
        return;
    }

    pthread_mutex_lock(&cache->lock);
    cache->stopping = 1;
    cache_entry_t* lists[] = {cache->first, cache->retired};
    for(size_t i = 0; i < sizeof(lists) / sizeof(lists[0]); i++){
        for(cache_entry_t* entry = lists[i]; entry; entry = entry->next){
            pthread_mutex_lock(&entry->lock);
            fail_entry(entry, ECANCELED);
            pthread_mutex_unlock(&entry->lock);
        }
    }
    pthread_cond_broadcast(&cache->memory_needed);
    pthread_cond_broadcast(&cache->memory_available);
    pthread_mutex_unlock(&cache->lock);
}

void cache_destroy(cache_t* cache){
    if(!cache){
        return;
    }
    if(cache_gc_stop(cache) < 0){
        return;
    }

    pthread_mutex_lock(&cache->lock);
    cache_entry_t* lists[] = {cache->first, cache->retired};
    for(size_t i = 0; i < sizeof(lists) / sizeof(lists[0]); i++){
        for(cache_entry_t* entry = lists[i]; entry; entry = entry->next){
            if(entry->ref_count){
                pthread_mutex_unlock(&cache->lock);
                errno = EBUSY;
                return;
            }
        }
    }
    pthread_mutex_unlock(&cache->lock);

    for(size_t i = 0; i < sizeof(lists) / sizeof(lists[0]); i++){
        cache_entry_t* entry = lists[i];
        while(entry){
            cache_entry_t* next = entry->next;
            destroy_entry(entry);
            entry = next;
        }
    }
    cache_block_t* block = cache->free_blocks;
    while(block){
        cache_block_t* next = block->next;
        free(block);
        block = next;
    }
    pthread_cond_destroy(&cache->memory_available);
    pthread_cond_destroy(&cache->memory_needed);
    pthread_mutex_destroy(&cache->lock);
    free(cache);
}

cache_entry_t* cache_get_or_create(cache_t* cache, const char* key, int* created){
    if(created){
        *created = 0;
    }
    if(!cache || !key || !*key || !created){
        errno = EINVAL;
        return NULL;
    }

    pthread_mutex_lock(&cache->lock);
    if(cache->stopping){
        pthread_mutex_unlock(&cache->lock);
        errno = ECANCELED;
        return NULL;
    }

    cache_entry_t** link = &cache->first;
    while(*link){
        cache_entry_t* entry = *link;
        if(strcmp(entry->key, key) != 0){
            link = &entry->next;
            continue;
        }

        pthread_mutex_lock(&entry->lock);
        int failed = entry->state == CACHE_FAILED;
        pthread_mutex_unlock(&entry->lock);
        if(failed){
            retire_entry(cache, link);
            break;
        }
        if(entry->ref_count == SIZE_MAX){
            pthread_mutex_unlock(&cache->lock);
            errno = EOVERFLOW;
            return NULL;
        }
        entry->ref_count++;
        entry->last_used = ++cache->access_count;
        pthread_mutex_unlock(&cache->lock);
        return entry;
    }

    cache_entry_t* entry = create_entry(key);
    if(!entry){
        pthread_mutex_unlock(&cache->lock);
        return NULL;
    }
    entry->last_used = ++cache->access_count;
    entry->next = cache->first;
    cache->first = entry;
    *created = 1;
    pthread_mutex_unlock(&cache->lock);
    return entry;
}

void cache_entry_retain(cache_t* cache, cache_entry_t* entry){
    if(!cache || !entry){
        errno = EINVAL;
        return;
    }

    pthread_mutex_lock(&cache->lock);
    if(entry->ref_count == SIZE_MAX){
        errno = EOVERFLOW;
    }
    else{
        entry->ref_count++;
    }
    pthread_mutex_unlock(&cache->lock);
}

void cache_entry_release(cache_t* cache, cache_entry_t* entry){
    if(!cache || !entry){
        errno = EINVAL;
        return;
    }

    pthread_mutex_lock(&cache->lock);
    if(!entry->ref_count){
        pthread_mutex_unlock(&cache->lock);
        errno = EINVAL;
        return;
    }
    entry->ref_count--;
    if(!entry->ref_count){
        pthread_mutex_lock(&entry->lock);
        fail_entry(entry, ECANCELED);
        int failed = entry->state == CACHE_FAILED;
        pthread_mutex_unlock(&entry->lock);
        entry->last_used = ++cache->access_count;
        if(failed && entry->cacheable){
            cache_entry_t** link = &cache->first;
            while(*link && *link != entry){
                link = &(*link)->next;
            }
            if(*link){
                retire_entry(cache, link);
            }
        }
        request_gc(cache);
    }
    pthread_cond_broadcast(&cache->memory_available);
    pthread_mutex_unlock(&cache->lock);
}

void cache_entry_set_cacheable(cache_t* cache, cache_entry_t* entry, int cacheable){
    if(!cache || !entry){
        errno = EINVAL;
        return;
    }

    pthread_mutex_lock(&cache->lock);
    if(!cacheable && entry->cacheable){
        cache_entry_t** link = &cache->first;
        while(*link && *link != entry){
            link = &(*link)->next;
        }
        if(*link){
            retire_entry(cache, link);
        }
    }
    else if(cacheable && !entry->cacheable){
        if(cache->stopping){
            pthread_mutex_unlock(&cache->lock);
            errno = ECANCELED;
            return;
        }
        for(cache_entry_t* current = cache->first; current; current = current->next){
            if(strcmp(current->key, entry->key) == 0){
                pthread_mutex_unlock(&cache->lock);
                errno = EEXIST;
                return;
            }
        }
        cache_entry_t** link = &cache->retired;
        while(*link && *link != entry){
            link = &(*link)->next;
        }
        if(*link){
            *link = entry->next;
            entry->next = cache->first;
            cache->first = entry;
            entry->cacheable = 1;
            entry->last_used = ++cache->access_count;
        }
    }
    pthread_mutex_unlock(&cache->lock);
}

int cache_entry_append(cache_t* cache, cache_entry_t* entry, const void* data, size_t size){
    if(!cache || !entry || (!data && size)){
        errno = EINVAL;
        return -1;
    }

    size_t offset = 0;
    int error = 0;
    pthread_mutex_lock(&cache->lock);
    while(1){
        pthread_mutex_lock(&entry->lock);
        if(cache->stopping){
            error = ECANCELED;
        }
        else if(entry->state != CACHE_LOADING){
            error = entry->state == CACHE_FAILED ? entry->error_code : EPIPE;
        }
        else if(entry->size > cache->max_entry_size ||
                size - offset > cache->max_entry_size - entry->size){
            error = EFBIG;
        }

        if(error){
            fail_entry(entry, error);
            pthread_mutex_unlock(&entry->lock);
            break;
        }
        if(offset == size){
            pthread_mutex_unlock(&entry->lock);
            break;
        }

        if(!entry->last || entry->last->size == CACHE_BLOCK_SIZE){
            if(!cache->free_blocks){
                if(cache->memory_error){
                    error = cache->memory_error;
                    fail_entry(entry, error);
                    pthread_mutex_unlock(&entry->lock);
                    break;
                }
                pthread_mutex_unlock(&entry->lock);
                cache->requested_memory = CACHE_BLOCK_SIZE;
                request_gc(cache);
                int result = pthread_cond_wait(&cache->memory_available, &cache->lock);
                if(result){
                    error = result;
                    pthread_mutex_lock(&entry->lock);
                    fail_entry(entry, error);
                    pthread_mutex_unlock(&entry->lock);
                    break;
                }
                continue;
            }

            cache_block_t* block = cache->free_blocks;
            cache->free_blocks = block->next;
            cache->free_block_count--;
            block->size = 0;
            block->next = NULL;
            if(entry->last){
                entry->last->next = block;
            }
            else{
                entry->first = block;
            }
            entry->last = block;
            request_gc(cache);
        }

        size_t count = CACHE_BLOCK_SIZE - entry->last->size;
        if(count > size - offset){
            count = size - offset;
        }
        memcpy(entry->last->data + entry->last->size, (const char*)data + offset, count);
        entry->last->size += count;
        entry->size += count;
        offset += count;
        pthread_cond_broadcast(&entry->data_ready);
        pthread_mutex_unlock(&entry->lock);
        pthread_mutex_unlock(&cache->lock);
        pthread_mutex_lock(&cache->lock);
    }
    pthread_mutex_unlock(&cache->lock);

    if(error){
        if(error == EFBIG){
            fprintf(stderr, "cache_entry_append: resource exceeds %zu bytes: %s\n",
                cache->max_entry_size, entry->key);
        }
        errno = error;
        return -1;
    }
    return 0;
}

ssize_t cache_entry_read(cache_entry_t* entry, size_t* offset, void* data, size_t size){
    if(!entry || !offset || (!data && size)){
        errno = EINVAL;
        return -1;
    }
    if(!size){
        return 0;
    }

    pthread_mutex_lock(&entry->lock);
    if(*offset > entry->size){
        pthread_mutex_unlock(&entry->lock);
        errno = EINVAL;
        return -1;
    }
    while(*offset == entry->size && entry->state == CACHE_LOADING){
        int error = pthread_cond_wait(&entry->data_ready, &entry->lock);
        if(error){
            pthread_mutex_unlock(&entry->lock);
            errno = error;
            return -1;
        }
    }
    if(*offset == entry->size){
        int error = entry->state == CACHE_FAILED ? entry->error_code : 0;
        pthread_mutex_unlock(&entry->lock);
        if(error){
            errno = error;
            return -1;
        }
        return 0;
    }

    size_t count = entry->size - *offset;
    if(count > size){
        count = size;
    }
    if(count > (size_t)SSIZE_MAX){
        count = (size_t)SSIZE_MAX;
    }

    cache_block_t* block = entry->first;
    size_t position = *offset;
    while(block && position >= block->size){
        position -= block->size;
        block = block->next;
    }
    size_t copied = 0;
    while(copied < count && block){
        size_t part = block->size - position;
        if(part > count - copied){
            part = count - copied;
        }
        memcpy((char*)data + copied, block->data + position, part);
        copied += part;
        position = 0;
        block = block->next;
    }
    *offset += copied;
    pthread_mutex_unlock(&entry->lock);
    return (ssize_t)copied;
}

void cache_entry_complete(cache_entry_t* entry){
    if(!entry){
        errno = EINVAL;
        return;
    }
    pthread_mutex_lock(&entry->lock);
    if(entry->state == CACHE_LOADING){
        entry->state = CACHE_COMPLETE;
        pthread_cond_broadcast(&entry->data_ready);
    }
    pthread_mutex_unlock(&entry->lock);
}

void cache_entry_fail(cache_entry_t* entry, int error_code){
    if(!entry){
        errno = EINVAL;
        return;
    }
    pthread_mutex_lock(&entry->lock);
    fail_entry(entry, error_code > 0 ? error_code : EIO);
    pthread_mutex_unlock(&entry->lock);
}

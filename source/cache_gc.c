#include "cache_gc.h"

#include <errno.h>
#include <stdint.h>
#include <stdlib.h>

static cache_entry_t* oldest_entry(cache_t* cache){
    cache_entry_t* oldest = NULL;
    for(cache_entry_t* entry = cache->first; entry; entry = entry->next){
        if(!entry->ref_count && (!oldest || entry->last_used < oldest->last_used)){
            oldest = entry;
        }
    }
    return oldest;
}

static void unlink_entry(cache_entry_t** first, cache_entry_t* entry){
    while(*first && *first != entry){
        first = &(*first)->next;
    }
    if(*first){
        *first = entry->next;
    }
}

static void reclaim_entry(cache_t* cache, cache_entry_t* entry){
    cache_block_t* block = entry->first;
    while(block){
        cache_block_t* next = block->next;
        block->size = 0;
        block->next = cache->free_blocks;
        cache->free_blocks = block;
        cache->free_block_count++;
        block = next;
    }

    pthread_mutex_unlock(&cache->lock);
    pthread_cond_destroy(&entry->data_ready);
    pthread_mutex_destroy(&entry->lock);
    free(entry->key);
    free(entry);
    pthread_mutex_lock(&cache->lock);
}

static void reclaim_retired(cache_t* cache){
    cache_entry_t** link = &cache->retired;
    while(*link){
        cache_entry_t* entry = *link;
        if(entry->ref_count){
            link = &entry->next;
            continue;
        }
        *link = entry->next;
        reclaim_entry(cache, entry);
        link = &cache->retired;
    }
}

static void trim_memory(cache_t* cache, size_t reserve){
    while(!cache->stopping && cache->allocated_memory > cache->max_memory){
        if(cache->free_block_count > reserve){
            cache_block_t* block = cache->free_blocks;
            cache->free_blocks = block->next;
            cache->free_block_count--;
            cache->allocated_memory -= CACHE_BLOCK_SIZE;
            pthread_mutex_unlock(&cache->lock);
            free(block);
            pthread_mutex_lock(&cache->lock);
        }
        else{
            cache_entry_t* entry = oldest_entry(cache);
            if(!entry){
                break;
            }
            unlink_entry(&cache->first, entry);
            reclaim_entry(cache, entry);
        }
    }
}

static void prepare_memory(cache_t* cache){
    size_t reserve = cache->max_memory / CACHE_BLOCK_SIZE / 4;
    if(!reserve){
        reserve = 1;
    }
    if(reserve > 8){
        reserve = 8;
    }

    trim_memory(cache, reserve);
    while(!cache->stopping && cache->free_block_count < reserve){
        if(cache->allocated_memory > cache->max_memory - CACHE_BLOCK_SIZE){
            cache_entry_t* entry = oldest_entry(cache);
            if(entry){
                unlink_entry(&cache->first, entry);
                reclaim_entry(cache, entry);
                continue;
            }
            if(!cache->requested_memory){
                break;
            }
        }
        if(cache->allocated_memory > SIZE_MAX - CACHE_BLOCK_SIZE){
            cache->memory_error = EOVERFLOW;
            break;
        }

        pthread_mutex_unlock(&cache->lock);
        cache_block_t* block = malloc(sizeof(*block));
        pthread_mutex_lock(&cache->lock);
        if(!block){
            cache->memory_error = ENOMEM;
            break;
        }
        block->size = 0;
        block->next = cache->free_blocks;
        cache->free_blocks = block;
        cache->free_block_count++;
        cache->allocated_memory += CACHE_BLOCK_SIZE;
        cache->memory_error = 0;
        cache->requested_memory = 0;
        pthread_cond_broadcast(&cache->memory_available);
    }
    if(cache->free_blocks){
        cache->memory_error = 0;
        cache->requested_memory = 0;
    }
    pthread_cond_broadcast(&cache->memory_available);
}

void* cache_gc_routine(void* arg){
    cache_t* cache = arg;
    pthread_mutex_lock(&cache->lock);
    while(!cache->stopping){
        while(!cache->gc_requested && !cache->stopping){
            int error = pthread_cond_wait(&cache->memory_needed, &cache->lock);
            if(error){
                cache->memory_error = error;
                cache->stopping = 1;
                break;
            }
        }
        if(cache->stopping){
            break;
        }
        cache->gc_requested = 0;
        reclaim_retired(cache);
        prepare_memory(cache);
    }
    pthread_cond_broadcast(&cache->memory_available);
    pthread_mutex_unlock(&cache->lock);
    cache_stop(cache);
    return NULL;
}

int cache_gc_start(cache_t* cache){
    if(!cache){
        errno = EINVAL;
        return -1;
    }

    pthread_mutex_lock(&cache->lock);
    if(cache->stopping || cache->monitor_started == -1){
        int error = cache->stopping ? ECANCELED : EBUSY;
        pthread_mutex_unlock(&cache->lock);
        errno = error;
        return -1;
    }
    if(cache->monitor_started){
        pthread_mutex_unlock(&cache->lock);
        return 0;
    }

    cache->gc_requested = 1;
    int error = pthread_create(&cache->monitor_tid, NULL, cache_gc_routine, cache);
    if(!error){
        cache->monitor_started = 1;
    }
    pthread_mutex_unlock(&cache->lock);
    if(error){
        errno = error;
        return -1;
    }
    return 0;
}

int cache_gc_stop(cache_t* cache){
    if(!cache){
        errno = EINVAL;
        return -1;
    }
    cache_stop(cache);

    pthread_mutex_lock(&cache->lock);
    while(cache->monitor_started == -1){
        int error = pthread_cond_wait(&cache->memory_available, &cache->lock);
        if(error){
            pthread_mutex_unlock(&cache->lock);
            errno = error;
            return -1;
        }
    }
    if(!cache->monitor_started){
        pthread_mutex_unlock(&cache->lock);
        return 0;
    }
    if(pthread_equal(pthread_self(), cache->monitor_tid)){
        pthread_mutex_unlock(&cache->lock);
        errno = EDEADLK;
        return -1;
    }

    cache->monitor_started = -1;
    pthread_t tid = cache->monitor_tid;
    pthread_mutex_unlock(&cache->lock);
    int error = pthread_join(tid, NULL);
    pthread_mutex_lock(&cache->lock);
    cache->monitor_started = error ? 1 : 0;
    pthread_cond_broadcast(&cache->memory_available);
    pthread_mutex_unlock(&cache->lock);
    if(error){
        errno = error;
        return -1;
    }
    return 0;
}

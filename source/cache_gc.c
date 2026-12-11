#include "cache_gc.h"

#include <errno.h>
#include <stdint.h>
#include <stdlib.h>

static cache_entry_t* take_oldest(cache_t* cache){
    pthread_mutex_lock(&cache->lock);
    cache_entry_t** oldest = NULL;
    cache_entry_t** link = &cache->first;
    while(*link){
        cache_entry_t* entry = *link;
        if(!entry->ref_count && (!oldest || entry->last_used < (*oldest)->last_used)){
            oldest = link;
        }
        link = &entry->next;
    }
    cache_entry_t* entry = NULL;
    if(oldest && !atomic_load(&cache->stopping)){
        entry = *oldest;
        *oldest = entry->next;
        entry->next = NULL;
        entry->cacheable = 0;
    }
    pthread_mutex_unlock(&cache->lock);
    return entry;
}

static cache_entry_t* take_retired(cache_t* cache){
    pthread_mutex_lock(&cache->lock);
    cache_entry_t** link = &cache->retired;
    while(*link && (*link)->ref_count){
        link = &(*link)->next;
    }
    cache_entry_t* entry = *link;
    if(entry){
        *link = entry->next;
        entry->next = NULL;
    }
    pthread_mutex_unlock(&cache->lock);
    return entry;
}

static void reclaim_entry(cache_t* cache, cache_entry_t* entry){
    if(entry->first){
        size_t count = entry->size / CACHE_BLOCK_SIZE + (entry->size % CACHE_BLOCK_SIZE != 0);
        pthread_mutex_lock(&cache->memory_lock);
        entry->last->next = cache->free_blocks;
        cache->free_blocks = entry->first;
        cache->free_block_count += count;
        cache->memory_error = 0;
        cache->requested_memory = 0;
        pthread_cond_broadcast(&cache->memory_available);
        pthread_mutex_unlock(&cache->memory_lock);
    }
    pthread_cond_destroy(&entry->data_ready);
    pthread_mutex_destroy(&entry->lock);
    free(entry->key);
    free(entry);
}

static void reclaim_retired(cache_t* cache){
    while(!atomic_load(&cache->stopping)){
        cache_entry_t* entry = take_retired(cache);
        if(!entry){
            break;
        }
        reclaim_entry(cache, entry);
    }
}

static void trim_memory(cache_t* cache, size_t reserve){
    while(!atomic_load(&cache->stopping)){
        pthread_mutex_lock(&cache->memory_lock);
        if(cache->allocated_memory <= cache->max_memory){
            pthread_mutex_unlock(&cache->memory_lock);
            break;
        }
        if(cache->free_block_count > reserve){
            cache_block_t* block = cache->free_blocks;
            cache->free_blocks = block->next;
            cache->free_block_count--;
            cache->allocated_memory -= CACHE_BLOCK_SIZE;
            pthread_mutex_unlock(&cache->memory_lock);
            free(block);
        }
        else{
            pthread_mutex_unlock(&cache->memory_lock);
            cache_entry_t* entry = take_oldest(cache);
            if(!entry){
                break;
            }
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
    while(!atomic_load(&cache->stopping)){
        pthread_mutex_lock(&cache->memory_lock);
        if(cache->free_block_count >= reserve){
            pthread_mutex_unlock(&cache->memory_lock);
            break;
        }
        int at_limit = cache->allocated_memory > cache->max_memory - CACHE_BLOCK_SIZE;
        pthread_mutex_unlock(&cache->memory_lock);

        if(at_limit){
            cache_entry_t* entry = take_oldest(cache);
            if(entry){
                reclaim_entry(cache, entry);
                continue;
            }
        }

        pthread_mutex_lock(&cache->memory_lock);
        if(atomic_load(&cache->stopping) || cache->free_block_count >= reserve ||
                (at_limit && !cache->requested_memory)){
            pthread_mutex_unlock(&cache->memory_lock);
            break;
        }
        if(cache->allocated_memory > SIZE_MAX - CACHE_BLOCK_SIZE){
            cache->memory_error = EOVERFLOW;
            pthread_mutex_unlock(&cache->memory_lock);
            break;
        }
        pthread_mutex_unlock(&cache->memory_lock);

        cache_block_t* block = malloc(sizeof(*block));
        pthread_mutex_lock(&cache->memory_lock);
        if(!block){
            cache->memory_error = ENOMEM;
            pthread_mutex_unlock(&cache->memory_lock);
            break;
        }
        if(atomic_load(&cache->stopping) || cache->free_block_count >= reserve){
            pthread_mutex_unlock(&cache->memory_lock);
            free(block);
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
        pthread_mutex_unlock(&cache->memory_lock);
    }

    pthread_mutex_lock(&cache->memory_lock);
    if(cache->free_blocks){
        cache->memory_error = 0;
        cache->requested_memory = 0;
    }
    pthread_cond_broadcast(&cache->memory_available);
    pthread_mutex_unlock(&cache->memory_lock);
}

void* cache_gc_routine(void* arg){
    cache_t* cache = arg;
    while(1){
        pthread_mutex_lock(&cache->memory_lock);
        while(!cache->gc_requested && !atomic_load(&cache->stopping)){
            int error = pthread_cond_wait(&cache->memory_needed, &cache->memory_lock);
            if(error){
                cache->memory_error = error;
                atomic_store(&cache->stopping, 1);
                break;
            }
        }
        cache->gc_requested = 0;
        int stopping = atomic_load(&cache->stopping);
        pthread_mutex_unlock(&cache->memory_lock);
        if(stopping){
            break;
        }
        reclaim_retired(cache);
        prepare_memory(cache);
    }
    cache_stop(cache);
    return NULL;
}

int cache_gc_start(cache_t* cache){
    if(!cache){
        errno = EINVAL;
        return -1;
    }

    pthread_mutex_lock(&cache->memory_lock);
    if(atomic_load(&cache->stopping) || cache->monitor_started == -1){
        int error = atomic_load(&cache->stopping) ? ECANCELED : EBUSY;
        pthread_mutex_unlock(&cache->memory_lock);
        errno = error;
        return -1;
    }
    if(cache->monitor_started){
        pthread_mutex_unlock(&cache->memory_lock);
        return 0;
    }

    cache->gc_requested = 1;
    int error = pthread_create(&cache->monitor_tid, NULL, cache_gc_routine, cache);
    if(!error){
        cache->monitor_started = 1;
    }
    pthread_mutex_unlock(&cache->memory_lock);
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

    pthread_mutex_lock(&cache->memory_lock);
    while(cache->monitor_started == -1){
        int error = pthread_cond_wait(&cache->memory_available, &cache->memory_lock);
        if(error){
            pthread_mutex_unlock(&cache->memory_lock);
            errno = error;
            return -1;
        }
    }
    if(!cache->monitor_started){
        pthread_mutex_unlock(&cache->memory_lock);
        return 0;
    }
    if(pthread_equal(pthread_self(), cache->monitor_tid)){
        pthread_mutex_unlock(&cache->memory_lock);
        errno = EDEADLK;
        return -1;
    }

    cache->monitor_started = -1;
    pthread_t tid = cache->monitor_tid;
    pthread_mutex_unlock(&cache->memory_lock);
    int error = pthread_join(tid, NULL);
    pthread_mutex_lock(&cache->memory_lock);
    cache->monitor_started = error ? 1 : 0;
    pthread_cond_broadcast(&cache->memory_available);
    pthread_mutex_unlock(&cache->memory_lock);
    if(error){
        errno = error;
        return -1;
    }
    return 0;
}

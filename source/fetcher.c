#include "fetcher.h"
#include "net.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int send_request(fetcher_args_t* args){
    proxy_t* proxy = args->proxy;
    char* data = NULL;
    size_t size = 0;
    int result = -1;
    int error;

    if(http_build_request(&args->request, &data, &size) < 0){
        goto done;
    }
    args->fd = net_connect(args->request.host, args->request.port,
        proxy->stop_pipe[0], proxy->config.io_timeout_ms);
    if(args->fd < 0){
        goto done;
    }
    result = net_send_all(args->fd, data, size,
        proxy->stop_pipe[0], proxy->config.io_timeout_ms);

done:
    error = errno;
    free(data);
    errno = error;
    return result;
}

static int read_response(fetcher_args_t* args, http_response_t* response,
        char* buffer, size_t* received){
    size_t size = 0;
    int interim_count = 0;
    while(1){
        http_parse_result_t result = http_parse_response(buffer, size, response);
        if(result == HTTP_PARSE_ERROR){
            return -1;
        }
        if(result == HTTP_PARSE_OK){
            if(response->status_code >= 200){
                *received = size;
                return 0;
            }
            if(response->status_code == 101 || ++interim_count > 16){
                http_response_destroy(response);
                errno = ENOTSUP;
                return -1;
            }
            size_t remaining = size - response->headers_size;
            memmove(buffer, buffer + response->headers_size, remaining);
            size = remaining;
            http_response_destroy(response);
            continue;
        }
        if(size == HTTP_MAX_HEADER_SIZE){
            errno = EMSGSIZE;
            return -1;
        }

        ssize_t count = net_recv(args->fd, buffer + size, HTTP_MAX_HEADER_SIZE - size,
            args->proxy->stop_pipe[0], args->proxy->config.io_timeout_ms);
        if(count < 0){
            return -1;
        }
        if(!count){
            errno = EPROTO;
            return -1;
        }
        size += (size_t)count;
    }
}

static int response_has_empty_body(const http_response_t* response){
    return response->status_code == 204 || response->status_code == 205 ||
        response->status_code == 304;
}

static int cache_response_headers(fetcher_args_t* args, const http_response_t* response){
    proxy_t* proxy = args->proxy;
    char* data = NULL;
    size_t size = 0;
    int result = -1;
    int error;

    if(response->status_code != 200){
        cache_entry_set_cacheable(proxy->cache, args->entry, 0);
    }
    if(http_build_response(response, &data, &size) < 0){
        goto done;
    }
    if(size > proxy->cache->max_entry_size ||
            (!response_has_empty_body(response) && response->has_content_length &&
            response->content_length > proxy->cache->max_entry_size - size)){
        fprintf(stderr, "fetcher_routine: resource exceeds %zu bytes: %s\n",
            proxy->cache->max_entry_size, args->entry->key);
        errno = EFBIG;
        goto done;
    }
    result = cache_entry_append(proxy->cache, args->entry, data, size);

done:
    error = errno;
    free(data);
    errno = error;
    return result;
}

static int load_response_body(fetcher_args_t* args, const http_response_t* response,
        char* buffer, size_t received){
    proxy_t* proxy = args->proxy;
    int empty_body = response_has_empty_body(response);
    int known_length = empty_body || response->has_content_length;
    size_t remaining = empty_body ? 0 : response->content_length;
    size_t count = received - response->headers_size;
    if(known_length && count > remaining){
        count = remaining;
    }
    if(count && cache_entry_append(proxy->cache, args->entry,
            buffer + response->headers_size, count) < 0){
        return -1;
    }
    if(known_length){
        remaining -= count;
    }

    while(!known_length || remaining){
        size_t capacity = CACHE_BLOCK_SIZE;
        if(known_length && remaining < capacity){
            capacity = remaining;
        }
        ssize_t result = net_recv(args->fd, buffer, capacity,
            proxy->stop_pipe[0], proxy->config.io_timeout_ms);
        if(result < 0){
            return -1;
        }
        if(!result){
            if(known_length && remaining){
                errno = EPROTO;
                return -1;
            }
            break;
        }
        if(cache_entry_append(proxy->cache, args->entry, buffer, (size_t)result) < 0){
            return -1;
        }
        if(known_length){
            remaining -= (size_t)result;
        }
    }
    return 0;
}

static int load_response(fetcher_args_t* args){
    char* buffer = NULL;
    http_response_t response = {0};
    size_t received = 0;
    int result = -1;
    int error;

    if(send_request(args) < 0){
        goto done;
    }
    buffer = malloc(HTTP_MAX_HEADER_SIZE);
    if(!buffer){
        goto done;
    }
    if(read_response(args, &response, buffer, &received) < 0){
        goto done;
    }
    if(cache_response_headers(args, &response) < 0){
        goto done;
    }
    result = load_response_body(args, &response, buffer, received);

done:
    error = errno ? errno : EIO;
    http_response_destroy(&response);
    free(buffer);
    if(result < 0){
        errno = error;
        return -1;
    }
    cache_entry_complete(args->entry);
    return 0;
}

int fetcher_start(proxy_t* proxy, cache_entry_t* entry, const http_request_t* request){
    if(!proxy || !entry || !request){
        errno = EINVAL;
        return -1;
    }

    fetcher_args_t* args = calloc(1, sizeof(*args));
    if(!args){
        return -1;
    }
    args->proxy = proxy;
    args->entry = entry;
    args->fd = -1;
    if(http_request_copy(&args->request, request) < 0){
        free(args);
        return -1;
    }

    pthread_attr_t attr;
    int error = pthread_attr_init(&attr);
    if(error){
        goto fail;
    }
    error = pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    if(error){
        pthread_attr_destroy(&attr);
        goto fail;
    }
    if(proxy_worker_add(proxy) < 0){
        error = errno;
        pthread_attr_destroy(&attr);
        goto fail;
    }
    cache_entry_retain(proxy->cache, entry);

    pthread_t tid;
    error = pthread_create(&tid, &attr, fetcher_routine, args);
    pthread_attr_destroy(&attr);
    if(!error){
        return 0;
    }
    cache_entry_release(proxy->cache, entry);
    http_request_destroy(&args->request);
    free(args);
    proxy_worker_done(proxy);
    errno = error;
    return -1;

fail:
    http_request_destroy(&args->request);
    free(args);
    errno = error;
    return -1;
}

void* fetcher_routine(void* arg){
    fetcher_args_t* args = arg;
    proxy_t* proxy = args->proxy;
    if(load_response(args) < 0){
        int error = errno;
        cache_entry_fail(args->entry, error);
        if(error != ECANCELED && error != EFBIG){
            fprintf(stderr, "fetcher_routine: %s: %s\n", args->entry->key, strerror(error));
        }
    }
    if(args->fd >= 0){
        close(args->fd);
    }
    http_request_destroy(&args->request);
    cache_entry_release(proxy->cache, args->entry);
    free(args);
    proxy_worker_done(proxy);
    return NULL;
}

#include "client.h"
#include "fetcher.h"
#include "http.h"
#include "net.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void send_error(client_args_t* args, int status_code, const char* reason){
    char* data = NULL;
    size_t size = 0;
    if(http_build_error(status_code, reason, &data, &size) == 0){
        net_send_all(args->fd, data, size, args->proxy->stop_pipe[0],
            args->proxy->config.io_timeout_ms);
    }
    free(data);
}

static int read_request(client_args_t* args, http_request_t* request){
    char* buffer = malloc(HTTP_MAX_HEADER_SIZE);
    if(!buffer){
        return -1;
    }

    size_t size = 0;
    int error = 0;
    while(size < HTTP_MAX_HEADER_SIZE){
        ssize_t count = net_recv(args->fd, buffer + size, HTTP_MAX_HEADER_SIZE - size,
            args->proxy->stop_pipe[0], args->proxy->config.io_timeout_ms);
        if(count < 0){
            error = errno;
            break;
        }
        if(!count){
            free(buffer);
            if(!size){
                return 1;
            }
            errno = EPROTO;
            return -1;
        }
        size += (size_t)count;
        http_parse_result_t result = http_parse_request(buffer, size, request);
        if(result == HTTP_PARSE_OK){
            free(buffer);
            return 0;
        }
        if(result == HTTP_PARSE_ERROR){
            error = errno;
            break;
        }
    }
    free(buffer);
    errno = error ? error : EMSGSIZE;
    return -1;
}

static void request_error(client_args_t* args, int error){
    if(error == EPROTO || error == EINVAL){
        send_error(args, 400, "Bad Request");
    }
    else if(error == EMSGSIZE){
        send_error(args, 431, "Request Header Fields Too Large");
    }
    else if(error == ENOTSUP){
        send_error(args, 501, "Not Implemented");
    }
    else if(error == ETIMEDOUT){
        send_error(args, 408, "Request Timeout");
    }
    else if(error == ENOMEM || error == EOVERFLOW){
        send_error(args, 503, "Service Unavailable");
    }
}

static void serve_request(client_args_t* args){
    http_request_t request = {0};
    char* key = NULL;
    int result = read_request(args, &request);
    if(result){
        if(result < 0){
            request_error(args, errno);
        }
        goto done;
    }
    if(strcmp(request.method, "GET") != 0){
        send_error(args, 501, "Not Implemented");
        goto done;
    }

    key = http_cache_key(&request);
    if(!key){
        request_error(args, errno);
        goto done;
    }
    int created = 0;
    args->entry = cache_get_or_create(args->proxy->cache, key, &created);
    if(!args->entry){
        if(errno != ECANCELED){
            send_error(args, 503, "Service Unavailable");
        }
        goto done;
    }
    if(created && fetcher_start(args->proxy, args->entry, &request) < 0){
        int error = errno ? errno : EIO;
        cache_entry_fail(args->entry, error);
        if(error != ECANCELED){
            send_error(args, 503, "Service Unavailable");
        }
        goto done;
    }
    http_request_destroy(&request);
    free(key);
    key = NULL;

    unsigned char buffer[CACHE_BLOCK_SIZE];
    while(1){
        ssize_t count = cache_entry_read(args->entry, &args->offset, buffer, sizeof(buffer));
        if(count < 0){
            int error = errno;
            if(!args->offset && error != ECANCELED){
                if(error == ETIMEDOUT){
                    send_error(args, 504, "Gateway Timeout");
                }
                else if(error == ENOMEM){
                    send_error(args, 503, "Service Unavailable");
                }
                else{
                    send_error(args, 502, "Bad Gateway");
                }
            }
            break;
        }
        if(!count || net_send_all(args->fd, buffer, (size_t)count,
                args->proxy->stop_pipe[0], args->proxy->config.io_timeout_ms) < 0){
            break;
        }
    }

done:
    free(key);
    http_request_destroy(&request);
}

int client_start(proxy_t* proxy, int fd){
    if(!proxy || fd < 0){
        errno = EINVAL;
        return -1;
    }
    if(net_set_nonblock(fd) < 0){
        return -1;
    }
    int flags = fcntl(fd, F_GETFD);
    if(flags < 0 || fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0){
        return -1;
    }

    client_args_t* args = calloc(1, sizeof(*args));
    if(!args){
        return -1;
    }
    args->proxy = proxy;
    args->fd = fd;

    pthread_attr_t attr;
    int error = pthread_attr_init(&attr);
    if(error){
        free(args);
        errno = error;
        return -1;
    }
    error = pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    if(error){
        pthread_attr_destroy(&attr);
        free(args);
        errno = error;
        return -1;
    }
    if(proxy_worker_add(proxy) < 0){
        error = errno;
        pthread_attr_destroy(&attr);
        free(args);
        errno = error;
        return -1;
    }

    pthread_t tid;
    error = pthread_create(&tid, &attr, client_routine, args);
    pthread_attr_destroy(&attr);
    if(!error){
        return 0;
    }
    free(args);
    proxy_worker_done(proxy);
    errno = error;
    return -1;
}

void* client_routine(void* arg){
    client_args_t* args = arg;
    proxy_t* proxy = args->proxy;
    serve_request(args);
    if(args->entry){
        cache_entry_release(proxy->cache, args->entry);
    }
    close(args->fd);
    free(args);
    proxy_worker_done(proxy);
    return NULL;
}

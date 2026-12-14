#define _POSIX_C_SOURCE 200809L

#include "proxy.h"
#include "client.h"
#include "net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static int init_condition(pthread_cond_t* condition){
    pthread_condattr_t attr;
    int error = pthread_condattr_init(&attr);
    if(error){
        return error;
    }
    error = pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    if(!error){
        error = pthread_cond_init(condition, &attr);
    }
    pthread_condattr_destroy(&attr);
    return error;
}

static int prepare_pipe(int descriptors[2]){
    if(pipe(descriptors) < 0){
        return -1;
    }
    for(size_t i = 0; i < 2; i++){
        if(net_set_nonblock(descriptors[i]) < 0){
            return -1;
        }
        int flags = fcntl(descriptors[i], F_GETFD);
        if(flags < 0 || fcntl(descriptors[i], F_SETFD, flags | FD_CLOEXEC) < 0){
            return -1;
        }
    }
    return 0;
}

static int wait_for_worker_completion(proxy_t* proxy, size_t finished){
    int error = 0;
    pthread_mutex_lock(&proxy->lock);
    while(proxy->workers_finished == finished && proxy->active_threads > 1 &&
            !atomic_load(&proxy->stopping))
        {
        error = pthread_cond_wait(&proxy->threads_finished, &proxy->lock);
        if(error){
            break;
        }
    }
    int retry = proxy->workers_finished != finished;
    pthread_mutex_unlock(&proxy->lock);
    if(error){
        errno = error;
        return -1;
    }
    return retry;
}

void proxy_config_init(proxy_config_t* config){
    if(!config){
        return;
    }
    *config = (proxy_config_t){
        .port = PROXY_DEFAULT_PORT,
        .backlog = PROXY_DEFAULT_BACKLOG,
        .cache_size = PROXY_DEFAULT_CACHE_SIZE,
        .max_entry_size = PROXY_DEFAULT_CACHE_SIZE,
        .io_timeout_ms = PROXY_DEFAULT_IO_TIMEOUT_MS,
        .shutdown_timeout_ms = PROXY_DEFAULT_SHUTDOWN_TIMEOUT_MS
    };
}

proxy_t* proxy_init(const proxy_config_t* config){
    if(!config || config->backlog <= 0 || config->cache_size < CACHE_BLOCK_SIZE ||
            !config->max_entry_size || config->io_timeout_ms < -1 ||
            config->shutdown_timeout_ms < 0){
        errno = EINVAL;
        return NULL;
    }

    proxy_t* proxy = calloc(1, sizeof(*proxy));
    if(!proxy){
        return NULL;
    }
    proxy->config = *config;
    proxy->listen_fd = -1;
    proxy->stop_pipe[0] = proxy->stop_pipe[1] = -1;
    atomic_init(&proxy->stopping, 0);

    int error = pthread_mutex_init(&proxy->lock, NULL);
    if(error){
        free(proxy);
        errno = error;
        return NULL;
    }
    error = init_condition(&proxy->threads_finished);
    if(error){
        pthread_mutex_destroy(&proxy->lock);
        free(proxy);
        errno = error;
        return NULL;
    }
    if(prepare_pipe(proxy->stop_pipe) < 0){
        goto fail;
    }
    proxy->listen_fd = net_listen(config->port, config->backlog);
    if(proxy->listen_fd < 0){
        goto fail;
    }

    struct sockaddr_in address;
    socklen_t address_size = sizeof(address);
    if(getsockname(proxy->listen_fd, (struct sockaddr*)&address, &address_size) < 0){
        goto fail;
    }
    proxy->config.port = ntohs(address.sin_port);
    proxy->cache = cache_init(config->cache_size, config->max_entry_size);
    if(!proxy->cache){
        goto fail;
    }
    return proxy;

fail:
    error = errno;
    if(proxy->listen_fd >= 0){
        close(proxy->listen_fd);
    }
    for(size_t i = 0; i < 2; i++){
        if(proxy->stop_pipe[i] >= 0){
            close(proxy->stop_pipe[i]);
        }
    }
    pthread_cond_destroy(&proxy->threads_finished);
    pthread_mutex_destroy(&proxy->lock);
    free(proxy);
    errno = error;
    return NULL;
}

int proxy_worker_add(proxy_t* proxy){
    if(!proxy){
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&proxy->lock);
    if(atomic_load(&proxy->stopping)){
        pthread_mutex_unlock(&proxy->lock);
        errno = ECANCELED;
        return -1;
    }
    if(proxy->active_threads == SIZE_MAX){
        pthread_mutex_unlock(&proxy->lock);
        errno = EOVERFLOW;
        return -1;
    }
    proxy->active_threads++;
    pthread_mutex_unlock(&proxy->lock);
    return 0;
}

void proxy_worker_done(proxy_t* proxy){
    if(!proxy){
        errno = EINVAL;
        return;
    }
    pthread_mutex_lock(&proxy->lock);
    if(!proxy->active_threads){
        pthread_mutex_unlock(&proxy->lock);
        errno = EINVAL;
        return;
    }
    proxy->active_threads--;
    proxy->workers_finished++;
    pthread_cond_broadcast(&proxy->threads_finished);
    pthread_mutex_unlock(&proxy->lock);
}

void proxy_stop(proxy_t* proxy){
    if(!proxy){
        return;
    }
    int error = errno;
    if(!atomic_exchange(&proxy->stopping, 1)){
        ssize_t result;
        do{
            result = write(proxy->stop_pipe[1], "x", 1);
        }while(result < 0 && errno == EINTR);
    }
    pthread_mutex_lock(&proxy->lock);
    pthread_cond_broadcast(&proxy->threads_finished);
    pthread_mutex_unlock(&proxy->lock);
    cache_stop(proxy->cache);
    errno = error;
}

int proxy_run(proxy_t* proxy){
    if(!proxy){
        errno = EINVAL;
        return -1;
    }
    if(proxy_worker_add(proxy) < 0){
        return errno == ECANCELED ? 0 : -1;
    }

    struct pollfd descriptors[2] = {
        {.fd = proxy->listen_fd, .events = POLLIN},
        {.fd = proxy->stop_pipe[0], .events = POLLIN}
    };
    int error = 0;
    while(!atomic_load(&proxy->stopping)){
        int result = poll(descriptors, 2, -1);
        if(result < 0){
            if(errno == EINTR){
                continue;
            }
            error = errno;
            break;
        }
        if((descriptors[0].revents | descriptors[1].revents) & POLLNVAL){
            error = EBADF;
            break;
        }
        if(descriptors[1].revents & (POLLIN | POLLHUP | POLLERR)){
            break;
        }
        if(descriptors[0].revents & (POLLHUP | POLLERR)){
            error = EIO;
            break;
        }
        if(!(descriptors[0].revents & POLLIN)){
            continue;
        }

        pthread_mutex_lock(&proxy->lock);
        size_t finished = proxy->workers_finished;
        pthread_mutex_unlock(&proxy->lock);
        int fd = accept(proxy->listen_fd, NULL, NULL);
        int accept_error = errno;
        if(fd < 0){
            if(atomic_load(&proxy->stopping)){
                break;
            }
            if(accept_error == EMFILE || accept_error == ENFILE){
                int retry = wait_for_worker_completion(proxy, finished);
                if(atomic_load(&proxy->stopping)){
                    break;
                }
                if(retry < 0){
                    error = errno;
                    break;
                }
                if(retry){
                    continue;
                }
            }
            if(accept_error == EINTR || accept_error == EAGAIN ||
                    accept_error == EWOULDBLOCK || accept_error == ECONNABORTED ||
                    accept_error == EPROTO){
                continue;
            }
            error = accept_error;
            break;
        }
        if(client_start(proxy, fd) < 0){
            int client_error = errno;
            close(fd);
            if(client_error != ECANCELED){
                fprintf(stderr, "proxy_run: client_start: %s\n", strerror(client_error));
            }
        }
    }
    proxy_stop(proxy);
    proxy_worker_done(proxy);
    if(error){
        errno = error;
        return -1;
    }
    return 0;
}

int proxy_wait(proxy_t* proxy, int timeout_ms){
    if(!proxy || timeout_ms < -1){
        errno = EINVAL;
        return -1;
    }

    struct timespec deadline = {0};
    if(timeout_ms >= 0){
        if(clock_gettime(CLOCK_MONOTONIC, &deadline) < 0){
            return -1;
        }
        deadline.tv_sec += timeout_ms / 1000;
        deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000;
        if(deadline.tv_nsec >= 1000000000){
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000;
        }
    }

    int error = 0;
    pthread_mutex_lock(&proxy->lock);
    while(proxy->active_threads){
        if(timeout_ms < 0){
            error = pthread_cond_wait(&proxy->threads_finished, &proxy->lock);
        }
        else{
            error = pthread_cond_timedwait(&proxy->threads_finished, &proxy->lock, &deadline);
        }
        if(error && (error != ETIMEDOUT || proxy->active_threads)){
            break;
        }
        error = 0;
    }
    pthread_mutex_unlock(&proxy->lock);
    if(error){
        errno = error;
        return -1;
    }
    return 0;
}

void proxy_destroy(proxy_t* proxy){
    if(!proxy){
        return;
    }
    proxy_stop(proxy);
    if(proxy_wait(proxy, proxy->config.shutdown_timeout_ms) < 0){
        return;
    }

    errno = 0;
    cache_destroy(proxy->cache);
    if(errno){
        return;
    }
    close(proxy->listen_fd);
    close(proxy->stop_pipe[0]);
    close(proxy->stop_pipe[1]);
    pthread_cond_destroy(&proxy->threads_finished);
    pthread_mutex_destroy(&proxy->lock);
    free(proxy);
    errno = 0;
}

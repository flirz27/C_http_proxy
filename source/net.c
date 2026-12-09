#define _POSIX_C_SOURCE 200809L

#include "net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <poll.h>
#include <stdio.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

typedef struct NetDeadline
{
    int timeout_ms;
    int64_t expires_at;
} net_deadline_t;

static int64_t current_time_ms(void){
    struct timespec now;
    if(clock_gettime(CLOCK_MONOTONIC, &now) < 0){
        return -1;
    }
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static int deadline_init(net_deadline_t* deadline, int timeout_ms){
    if(timeout_ms < -1){
        errno = EINVAL;
        return -1;
    }

    deadline->timeout_ms = timeout_ms;
    deadline->expires_at = 0;
    if(timeout_ms > 0){
        int64_t now = current_time_ms();
        if(now < 0){
            return -1;
        }
        deadline->expires_at = now + timeout_ms;
    }
    return 0;
}

static int remaining_timeout(const net_deadline_t* deadline, int* timeout_ms){
    if(deadline->timeout_ms <= 0){
        *timeout_ms = deadline->timeout_ms;
        return 0;
    }

    int64_t now = current_time_ms();
    if(now < 0){
        return -1;
    }
    int64_t remaining = deadline->expires_at - now;
    if(remaining <= 0){
        errno = ETIMEDOUT;
        return -1;
    }
    *timeout_ms = remaining > INT_MAX ? INT_MAX : (int)remaining;
    return 0;
}

static int check_stop(int stop_fd){
    if(stop_fd == -1){
        return 0;
    }

    struct pollfd stop = {.fd = stop_fd, .events = POLLIN};
    int result;
    do{
        result = poll(&stop, 1, 0);
    }while(result < 0 && errno == EINTR);

    if(result < 0){
        return -1;
    }
    if(stop.revents & POLLNVAL){
        errno = EBADF;
        return -1;
    }
    if(stop.revents & (POLLIN | POLLHUP | POLLERR)){
        errno = ECANCELED;
        return -1;
    }
    return 0;
}

static int wait_ready(int fd, short events, int stop_fd, const net_deadline_t* deadline){
    struct pollfd descriptors[2] = {
        {.fd = fd, .events = events},
        {.fd = stop_fd, .events = POLLIN}
    };

    while(1){
        int timeout_ms;
        if(remaining_timeout(deadline, &timeout_ms) < 0){
            return -1;
        }

        int result = poll(descriptors, 2, timeout_ms);
        if(result < 0){
            if(errno == EINTR){
                continue;
            }
            return -1;
        }
        if(!result){
            errno = ETIMEDOUT;
            return -1;
        }
        if((descriptors[0].revents | descriptors[1].revents) & POLLNVAL){
            errno = EBADF;
            return -1;
        }
        if(descriptors[1].revents & (POLLIN | POLLHUP | POLLERR)){
            errno = ECANCELED;
            return -1;
        }
        if(descriptors[0].revents & (events | POLLHUP | POLLERR)){
            return 0;
        }
    }
}

int net_set_nonblock(int fd){
    int flags;
    do{
        flags = fcntl(fd, F_GETFL);
    }while(flags < 0 && errno == EINTR);
    if(flags < 0){
        return -1;
    }

    int result;
    do{
        result = fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }while(result < 0 && errno == EINTR);
    return result;
}

int net_listen(uint16_t port, int backlog){
    if(backlog <= 0){
        errno = EINVAL;
        return -1;
    }

    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if(fd < 0){
        return -1;
    }

    int reuse = 1;
    struct sockaddr_in address = {
        .sin_family = AF_INET,
        .sin_port = htons(port),
        .sin_addr = {.s_addr = htonl(INADDR_ANY)}
    };
    if(setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0 ||
            bind(fd, (struct sockaddr*)&address, sizeof(address)) < 0 ||
            listen(fd, backlog) < 0){
        int error = errno;
        close(fd);
        errno = error;
        return -1;
    }
    return fd;
}

int net_connect(const char* host, uint16_t port, int stop_fd, int timeout_ms){
    if(!host || !*host || !port || stop_fd < -1){
        errno = EINVAL;
        return -1;
    }

    net_deadline_t deadline;
    if(deadline_init(&deadline, timeout_ms) < 0 || check_stop(stop_fd) < 0){
        return -1;
    }

    char service[6];
    snprintf(service, sizeof(service), "%u", (unsigned int)port);
    struct addrinfo hints = {
        .ai_family = AF_UNSPEC,
        .ai_socktype = SOCK_STREAM,
        .ai_flags = AI_NUMERICSERV
    };
    struct addrinfo* addresses = NULL;
    int result = getaddrinfo(host, service, &hints, &addresses);
    if(result){
        if(result != EAI_SYSTEM){
            errno = result == EAI_MEMORY ? ENOMEM :
                result == EAI_AGAIN ? EAGAIN : EHOSTUNREACH;
        }
        return -1;
    }

    int fd = -1;
    int error = EHOSTUNREACH;
    for(struct addrinfo* address = addresses; address; address = address->ai_next){
        int timeout;
        if(check_stop(stop_fd) < 0 || remaining_timeout(&deadline, &timeout) < 0){
            error = errno;
            break;
        }

        fd = socket(address->ai_family,
            address->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, address->ai_protocol);
        if(fd < 0){
            error = errno;
            continue;
        }

        result = connect(fd, address->ai_addr, address->ai_addrlen);
        if(result < 0){
            if(errno != EINPROGRESS && errno != EALREADY && errno != EINTR){
                goto next_address;
            }
            if(wait_ready(fd, POLLOUT, stop_fd, &deadline) < 0){
                error = errno;
                close(fd);
                fd = -1;
                break;
            }

            int socket_error = 0;
            socklen_t error_size = sizeof(socket_error);
            if(getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &error_size) < 0){
                goto next_address;
            }
            if(socket_error){
                errno = socket_error;
                goto next_address;
            }
        }

        if(check_stop(stop_fd) < 0){
            error = errno;
            close(fd);
            fd = -1;
        }
        break;

next_address:
        error = errno;
        close(fd);
        fd = -1;
    }

    freeaddrinfo(addresses);
    if(fd < 0){
        errno = error;
    }
    return fd;
}

ssize_t net_recv(int fd, void* data, size_t size, int stop_fd, int timeout_ms){
    if(fd < 0){
        errno = EBADF;
        return -1;
    }
    if((!data && size) || stop_fd < -1 || stop_fd == fd){
        errno = EINVAL;
        return -1;
    }

    net_deadline_t deadline;
    if(deadline_init(&deadline, timeout_ms) < 0){
        return -1;
    }
    if(!size){
        return 0;
    }
    size_t count = size > (size_t)SSIZE_MAX ? (size_t)SSIZE_MAX : size;

    while(1){
        if(wait_ready(fd, POLLIN, stop_fd, &deadline) < 0){
            return -1;
        }

        ssize_t result = recv(fd, data, count, MSG_DONTWAIT);
        if(result >= 0){
            return result;
        }
        if(errno == EINTR){
            continue;
        }
        if(errno != EAGAIN && errno != EWOULDBLOCK){
            return -1;
        }
        if(!timeout_ms){
            errno = ETIMEDOUT;
            return -1;
        }
    }
}

int net_send_all(int fd, const void* data, size_t size, int stop_fd, int timeout_ms){
    if(fd < 0){
        errno = EBADF;
        return -1;
    }
    if((!data && size) || stop_fd < -1 || stop_fd == fd){
        errno = EINVAL;
        return -1;
    }

    net_deadline_t deadline;
    if(deadline_init(&deadline, timeout_ms) < 0){
        return -1;
    }
    size_t offset = 0;
    while(offset < size){
        if(wait_ready(fd, POLLOUT, stop_fd, &deadline) < 0){
            return -1;
        }

        size_t count = size - offset;
        if(count > (size_t)SSIZE_MAX){
            count = (size_t)SSIZE_MAX;
        }
        ssize_t result = send(fd, (const char*)data + offset, count, MSG_DONTWAIT | MSG_NOSIGNAL);
        if(result > 0){
            offset += (size_t)result;
            continue;
        }
        if(!result){
            errno = EPIPE;
            return -1;
        }
        if(errno == EINTR){
            continue;
        }
        if(errno != EAGAIN && errno != EWOULDBLOCK){
            return -1;
        }
        if(!timeout_ms){
            errno = ETIMEDOUT;
            return -1;
        }
    }
    return 0;
}

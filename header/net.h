#ifndef NET_H
#define NET_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

int net_set_nonblock(int fd);
int net_listen(uint16_t port, int backlog);
int net_connect(const char* host, uint16_t port, int stop_fd, int timeout_ms);
ssize_t net_recv(int fd, void* data, size_t size, int stop_fd, int timeout_ms);
int net_send_all(int fd, const void* data, size_t size, int stop_fd, int timeout_ms);

#endif

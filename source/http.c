#include "http.h"
#include "picohttpparser.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

typedef struct ParsedMessage
{
    struct phr_header* headers;
    size_t count;
    size_t size;
    const char* method;
    size_t method_size;
    const char* path;
    size_t path_size;
    const char* reason;
    size_t reason_size;
    int status_code;
    int minor_version;
} parsed_message_t;

typedef struct HttpBuffer
{
    char* data;
    size_t size;
    size_t capacity;
} http_buffer_t;

static char* string_copy(const char* data, size_t size){
    if(size == SIZE_MAX){
        errno = EOVERFLOW;
        return NULL;
    }

    char* copy = malloc(size + 1);
    if(!copy){
        return NULL;
    }

    if(size){
        memcpy(copy, data, size);
    }
    copy[size] = '\0';
    return copy;
}

static int buffer_append(http_buffer_t* buffer, const char* format, ...){
    va_list args;
    va_list copy;
    va_start(args, format);
    va_copy(copy, args);
    int count = vsnprintf(NULL, 0, format, copy);
    va_end(copy);

    if(count < 0 || (size_t)count > SIZE_MAX - buffer->size - 1){
        va_end(args);
        errno = EOVERFLOW;
        return -1;
    }

    size_t needed = buffer->size + (size_t)count + 1;
    if(needed > buffer->capacity){
        size_t capacity = buffer->capacity ? buffer->capacity : 256;
        while(capacity < needed){
            if(capacity > SIZE_MAX / 2){
                capacity = needed;
                break;
            }
            capacity *= 2;
        }

        char* data = realloc(buffer->data, capacity);
        if(!data){
            va_end(args);
            return -1;
        }
        buffer->data = data;
        buffer->capacity = capacity;
    }

    vsnprintf(buffer->data + buffer->size, buffer->capacity - buffer->size, format, args);
    va_end(args);
    buffer->size += (size_t)count;
    return 0;
}

static int header_is(const struct phr_header* header, const char* name){
    return header->name_len == strlen(name) &&
        strncasecmp(header->name, name, header->name_len) == 0;
}

static http_parse_result_t parse_message(const char* data, size_t size,
        int response, parsed_message_t* message){
    memset(message, 0, sizeof(*message));
    if(!data && size){
        errno = EINVAL;
        return HTTP_PARSE_ERROR;
    }

    size_t limit = size < HTTP_MAX_HEADER_SIZE ? size : HTTP_MAX_HEADER_SIZE;
    message->count = limit / 3 + 1;
    message->headers = malloc(message->count * sizeof(*message->headers));
    if(!message->headers){
        return HTTP_PARSE_ERROR;
    }

    int result;
    if(response){
        result = phr_parse_response(data ? data : "", limit, &message->minor_version,
            &message->status_code, &message->reason, &message->reason_size,
            message->headers, &message->count, 0);
    }
    else{
        result = phr_parse_request(data ? data : "", limit, &message->method,
            &message->method_size, &message->path, &message->path_size,
            &message->minor_version, message->headers, &message->count, 0);
    }

    if(result < 0){
        free(message->headers);
        message->headers = NULL;
        if(result == -2 && size < HTTP_MAX_HEADER_SIZE){
            return HTTP_PARSE_INCOMPLETE;
        }
        errno = result == -2 ? EMSGSIZE : EPROTO;
        return HTTP_PARSE_ERROR;
    }

    if(message->minor_version != 0 && message->minor_version != 1){
        free(message->headers);
        message->headers = NULL;
        errno = ENOTSUP;
        return HTTP_PARSE_ERROR;
    }

    for(size_t i = 0; i < message->count; i++){
        if(!message->headers[i].name){
            free(message->headers);
            message->headers = NULL;
            errno = EPROTO;
            return HTTP_PARSE_ERROR;
        }
    }

    message->size = (size_t)result;
    return HTTP_PARSE_OK;
}

static int parse_number(const char* data, size_t size, size_t* number){
    if(!size){
        errno = EPROTO;
        return -1;
    }

    size_t value = 0;
    for(size_t i = 0; i < size; i++){
        if(data[i] < '0' || data[i] > '9'){
            errno = EPROTO;
            return -1;
        }
        size_t digit = (size_t)(data[i] - '0');
        if(value > (SIZE_MAX - digit) / 10){
            errno = EOVERFLOW;
            return -1;
        }
        value = value * 10 + digit;
    }

    *number = value;
    return 0;
}

static int message_length(const parsed_message_t* message, size_t* length,
        int* has_length, int* chunked){
    *length = 0;
    *has_length = 0;
    *chunked = 0;

    for(size_t i = 0; i < message->count; i++){
        const struct phr_header* header = &message->headers[i];
        if(header_is(header, "Content-Length")){
            if(*has_length){
                errno = EPROTO;
                return -1;
            }
            if(parse_number(header->value, header->value_len, length) < 0){
                return -1;
            }
            *has_length = 1;
        }
        else if(header_is(header, "Transfer-Encoding")){
            if(*chunked || header->value_len != 7 ||
                    strncasecmp(header->value, "chunked", 7) != 0){
                errno = ENOTSUP;
                return -1;
            }
            *chunked = 1;
        }
    }

    if(*has_length && *chunked){
        errno = EPROTO;
        return -1;
    }
    return 0;
}

static int valid_host(const char* host){
    if(!host || !*host){
        return 0;
    }
    if(strchr(host, ':')){
        struct in6_addr address;
        return inet_pton(AF_INET6, host, &address) == 1;
    }
    for(const unsigned char* p = (const unsigned char*)host; *p; p++){
        if(!((*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') ||
                (*p >= '0' && *p <= '9') || *p == '-' || *p == '.' || *p == '_')){
            return 0;
        }
    }
    return 1;
}

static int parse_authority(const char* data, size_t size, char** host, uint16_t* port){
    size_t host_start = 0;
    size_t host_size = size;
    size_t port_start = size;

    if(size && data[0] == '['){
        const char* end = memchr(data, ']', size);
        if(!end){
            errno = EPROTO;
            return -1;
        }
        host_start = 1;
        host_size = (size_t)(end - data) - 1;
        size_t next = (size_t)(end - data) + 1;
        if(next < size){
            if(data[next] != ':'){
                errno = EPROTO;
                return -1;
            }
            port_start = next + 1;
        }
        if(!memchr(data + host_start, ':', host_size)){
            errno = EPROTO;
            return -1;
        }
    }
    else{
        const char* colon = memchr(data, ':', size);
        if(colon){
            host_size = (size_t)(colon - data);
            port_start = host_size + 1;
        }
    }

    if(!host_size || (size && data[size - 1] == ':')){
        errno = EPROTO;
        return -1;
    }

    size_t port_value = 80;
    if(port_start < size && parse_number(data + port_start, size - port_start, &port_value) < 0){
        return -1;
    }
    if(!port_value || port_value > UINT16_MAX){
        errno = EPROTO;
        return -1;
    }

    char* result = string_copy(data + host_start, host_size);
    if(!result){
        return -1;
    }
    if(!valid_host(result)){
        free(result);
        errno = EPROTO;
        return -1;
    }
    for(char* p = result; *p; p++){
        *p = (char)tolower((unsigned char)*p);
    }

    *host = result;
    *port = (uint16_t)port_value;
    return 0;
}

static int request_target(const parsed_message_t* message, http_request_t* request){
    const char* host = NULL;
    size_t host_size = 0;
    for(size_t i = 0; i < message->count; i++){
        if(header_is(&message->headers[i], "Host")){
            if(host){
                errno = EPROTO;
                return -1;
            }
            host = message->headers[i].value;
            host_size = message->headers[i].value_len;
        }
    }

    const char* path = message->path;
    size_t path_size = message->path_size;
    if(memchr(path, '#', path_size)){
        errno = EPROTO;
        return -1;
    }

    if(path_size >= 7 && strncasecmp(path, "http://", 7) == 0){
        host = path + 7;
        host_size = 0;
        while(host_size < path_size - 7 && host[host_size] != '/' && host[host_size] != '?'){
            host_size++;
        }
        path += 7 + host_size;
        path_size -= 7 + host_size;
    }
    else if(!path_size || path[0] != '/'){
        errno = ENOTSUP;
        return -1;
    }

    if(!host){
        errno = EPROTO;
        return -1;
    }
    if(parse_authority(host, host_size, &request->host, &request->port) < 0){
        return -1;
    }

    if(!path_size){
        request->path = string_copy("/", 1);
    }
    else if(path[0] == '?'){
        request->path = malloc(path_size + 2);
        if(request->path){
            request->path[0] = '/';
            memcpy(request->path + 1, path, path_size);
            request->path[path_size + 1] = '\0';
        }
    }
    else{
        request->path = string_copy(path, path_size);
    }
    return request->path ? 0 : -1;
}

http_parse_result_t http_parse_request(const char* data, size_t size, http_request_t* request){
    if(!request){
        errno = EINVAL;
        return HTTP_PARSE_ERROR;
    }

    parsed_message_t message;
    http_parse_result_t result = parse_message(data, size, 0, &message);
    if(result != HTTP_PARSE_OK){
        return result;
    }

    http_request_t parsed = {0};
    size_t length;
    int has_length;
    int chunked;
    if(message_length(&message, &length, &has_length, &chunked) < 0){
        goto fail;
    }
    if(chunked || (has_length && length)){
        errno = ENOTSUP;
        goto fail;
    }
    if(request_target(&message, &parsed) < 0){
        goto fail;
    }

    parsed.method = string_copy(message.method, message.method_size);
    parsed.headers = string_copy(data, message.size);
    if(!parsed.method || !parsed.headers){
        goto fail;
    }
    parsed.headers_size = message.size;
    parsed.major_version = 1;
    parsed.minor_version = message.minor_version;

    free(message.headers);
    *request = parsed;
    return HTTP_PARSE_OK;

fail:
    free(message.headers);
    http_request_destroy(&parsed);
    return HTTP_PARSE_ERROR;
}

http_parse_result_t http_parse_response(const char* data, size_t size, http_response_t* response){
    if(!response){
        errno = EINVAL;
        return HTTP_PARSE_ERROR;
    }

    parsed_message_t message;
    http_parse_result_t result = parse_message(data, size, 1, &message);
    if(result != HTTP_PARSE_OK){
        return result;
    }

    http_response_t parsed = {0};
    if(message.status_code < 100 || message.status_code > 599){
        errno = EPROTO;
        goto fail;
    }
    if(message_length(&message, &parsed.content_length, &parsed.has_content_length,
            &parsed.chunked) < 0){
        goto fail;
    }
    parsed.headers = string_copy(data, message.size);
    if(!parsed.headers){
        goto fail;
    }
    parsed.headers_size = message.size;
    parsed.status_code = message.status_code;
    parsed.major_version = 1;
    parsed.minor_version = message.minor_version;

    free(message.headers);
    *response = parsed;
    return HTTP_PARSE_OK;

fail:
    free(message.headers);
    http_response_destroy(&parsed);
    return HTTP_PARSE_ERROR;
}

int http_request_copy(http_request_t* dest, const http_request_t* source){
    if(!dest || !source || !source->method || !source->host || !source->path ||
            (!source->headers && source->headers_size)){
        errno = EINVAL;
        return -1;
    }
    if(dest == source){
        return 0;
    }

    http_request_t copy = *source;
    copy.method = string_copy(source->method, strlen(source->method));
    copy.host = string_copy(source->host, strlen(source->host));
    copy.path = string_copy(source->path, strlen(source->path));
    copy.headers = source->headers ? string_copy(source->headers, source->headers_size) : NULL;
    if(!copy.method || !copy.host || !copy.path || (source->headers && !copy.headers)){
        http_request_destroy(&copy);
        return -1;
    }

    *dest = copy;
    return 0;
}

void http_request_destroy(http_request_t* request){
    if(!request){
        return;
    }
    free(request->method);
    free(request->host);
    free(request->path);
    free(request->headers);
    memset(request, 0, sizeof(*request));
}

void http_response_destroy(http_response_t* response){
    if(!response){
        return;
    }
    free(response->headers);
    memset(response, 0, sizeof(*response));
}

static int valid_request(const http_request_t* request){
    if(!request || !request->method || !valid_host(request->host) || !request->port ||
            !request->path || request->path[0] != '/'){
        errno = EINVAL;
        return 0;
    }
    for(const unsigned char* p = (const unsigned char*)request->path; *p; p++){
        if(*p <= ' ' || *p == 127 || *p == '#'){
            errno = EINVAL;
            return 0;
        }
    }
    if(strcmp(request->method, "GET") != 0){
        errno = ENOTSUP;
        return 0;
    }
    return 1;
}

char* http_cache_key(const http_request_t* request){
    if(!valid_request(request)){
        return NULL;
    }

    http_buffer_t buffer = {0};
    int ipv6 = strchr(request->host, ':') != NULL;
    if(buffer_append(&buffer, "http://%s%s%s:%u%s", ipv6 ? "[" : "",
            request->host, ipv6 ? "]" : "", (unsigned int)request->port, request->path) < 0){
        free(buffer.data);
        return NULL;
    }
    return buffer.data;
}

static int connection_header(const parsed_message_t* message, const struct phr_header* header){
    const char* names[] = {
        "Connection", "Proxy-Connection", "Keep-Alive", "Transfer-Encoding",
        "TE", "Trailer", "Upgrade", "Proxy-Authorization", "Proxy-Authenticate"
    };
    for(size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++){
        if(header_is(header, names[i])){
            return 1;
        }
    }

    for(size_t i = 0; i < message->count; i++){
        const struct phr_header* connection = &message->headers[i];
        if(!header_is(connection, "Connection") && !header_is(connection, "Proxy-Connection")){
            continue;
        }
        size_t pos = 0;
        while(pos < connection->value_len){
            while(pos < connection->value_len &&
                    (connection->value[pos] == ',' || connection->value[pos] == ' ' ||
                    connection->value[pos] == '\t')){
                pos++;
            }
            size_t start = pos;
            while(pos < connection->value_len && connection->value[pos] != ','){
                pos++;
            }
            size_t end = pos;
            while(end > start && (connection->value[end - 1] == ' ' ||
                    connection->value[end - 1] == '\t')){
                end--;
            }
            if(end - start == header->name_len &&
                    strncasecmp(connection->value + start, header->name, header->name_len) == 0){
                return 1;
            }
        }
    }
    return 0;
}

int http_build_request(const http_request_t* request, char** data, size_t* size){
    if(!data || !size){
        errno = EINVAL;
        return -1;
    }
    *data = NULL;
    *size = 0;
    if(!valid_request(request)){
        return -1;
    }

    parsed_message_t message = {0};
    http_buffer_t buffer = {0};
    if(request->headers || request->headers_size){
        if(parse_message(request->headers, request->headers_size, 0, &message) != HTTP_PARSE_OK){
            errno = EPROTO;
            return -1;
        }
        size_t length;
        int has_length;
        int chunked;
        if(message_length(&message, &length, &has_length, &chunked) < 0){
            goto fail;
        }
        if(chunked || (has_length && length)){
            errno = ENOTSUP;
            goto fail;
        }
    }

    int ipv6 = strchr(request->host, ':') != NULL;
    if(buffer_append(&buffer, "GET %s HTTP/1.0\r\nHost: %s%s%s", request->path,
            ipv6 ? "[" : "", request->host, ipv6 ? "]" : "") < 0){
        goto fail;
    }
    if(request->port != 80 && buffer_append(&buffer, ":%u", (unsigned int)request->port) < 0){
        goto fail;
    }
    if(buffer_append(&buffer, "\r\nConnection: close\r\nAccept-Encoding: identity\r\n") < 0){
        goto fail;
    }
    for(size_t i = 0; i < message.count; i++){
        const struct phr_header* header = &message.headers[i];
        if(header_is(header, "Host") || header_is(header, "Content-Length") ||
                header_is(header, "Accept-Encoding") || connection_header(&message, header)){
            continue;
        }
        if(buffer_append(&buffer, "%.*s: %.*s\r\n", (int)header->name_len, header->name,
                (int)header->value_len, header->value) < 0){
            goto fail;
        }
    }
    if(buffer_append(&buffer, "\r\n") < 0){
        goto fail;
    }

    free(message.headers);
    *data = buffer.data;
    *size = buffer.size;
    return 0;

fail:
    free(message.headers);
    free(buffer.data);
    return -1;
}

int http_build_response(const http_response_t* response, char** data, size_t* size){
    if(!data || !size){
        errno = EINVAL;
        return -1;
    }
    *data = NULL;
    *size = 0;
    if(!response || !response->headers){
        errno = EINVAL;
        return -1;
    }

    parsed_message_t message;
    if(parse_message(response->headers, response->headers_size, 1, &message) != HTTP_PARSE_OK){
        errno = EPROTO;
        return -1;
    }

    http_buffer_t buffer = {0};
    size_t length;
    int has_length;
    int chunked;
    if(message_length(&message, &length, &has_length, &chunked) < 0){
        goto fail;
    }
    if(chunked || message.status_code == 101){
        errno = ENOTSUP;
        goto fail;
    }
    if(message.status_code < 100 || message.status_code > 599){
        errno = EPROTO;
        goto fail;
    }
    if(buffer_append(&buffer, "HTTP/1.0 %d %.*s\r\n", message.status_code,
            (int)message.reason_size, message.reason) < 0){
        goto fail;
    }
    for(size_t i = 0; i < message.count; i++){
        const struct phr_header* header = &message.headers[i];
        if(connection_header(&message, header)){
            continue;
        }
        if(buffer_append(&buffer, "%.*s: %.*s\r\n", (int)header->name_len, header->name,
                (int)header->value_len, header->value) < 0){
            goto fail;
        }
    }
    if(buffer_append(&buffer, "Connection: close\r\n\r\n") < 0){
        goto fail;
    }

    free(message.headers);
    *data = buffer.data;
    *size = buffer.size;
    return 0;

fail:
    free(message.headers);
    free(buffer.data);
    return -1;
}

int http_build_error(int status_code, const char* reason, char** data, size_t* size){
    if(!data || !size){
        errno = EINVAL;
        return -1;
    }
    *data = NULL;
    *size = 0;
    if(status_code < 400 || status_code > 599 || !reason || !*reason){
        errno = EINVAL;
        return -1;
    }
    for(const unsigned char* p = (const unsigned char*)reason; *p; p++){
        if(*p < ' ' || *p == 127){
            errno = EINVAL;
            return -1;
        }
    }

    http_buffer_t body = {0};
    http_buffer_t message = {0};
    if(buffer_append(&body, "%d %s\n", status_code, reason) < 0 ||
            buffer_append(&message,
                "HTTP/1.0 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\n"
                "Content-Length: %zu\r\nConnection: close\r\n\r\n%s",
                status_code, reason, body.size, body.data) < 0){
        free(body.data);
        free(message.data);
        return -1;
    }

    free(body.data);
    *data = message.data;
    *size = message.size;
    return 0;
}

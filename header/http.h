#ifndef HTTP_H
#define HTTP_H

#include <stddef.h>
#include <stdint.h>

#define HTTP_MAX_HEADER_SIZE (64 * 1024)

typedef enum {
    HTTP_PARSE_ERROR = -1,
    HTTP_PARSE_INCOMPLETE = 0,
    HTTP_PARSE_OK = 1
} http_parse_result_t;

typedef struct HttpRequest
{
    char* method;
    char* host;
    uint16_t port;
    char* path;
    char* headers;
    size_t headers_size;
    int major_version;
    int minor_version;
} http_request_t;

typedef struct HttpResponse
{
    int status_code;
    int major_version;
    int minor_version;
    char* headers;
    size_t headers_size;
    size_t content_length;
    int has_content_length;
    int chunked;
} http_response_t;

http_parse_result_t http_parse_request(const char* data, size_t size, http_request_t* request);
http_parse_result_t http_parse_response(const char* data, size_t size, http_response_t* response);

int http_request_copy(http_request_t* dest, const http_request_t* source);
void http_request_destroy(http_request_t* request);
void http_response_destroy(http_response_t* response);

char* http_cache_key(const http_request_t* request);
int http_build_request(const http_request_t* request, char** data, size_t* size);
int http_build_response(const http_response_t* response, char** data, size_t* size);
int http_build_error(int status_code, const char* reason, char** data, size_t* size);

#endif

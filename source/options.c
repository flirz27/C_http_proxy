#include "options.h"

#include <errno.h>
#include <getopt.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>

static void print_help(const char* program){
    printf("Usage: %s [options]\n"
        "  -p, --port PORT              Listening port, 0 selects a free port (default: 80)\n"
        "  -b, --backlog COUNT          Pending connection queue (default: 128)\n"
        "  -c, --cache-size SIZE        Cache target size (default: 64M, minimum: 16K)\n"
        "  -m, --max-entry-size SIZE    Maximum response size, including headers (default: 64M)\n"
        "  -t, --timeout MS             I/O timeout; -1 disables it (default: 30000)\n"
        "  -s, --shutdown-timeout MS    Shutdown deadline, must be positive (default: 5000)\n"
        "  -h, --help                   Show this help\n"
        "SIZE is bytes or an integer followed by K, M or G (powers of 1024).\n"
        "The cache may temporarily grow when all entries are in use.\n"
        "SIGINT, SIGTERM and SIGQUIT stop the proxy; a second signal forces exit.\n",
        program);
}

static int parse_int(const char* text, int minimum, int maximum, int* result){
    if(!text || !*text || !((*text >= '0' && *text <= '9') || *text == '-')){
        return -1;
    }
    errno = 0;
    char* end;
    intmax_t value = strtoimax(text, &end, 10);
    if(errno || end == text || *end || value < minimum || value > maximum){
        return -1;
    }
    *result = (int)value;
    return 0;
}

static int parse_size(const char* text, size_t* result){
    if(!text || *text < '0' || *text > '9'){
        return -1;
    }
    errno = 0;
    char* end;
    uintmax_t value = strtoumax(text, &end, 10);
    if(errno || !value){
        return -1;
    }

    uintmax_t multiplier = 1;
    if(*end){
        if(end[1]){
            return -1;
        }
        switch(*end){
            case 'k': case 'K': multiplier = UINTMAX_C(1024); break;
            case 'm': case 'M': multiplier = UINTMAX_C(1024) * 1024; break;
            case 'g': case 'G': multiplier = UINTMAX_C(1024) * 1024 * 1024; break;
            default: return -1;
        }
    }
    if(value > SIZE_MAX / multiplier){
        return -1;
    }
    *result = (size_t)(value * multiplier);
    return 0;
}

int options_parse(int argc, char** argv, proxy_config_t* config){
    const struct option options[] = {
        {"port", required_argument, NULL, 'p'},
        {"backlog", required_argument, NULL, 'b'},
        {"cache-size", required_argument, NULL, 'c'},
        {"max-entry-size", required_argument, NULL, 'm'},
        {"timeout", required_argument, NULL, 't'},
        {"shutdown-timeout", required_argument, NULL, 's'},
        {"help", no_argument, NULL, 'h'},
        {NULL, 0, NULL, 0}
    };
    opterr = 0;
    int option;
    while((option = getopt_long(argc, argv, "p:b:c:m:t:s:h", options, NULL)) != -1){
        int value;
        int result = 0;
        switch(option){
            case 'p':
                result = parse_int(optarg, 0, UINT16_MAX, &value);
                if(!result){
                    config->port = (uint16_t)value;
                }
                break;
            case 'b': result = parse_int(optarg, 1, INT_MAX, &config->backlog); break;
            case 'c':
                result = parse_size(optarg, &config->cache_size);
                if(!result && config->cache_size < CACHE_BLOCK_SIZE){
                    result = -1;
                }
                break;
            case 'm': result = parse_size(optarg, &config->max_entry_size); break;
            case 't': result = parse_int(optarg, -1, INT_MAX, &config->io_timeout_ms); break;
            case 's': result = parse_int(optarg, 1, INT_MAX, &config->shutdown_timeout_ms); break;
            case 'h': print_help(argv[0]); return 1;
            default:
                fprintf(stderr, "Invalid option or missing value: %s\n", argv[optind - 1]);
                return -1;
        }
        if(result < 0){
            fprintf(stderr, "Invalid value for -%c: %s\n", option, optarg);
            return -1;
        }
    }
    if(optind != argc){
        fprintf(stderr, "Unexpected argument: %s\n", argv[optind]);
        return -1;
    }
    return 0;
}

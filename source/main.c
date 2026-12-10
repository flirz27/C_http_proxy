#define _POSIX_C_SOURCE 200809L

#include "proxy.h"

#include <errno.h>
#include <getopt.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef struct RunArgs
{
    proxy_t* proxy;
    pthread_t main_tid;
    int result;
    int error;
} run_args_t;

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

static int parse_args(int argc, char** argv, proxy_config_t* config){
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

static void force_exit(int signal_number){
    _Exit(signal_number == SIGALRM ? EXIT_FAILURE : 128 + signal_number);
}

static int setup_signals(sigset_t* signals, sigset_t* stop_signals){
    sigemptyset(stop_signals);
    sigaddset(stop_signals, SIGINT);
    sigaddset(stop_signals, SIGTERM);
    sigaddset(stop_signals, SIGQUIT);
    *signals = *stop_signals;
    sigaddset(signals, SIGUSR1);
    int error = pthread_sigmask(SIG_BLOCK, signals, NULL);
    if(error){
        errno = error;
        return -1;
    }

    struct sigaction action = {0};
    sigemptyset(&action.sa_mask);
    action.sa_handler = force_exit;
    if(sigaction(SIGALRM, &action, NULL) < 0 || sigaction(SIGINT, &action, NULL) < 0 ||
            sigaction(SIGTERM, &action, NULL) < 0 || sigaction(SIGQUIT, &action, NULL) < 0){
        return -1;
    }
    action.sa_handler = SIG_IGN;
    if(sigaction(SIGPIPE, &action, NULL) < 0){
        return -1;
    }
    sigset_t alarm_signal;
    sigemptyset(&alarm_signal);
    sigaddset(&alarm_signal, SIGALRM);
    error = pthread_sigmask(SIG_UNBLOCK, &alarm_signal, NULL);
    if(error){
        errno = error;
        return -1;
    }
    return 0;
}

static void* run_proxy(void* arg){
    run_args_t* args = arg;
    args->result = proxy_run(args->proxy);
    args->error = args->result < 0 ? errno : 0;
    int error = pthread_kill(args->main_tid, SIGUSR1);
    if(error){
        _Exit(EXIT_FAILURE);
    }
    return NULL;
}

static void arm_watchdog(timer_t timer, int timeout_ms){
    struct itimerspec timeout = {
        .it_value = {
            .tv_sec = timeout_ms / 1000,
            .tv_nsec = (long)(timeout_ms % 1000) * 1000000
        }
    };
    if(timer_settime(timer, 0, &timeout, NULL) < 0){
        _Exit(EXIT_FAILURE);
    }
}

int main(int argc, char** argv){
    proxy_config_t config;
    proxy_config_init(&config);
    int result = parse_args(argc, argv, &config);
    if(result){
        return result > 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    sigset_t signals;
    sigset_t stop_signals;
    if(setup_signals(&signals, &stop_signals) < 0){
        perror("setup_signals");
        return EXIT_FAILURE;
    }
    struct sigevent event = {.sigev_notify = SIGEV_SIGNAL, .sigev_signo = SIGALRM};
    timer_t watchdog;
    if(timer_create(CLOCK_MONOTONIC, &event, &watchdog) < 0){
        perror("timer_create");
        return EXIT_FAILURE;
    }

    proxy_t* proxy = proxy_init(&config);
    if(!proxy){
        perror("proxy_init");
        timer_delete(watchdog);
        return EXIT_FAILURE;
    }
    run_args_t args = {.proxy = proxy, .main_tid = pthread_self()};
    pthread_t runner;
    int error = pthread_create(&runner, NULL, run_proxy, &args);
    if(error){
        fprintf(stderr, "pthread_create: %s\n", strerror(error));
        arm_watchdog(watchdog, config.shutdown_timeout_ms);
        proxy_destroy(proxy);
        timer_delete(watchdog);
        return EXIT_FAILURE;
    }
    printf("Proxy listening on 0.0.0.0:%u\n", (unsigned int)proxy->config.port);
    fflush(stdout);

    int signal_number;
    error = sigwait(&signals, &signal_number);
    arm_watchdog(watchdog, config.shutdown_timeout_ms);
    if(error){
        fprintf(stderr, "sigwait: %s\n", strerror(error));
    }
    int mask_error = pthread_sigmask(SIG_UNBLOCK, &stop_signals, NULL);
    if(mask_error){
        _Exit(EXIT_FAILURE);
    }
    proxy_stop(proxy);
    int join_error = pthread_join(runner, NULL);
    if(join_error){
        fprintf(stderr, "pthread_join: %s\n", strerror(join_error));
        _Exit(EXIT_FAILURE);
    }
    if(proxy_wait(proxy, config.shutdown_timeout_ms) < 0){
        perror("proxy_wait");
        _Exit(EXIT_FAILURE);
    }
    if(args.result < 0){
        fprintf(stderr, "proxy_run: %s\n", strerror(args.error));
    }
    proxy_destroy(proxy);
    if(errno){
        perror("proxy_destroy");
        _Exit(EXIT_FAILURE);
    }
    struct itimerspec disabled = {0};
    if(timer_settime(watchdog, 0, &disabled, NULL) < 0){
        _Exit(EXIT_FAILURE);
    }
    timer_delete(watchdog);
    return error || args.result < 0 ? EXIT_FAILURE : EXIT_SUCCESS;
}

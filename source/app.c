#define _POSIX_C_SOURCE 200809L

#include "app.h"

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef struct App
{
    proxy_t* proxy;
    pthread_t main_tid;
    pthread_t runner;
    timer_t watchdog;
    sigset_t signals;
    sigset_t stop_signals;
    int shutdown_timeout_ms;
    int watchdog_created;
    int watchdog_armed;
    int runner_started;
    int run_result;
    int run_error;
} app_t;

static void force_exit(int signal_number){
    _Exit(signal_number == SIGALRM ? EXIT_FAILURE : 128 + signal_number);
}

static int setup_signals(app_t* app){
    sigemptyset(&app->stop_signals);
    sigaddset(&app->stop_signals, SIGINT);
    sigaddset(&app->stop_signals, SIGTERM);
    sigaddset(&app->stop_signals, SIGQUIT);
    app->signals = app->stop_signals;
    sigaddset(&app->signals, SIGUSR1);
    int error = pthread_sigmask(SIG_BLOCK, &app->signals, NULL);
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

static void arm_watchdog(app_t* app){
    if(app->watchdog_armed){
        return;
    }
    struct itimerspec timeout = {
        .it_value = {
            .tv_sec = app->shutdown_timeout_ms / 1000,
            .tv_nsec = (long)(app->shutdown_timeout_ms % 1000) * 1000000
        }
    };
    if(timer_settime(app->watchdog, 0, &timeout, NULL) < 0){
        _Exit(EXIT_FAILURE);
    }
    app->watchdog_armed = 1;
}

static void* run_proxy(void* arg){
    app_t* app = arg;
    app->run_result = proxy_run(app->proxy);
    app->run_error = app->run_result < 0 ? errno : 0;
    int error = pthread_kill(app->main_tid, SIGUSR1);
    if(error){
        _Exit(EXIT_FAILURE);
    }
    return NULL;
}

static int app_init(app_t* app, const proxy_config_t* config){
    app->main_tid = pthread_self();
    app->shutdown_timeout_ms = config->shutdown_timeout_ms;
    if(setup_signals(app) < 0){
        perror("setup_signals");
        return -1;
    }
    struct sigevent event = {.sigev_notify = SIGEV_SIGNAL,
        .sigev_signo = SIGALRM};
    if(timer_create(CLOCK_MONOTONIC, &event, &app->watchdog) < 0){
        perror("timer_create");
        return -1;
    }
    app->watchdog_created = 1;
    app->proxy = proxy_init(config);
    if(!app->proxy){
        perror("proxy_init");
        return -1;
    }
    return 0;
}

static int app_start(app_t* app){
    int error = pthread_create(&app->runner, NULL, run_proxy, app);
    if(error){
        arm_watchdog(app);
        fprintf(stderr, "pthread_create: %s\n", strerror(error));
        return -1;
    }
    app->runner_started = 1;
    printf("Proxy listening on 0.0.0.0:%u\n", (unsigned int)app->proxy->config.port);
    fflush(stdout);
    return 0;
}

static int app_wait(app_t* app){
    int signal_number;
    int error = sigwait(&app->signals, &signal_number);
    arm_watchdog(app);
    if(error){
        fprintf(stderr, "sigwait: %s\n", strerror(error));
        return -1;
    }
    return 0;
}

static void app_cleanup(app_t* app){
    if(app->proxy){
        proxy_destroy(app->proxy);
        if(errno){
            perror("proxy_destroy");
            _Exit(EXIT_FAILURE);
        }
        app->proxy = NULL;
    }
    if(app->watchdog_created){
        struct itimerspec disabled = {0};
        if(timer_settime(app->watchdog, 0, &disabled, NULL) < 0){
            _Exit(EXIT_FAILURE);
        }
        timer_delete(app->watchdog);
        app->watchdog_created = 0;
        app->watchdog_armed = 0;
    }
}

static int app_shutdown(app_t* app){
    if(!app->proxy){
        app_cleanup(app);
        return 0;
    }
    arm_watchdog(app);
    int error = pthread_sigmask(SIG_UNBLOCK, &app->stop_signals, NULL);
    if(error){
        _Exit(EXIT_FAILURE);
    }
    proxy_stop(app->proxy);
    if(app->runner_started){
        error = pthread_join(app->runner, NULL);
        if(error){
            fprintf(stderr, "pthread_join: %s\n", strerror(error));
            _Exit(EXIT_FAILURE);
        }
        app->runner_started = 0;
    }
    if(proxy_wait(app->proxy, app->shutdown_timeout_ms) < 0){
        perror("proxy_wait");
        _Exit(EXIT_FAILURE);
    }
    int result = app->run_result;
    if(result < 0){
        fprintf(stderr, "proxy_run: %s\n", strerror(app->run_error));
    }
    app_cleanup(app);
    return result;
}

int app_run(const proxy_config_t* config){
    if(!config || config->shutdown_timeout_ms <= 0){
        errno = EINVAL;
        perror("app_run");
        return EXIT_FAILURE;
    }

    app_t app = {0};
    int failed = app_init(&app, config) < 0;
    if(!failed){
        failed = app_start(&app) < 0;
        if(!failed){
            failed = app_wait(&app) < 0;
        }
    }
    int result = app_shutdown(&app);
    return failed || result < 0 ? EXIT_FAILURE : EXIT_SUCCESS;
}

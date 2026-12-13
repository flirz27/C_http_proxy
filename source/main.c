#include "app.h"
#include "options.h"

#include <stdlib.h>

int main(int argc, char** argv){
    proxy_config_t config;
    proxy_config_init(&config);

    int result = options_parse(argc, argv, &config);
    if(result){
        return result > 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    return app_run(&config);
}

#ifndef __BUSYWAIT_H__
#define __BUSYWAIT_H__

#include <stdint.h>
#include <time.h>

static void busy_wait_us_clock(double microseconds) {
    struct timespec start, now;
    long target_ns = microseconds * 1000L;

    clock_gettime(CLOCK_MONOTONIC, &start);

    while (1) {
        clock_gettime(CLOCK_MONOTONIC, &now);

        long elapsed_ns = (now.tv_sec - start.tv_sec) * 1000000000L +
                          (now.tv_nsec - start.tv_nsec);

        if (elapsed_ns >= target_ns) {
            break;
        }
    }
}

#endif
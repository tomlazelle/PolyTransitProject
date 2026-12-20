# PolyTransit benchmark report (full profile)

> **Read this first.** These numbers compare the SDKs with a direct RabbitMQ client on one machine, one broker node and one workload. They are not production capacity claims. See docs/benchmarks.md for what each scenario does and does not measure.

## Environment

* Date (UTC): 2026-12-20T03:37:25Z   Git commit: `363097d-dirty`   Runs per case: 3
* Host: Linux 7.0.0-48-generic, 16 CPUs, 62,618 MB RAM, Python 3.14.4 (orchestrator)
* Broker: RabbitMQ 4.4.1 on Erlang/OTP 29.1.3, rabbit@04c0fa16dfff
* dotnet: .NET 10.0.15, polytransit 0.1.0-alpha.2, RabbitMQ.Client 7.3.1
* python: CPython 3.14.4, polytransit 0.1.0a2, aio-pika 10.2.6
* typescript: Node 22.22.1 (V8 12.4.254.21-node.35), polytransit 0.1.0-alpha.2, amqplib 2.4.4

**Failures across all cases: 0**

## publish-confirm

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256, inFlight=1, queueType=classic | dotnet | sdk | 4,199 | 0.220 | 0.336 | 0.501 | 5.39 | 98 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | dotnet | raw | 5,089 | 0.182 | 0.259 | 0.405 | 3.89 | 66 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | python | sdk | 2,087 | 0.447 | 0.614 | 0.854 | 5.79 | 55 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | python | raw | 3,545 | 0.261 | 0.375 | 0.501 | 2.94 | 55 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | typescript | sdk | 4,214 | 0.216 | 0.327 | 0.487 | 1.98 | 128 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | typescript | raw | 5,263 | 0.172 | 0.261 | 0.396 | 1.08 | 83 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | dotnet | sdk | 28,639 | 0.525 | 0.799 | 1.526 | 1.80 | 105 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | dotnet | raw | 33,378 | 0.448 | 0.656 | 1.278 | 1.07 | 71 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | python | sdk | 3,708 | 4.152 | 5.045 | 6.617 | 5.36 | 55 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | python | raw | 7,209 | 2.120 | 2.856 | 3.883 | 2.73 | 55 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | typescript | sdk | 20,950 | 0.715 | 1.106 | 1.594 | 0.97 | 135 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | typescript | raw | 32,066 | 0.467 | 0.758 | 1.477 | 0.47 | 92 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | dotnet | sdk | 51,295 | 1.165 | 1.916 | 2.853 | 1.24 | 109 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | dotnet | raw | 67,870 | 0.902 | 1.361 | 1.976 | 0.73 | 77 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | python | sdk | 3,764 | 16.560 | 19.692 | 25.868 | 5.31 | 55 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | python | raw | 7,067 | 8.510 | 10.760 | 14.659 | 2.82 | 55 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | typescript | sdk | 29,802 | 1.935 | 3.025 | 6.367 | 0.71 | 159 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | typescript | raw | 63,583 | 0.965 | 1.483 | 1.707 | 0.25 | 93 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | dotnet | sdk | 28,376 | 0.557 | 0.782 | 1.270 | 1.64 | 114 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | dotnet | raw | 31,987 | 0.502 | 0.690 | 1.067 | 1.12 | 79 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | python | sdk | 3,663 | 4.178 | 5.406 | 6.468 | 5.42 | 55 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | python | raw | 7,075 | 2.158 | 2.781 | 3.725 | 2.80 | 55 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | typescript | sdk | 20,518 | 0.714 | 1.148 | 1.644 | 0.94 | 160 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | typescript | raw | 28,622 | 0.534 | 0.775 | 0.991 | 0.43 | 95 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | dotnet | sdk | 19,667 | 0.695 | 1.465 | 1.838 | 2.94 | 120 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | dotnet | raw | 22,313 | 0.619 | 1.251 | 1.811 | 2.35 | 86 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | python | sdk | 2,802 | 5.504 | 6.704 | 8.729 | 7.11 | 55 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | python | raw | 5,916 | 2.531 | 3.639 | 4.663 | 3.35 | 55 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | typescript | sdk | 8,034 | 1.803 | 2.662 | 4.069 | 2.57 | 164 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | typescript | raw | 15,780 | 0.933 | 1.409 | 1.938 | 1.25 | 102 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | dotnet | sdk | 4,360 | 3.391 | 6.063 | 9.790 | 19.87 | 329 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | dotnet | raw | 4,345 | 3.445 | 5.734 | 9.520 | 15.12 | 183 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | python | sdk | 982 | 15.907 | 18.580 | 26.014 | 20.35 | 56 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | python | raw | 2,630 | 5.751 | 7.810 | 11.105 | 7.57 | 55 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | typescript | sdk | 1,087 | 14.697 | 18.330 | 24.044 | 18.92 | 266 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | typescript | raw | 2,147 | 6.759 | 9.427 | 12.853 | 9.45 | 142 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | dotnet | sdk | 1,122 | 0.862 | 1.019 | 1.423 | 4.26 | 329 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | dotnet | raw | 1,159 | 0.828 | 0.993 | 1.748 | 3.54 | 183 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | python | sdk | 830 | 1.154 | 1.463 | 2.348 | 6.75 | 56 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | python | raw | 1,010 | 0.953 | 1.146 | 1.833 | 3.75 | 55 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | typescript | sdk | 1,073 | 0.892 | 1.096 | 2.001 | 2.39 | 266 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | typescript | raw | 1,145 | 0.831 | 1.021 | 1.994 | 1.47 | 142 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | dotnet | sdk | 11,322 | 1.367 | 1.609 | 2.287 | 1.53 | 329 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | dotnet | raw | 11,674 | 1.326 | 1.580 | 2.146 | 0.95 | 183 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | python | sdk | 4,064 | 3.895 | 4.829 | 7.052 | 4.84 | 56 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | python | raw | 8,272 | 1.931 | 2.507 | 3.041 | 2.15 | 55 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | typescript | sdk | 9,741 | 1.427 | 2.357 | 3.349 | 0.93 | 266 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | typescript | raw | 11,719 | 1.334 | 1.510 | 2.009 | 0.40 | 142 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | dotnet | sdk | 34,723 | 1.676 | 2.557 | 3.186 | 1.09 | 329 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | dotnet | raw | 38,953 | 1.508 | 2.256 | 2.946 | 0.63 | 183 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | python | sdk | 4,115 | 15.037 | 18.268 | 22.613 | 4.85 | 56 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | python | raw | 10,279 | 6.068 | 7.010 | 10.580 | 1.94 | 55 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | typescript | sdk | 24,541 | 2.394 | 3.402 | 6.638 | 0.77 | 266 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | typescript | raw | 33,470 | 1.756 | 2.412 | 4.408 | 0.27 | 142 | 0 |

Throughput relative to the direct client (same language, same case):

| case | SDK | SDK msg/s | direct client msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256, inFlight=1, queueType=classic | dotnet | 4,199 | 5,089 | 0.83x |
| payloadBytes=256, inFlight=16, queueType=classic | dotnet | 28,639 | 33,378 | 0.86x |
| payloadBytes=256, inFlight=64, queueType=classic | dotnet | 51,295 | 67,870 | 0.76x |
| payloadBytes=1024, inFlight=16, queueType=classic | dotnet | 28,376 | 31,987 | 0.89x |
| payloadBytes=16384, inFlight=16, queueType=classic | dotnet | 19,667 | 22,313 | 0.88x |
| payloadBytes=131072, inFlight=16, queueType=classic | dotnet | 4,360 | 4,345 | 1.00x |
| payloadBytes=256, inFlight=1, queueType=quorum | dotnet | 1,122 | 1,159 | 0.97x |
| payloadBytes=256, inFlight=16, queueType=quorum | dotnet | 11,322 | 11,674 | 0.97x |
| payloadBytes=256, inFlight=64, queueType=quorum | dotnet | 34,723 | 38,953 | 0.89x |
| payloadBytes=256, inFlight=1, queueType=classic | python | 2,087 | 3,545 | 0.59x |
| payloadBytes=256, inFlight=16, queueType=classic | python | 3,708 | 7,209 | 0.51x |
| payloadBytes=256, inFlight=64, queueType=classic | python | 3,764 | 7,067 | 0.53x |
| payloadBytes=1024, inFlight=16, queueType=classic | python | 3,663 | 7,075 | 0.52x |
| payloadBytes=16384, inFlight=16, queueType=classic | python | 2,802 | 5,916 | 0.47x |
| payloadBytes=131072, inFlight=16, queueType=classic | python | 982 | 2,630 | 0.37x |
| payloadBytes=256, inFlight=1, queueType=quorum | python | 830 | 1,010 | 0.82x |
| payloadBytes=256, inFlight=16, queueType=quorum | python | 4,064 | 8,272 | 0.49x |
| payloadBytes=256, inFlight=64, queueType=quorum | python | 4,115 | 10,279 | 0.40x |
| payloadBytes=256, inFlight=1, queueType=classic | typescript | 4,214 | 5,263 | 0.80x |
| payloadBytes=256, inFlight=16, queueType=classic | typescript | 20,950 | 32,066 | 0.65x |
| payloadBytes=256, inFlight=64, queueType=classic | typescript | 29,802 | 63,583 | 0.47x |
| payloadBytes=1024, inFlight=16, queueType=classic | typescript | 20,518 | 28,622 | 0.72x |
| payloadBytes=16384, inFlight=16, queueType=classic | typescript | 8,034 | 15,780 | 0.51x |
| payloadBytes=131072, inFlight=16, queueType=classic | typescript | 1,087 | 2,147 | 0.51x |
| payloadBytes=256, inFlight=1, queueType=quorum | typescript | 1,073 | 1,145 | 0.94x |
| payloadBytes=256, inFlight=16, queueType=quorum | typescript | 9,741 | 11,719 | 0.83x |
| payloadBytes=256, inFlight=64, queueType=quorum | typescript | 24,541 | 33,470 | 0.73x |

## consume

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | dotnet | sdk | 37,012 | - | - | - | 3.04 | 102 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | dotnet | raw | 48,566 | - | - | - | 1.97 | 75 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | python | sdk | 5,079 | - | - | - | 3.91 | 55 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | python | raw | 12,462 | - | - | - | 1.56 | 55 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | typescript | sdk | 30,972 | - | - | - | 0.84 | 129 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | typescript | raw | 51,248 | - | - | - | 0.42 | 84 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | dotnet | sdk | 43,719 | - | - | - | 2.21 | 123 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | dotnet | raw | 59,606 | - | - | - | 1.39 | 78 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | python | sdk | 4,909 | - | - | - | 4.07 | 55 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | python | raw | 12,252 | - | - | - | 1.62 | 55 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | typescript | sdk | 41,302 | - | - | - | 0.52 | 142 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | typescript | raw | 71,370 | - | - | - | 0.26 | 85 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | dotnet | sdk | 20,620 | - | - | - | 3.73 | 124 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | dotnet | raw | 24,278 | - | - | - | 3.02 | 79 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | python | sdk | 4,406 | - | - | - | 4.53 | 55 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | python | raw | 10,607 | - | - | - | 1.86 | 55 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | typescript | sdk | 17,770 | - | - | - | 1.15 | 147 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | typescript | raw | 25,447 | - | - | - | 0.76 | 125 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | dotnet | sdk | 11,630 | - | - | - | 1.87 | 130 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | dotnet | raw | 12,125 | - | - | - | 1.18 | 80 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | python | sdk | 4,956 | - | - | - | 3.99 | 55 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | python | raw | 9,238 | - | - | - | 1.77 | 55 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | typescript | sdk | 11,989 | - | - | - | 0.70 | 160 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | typescript | raw | 11,888 | - | - | - | 0.35 | 125 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | dotnet | sdk | 35,735 | - | - | - | 2.40 | 134 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | dotnet | raw | 38,414 | - | - | - | 2.03 | 81 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | python | sdk | 4,947 | - | - | - | 4.03 | 55 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | python | raw | 12,975 | - | - | - | 1.54 | 55 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | typescript | sdk | 31,047 | - | - | - | 0.56 | 170 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | typescript | raw | 40,010 | - | - | - | 0.22 | 125 | 0 |

Throughput relative to the direct client (same language, same case):

| case | SDK | SDK msg/s | direct client msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | dotnet | 37,012 | 48,566 | 0.76x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | dotnet | 43,719 | 59,606 | 0.73x |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | dotnet | 20,620 | 24,278 | 0.85x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | dotnet | 11,630 | 12,125 | 0.96x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | dotnet | 35,735 | 38,414 | 0.93x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | python | 5,079 | 12,462 | 0.41x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | python | 4,909 | 12,252 | 0.40x |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | python | 4,406 | 10,607 | 0.42x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | python | 4,956 | 9,238 | 0.54x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | python | 4,947 | 12,975 | 0.38x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | typescript | 30,972 | 51,248 | 0.60x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | typescript | 41,302 | 71,370 | 0.58x |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | typescript | 17,770 | 25,447 | 0.70x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | typescript | 11,989 | 11,888 | 1.01x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | typescript | 31,047 | 40,010 | 0.78x |

## concurrency

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | dotnet | sdk | 177 | - | - | - | 1.54 | 99 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | dotnet | raw | 180 | - | - | - | 1.12 | 64 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | python | sdk | 170 | - | - | - | 0.98 | 55 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | python | raw | 176 | - | - | - | 0.61 | 55 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | typescript | sdk | 175 | - | - | - | 0.82 | 105 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | typescript | raw | 178 | - | - | - | 0.59 | 83 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | dotnet | sdk | 708 | - | - | - | 0.43 | 110 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | dotnet | raw | 708 | - | - | - | 0.29 | 76 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | python | sdk | 617 | - | - | - | 0.54 | 55 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | python | raw | 673 | - | - | - | 0.28 | 55 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | typescript | sdk | 695 | - | - | - | 0.30 | 122 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | typescript | raw | 703 | - | - | - | 0.21 | 83 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | dotnet | sdk | 2,752 | - | - | - | 0.31 | 111 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | dotnet | raw | 2,815 | - | - | - | 0.16 | 76 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | python | sdk | 2,592 | - | - | - | 0.49 | 55 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | python | raw | 2,463 | - | - | - | 0.19 | 55 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | typescript | sdk | 2,711 | - | - | - | 0.13 | 125 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | typescript | raw | 2,789 | - | - | - | 0.06 | 83 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | dotnet | sdk | 10,716 | - | - | - | 0.25 | 114 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | dotnet | raw | 11,145 | - | - | - | 0.17 | 77 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | python | sdk | 4,836 | - | - | - | 0.41 | 55 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | python | raw | 9,951 | - | - | - | 0.18 | 55 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | typescript | sdk | 10,709 | - | - | - | 0.07 | 126 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | typescript | raw | 10,861 | - | - | - | 0.04 | 83 | 0 |

Throughput relative to the direct client (same language, same case):

| case | SDK | SDK msg/s | direct client msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | dotnet | 177 | 180 | 0.99x |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | dotnet | 708 | 708 | 1.00x |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | dotnet | 2,752 | 2,815 | 0.98x |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | dotnet | 10,716 | 11,145 | 0.96x |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | python | 170 | 176 | 0.97x |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | python | 617 | 673 | 0.92x |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | python | 2,592 | 2,463 | 1.05x |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | python | 4,836 | 9,951 | 0.49x |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | typescript | 175 | 178 | 0.98x |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | typescript | 695 | 703 | 0.99x |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | typescript | 2,711 | 2,789 | 0.97x |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | typescript | 10,709 | 10,861 | 0.99x |

## validation

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256 | dotnet | validate | 87,944 | 0.010 | 0.017 | 0.025 | 0.67 | 66 | 0 |
| payloadBytes=256 | dotnet | parse | 1,326,513 | 0.001 | 0.001 | 0.003 | 0.04 | 60 | 0 |
| payloadBytes=256 | python | validate | 51,908 | 0.018 | 0.030 | 0.040 | 0.96 | 55 | 0 |
| payloadBytes=256 | python | parse | 719,453 | 0.001 | 0.001 | 0.002 | 0.07 | 55 | 0 |
| payloadBytes=256 | typescript | validate | 1,497,242 | 0.001 | 0.001 | 0.001 | 0.04 | 82 | 0 |
| payloadBytes=256 | typescript | parse | 1,816,086 | 0.000 | 0.001 | 0.001 | 0.03 | 82 | 0 |
| payloadBytes=4096 | dotnet | validate | 186,398 | 0.005 | 0.008 | 0.014 | 0.38 | 71 | 0 |
| payloadBytes=4096 | dotnet | parse | 522,774 | 0.002 | 0.002 | 0.003 | 0.10 | 66 | 0 |
| payloadBytes=4096 | python | validate | 46,566 | 0.019 | 0.031 | 0.038 | 1.07 | 55 | 0 |
| payloadBytes=4096 | python | parse | 259,761 | 0.004 | 0.004 | 0.009 | 0.19 | 55 | 0 |
| payloadBytes=4096 | typescript | validate | 510,131 | 0.002 | 0.002 | 0.003 | 0.10 | 94 | 0 |
| payloadBytes=4096 | typescript | parse | 576,927 | 0.002 | 0.002 | 0.002 | 0.09 | 94 | 0 |
| payloadBytes=65536 | dotnet | validate | 115,134 | 0.007 | 0.010 | 0.025 | 0.56 | 73 | 0 |
| payloadBytes=65536 | dotnet | parse | 180,377 | 0.002 | 0.013 | 0.020 | 0.34 | 72 | 0 |
| payloadBytes=65536 | python | validate | 19,284 | 0.048 | 0.069 | 0.093 | 2.58 | 55 | 0 |
| payloadBytes=65536 | python | parse | 24,324 | 0.043 | 0.053 | 0.066 | 2.06 | 55 | 0 |
| payloadBytes=65536 | typescript | validate | 48,043 | 0.019 | 0.029 | 0.051 | 1.04 | 94 | 0 |
| payloadBytes=65536 | typescript | parse | 51,294 | 0.018 | 0.028 | 0.049 | 0.97 | 94 | 0 |

Throughput relative to the JSON parse only (same language, same case):

| case | SDK | SDK msg/s | JSON parse only msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256 | dotnet | 87,944 | 1,326,513 | 0.07x |
| payloadBytes=4096 | dotnet | 186,398 | 522,774 | 0.36x |
| payloadBytes=65536 | dotnet | 115,134 | 180,377 | 0.64x |
| payloadBytes=256 | python | 51,908 | 719,453 | 0.07x |
| payloadBytes=4096 | python | 46,566 | 259,761 | 0.18x |
| payloadBytes=65536 | python | 19,284 | 24,324 | 0.79x |
| payloadBytes=256 | typescript | 1,497,242 | 1,816,086 | 0.82x |
| payloadBytes=4096 | typescript | 510,131 | 576,927 | 0.88x |
| payloadBytes=65536 | typescript | 48,043 | 51,294 | 0.94x |


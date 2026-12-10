# PolyTransit benchmark report (full profile)

> **Read this first.** These numbers compare the SDKs with a direct RabbitMQ client on one machine, one broker node and one workload. They are not production capacity claims. See docs/benchmarks.md for what each scenario does and does not measure.

## Environment

* Date (UTC): 2026-12-10T15:31:04Z   Git commit: `0b6ec5e-dirty`   Runs per case: 3
* Host: Linux 7.0.0-48-generic, 16 CPUs, 62,618 MB RAM, Python 3.14.4 (orchestrator)
* Broker: RabbitMQ 4.4.1 on Erlang/OTP 29.1.3, rabbit@2ca38287a3c4
* dotnet: .NET 10.0.15, polytransit 0.1.0-alpha.1, RabbitMQ.Client 7.3.0
* python: CPython 3.14.4, polytransit 0.1.0a1, aio-pika 10.2.3
* typescript: Node 22.22.1 (V8 12.4.254.21-node.35), polytransit 0.1.0-alpha.1, amqplib 2.4.3

**Failures across all cases: 0**

## publish-confirm

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256, inFlight=1, queueType=classic | dotnet | sdk | 4,277 | 0.224 | 0.348 | 0.439 | 5.97 | 95 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | dotnet | raw | 5,411 | 0.178 | 0.240 | 0.304 | 3.86 | 65 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | python | sdk | 2,398 | 0.395 | 0.546 | 0.621 | 5.22 | 46 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | python | raw | 3,884 | 0.246 | 0.325 | 0.404 | 2.73 | 42 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | typescript | sdk | 4,833 | 0.195 | 0.283 | 0.357 | 1.78 | 122 | 0 |
| payloadBytes=256, inFlight=1, queueType=classic | typescript | raw | 5,935 | 0.161 | 0.220 | 0.273 | 0.96 | 84 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | dotnet | sdk | 27,746 | 0.567 | 0.738 | 1.378 | 1.89 | 100 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | dotnet | raw | 32,217 | 0.501 | 0.626 | 0.735 | 0.96 | 71 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | python | sdk | 4,131 | 3.805 | 4.318 | 5.589 | 4.84 | 47 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | python | raw | 7,899 | 1.973 | 2.383 | 2.873 | 2.52 | 42 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | typescript | sdk | 21,549 | 0.719 | 1.017 | 1.380 | 0.94 | 125 | 0 |
| payloadBytes=256, inFlight=16, queueType=classic | typescript | raw | 31,937 | 0.497 | 0.659 | 0.763 | 0.45 | 92 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | dotnet | sdk | 51,125 | 1.152 | 2.007 | 2.833 | 1.25 | 104 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | dotnet | raw | 70,626 | 0.868 | 1.330 | 1.701 | 0.76 | 73 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | python | sdk | 4,079 | 15.516 | 17.427 | 19.487 | 4.90 | 47 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | python | raw | 7,949 | 7.974 | 8.963 | 9.394 | 2.51 | 43 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | typescript | sdk | 33,612 | 1.801 | 2.648 | 3.071 | 0.65 | 148 | 0 |
| payloadBytes=256, inFlight=64, queueType=classic | typescript | raw | 63,829 | 0.938 | 1.475 | 1.711 | 0.25 | 93 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | dotnet | sdk | 26,752 | 0.583 | 0.844 | 1.370 | 1.93 | 107 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | dotnet | raw | 31,336 | 0.516 | 0.656 | 0.836 | 1.07 | 74 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | python | sdk | 3,922 | 4.006 | 4.580 | 4.937 | 5.09 | 47 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | python | raw | 7,864 | 2.017 | 2.286 | 2.770 | 2.54 | 43 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | typescript | sdk | 20,354 | 0.737 | 1.077 | 1.386 | 0.91 | 151 | 0 |
| payloadBytes=1024, inFlight=16, queueType=classic | typescript | raw | 29,364 | 0.560 | 0.704 | 0.795 | 0.37 | 96 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | dotnet | sdk | 21,276 | 0.645 | 1.367 | 1.635 | 2.98 | 115 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | dotnet | raw | 24,862 | 0.581 | 1.106 | 1.387 | 2.27 | 86 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | python | sdk | 2,909 | 5.388 | 6.273 | 7.265 | 6.87 | 48 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | python | raw | 6,598 | 2.388 | 2.838 | 3.445 | 3.02 | 43 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | typescript | sdk | 8,709 | 1.726 | 2.412 | 2.804 | 2.40 | 158 | 0 |
| payloadBytes=16384, inFlight=16, queueType=classic | typescript | raw | 17,977 | 0.842 | 1.142 | 1.339 | 1.13 | 104 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | dotnet | sdk | 5,118 | 2.954 | 4.828 | 7.029 | 18.14 | 266 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | dotnet | raw | 5,768 | 2.715 | 3.863 | 5.080 | 11.58 | 197 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | python | sdk | 1,032 | 15.361 | 16.836 | 18.412 | 19.36 | 59 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | python | raw | 2,853 | 5.513 | 6.357 | 7.038 | 7.00 | 48 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | typescript | sdk | 1,153 | 14.035 | 15.914 | 19.914 | 17.87 | 260 | 0 |
| payloadBytes=131072, inFlight=16, queueType=classic | typescript | raw | 2,292 | 6.479 | 8.742 | 9.580 | 8.88 | 145 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | dotnet | sdk | 1,126 | 0.867 | 1.014 | 1.238 | 4.04 | 266 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | dotnet | raw | 1,173 | 0.828 | 0.976 | 1.174 | 3.06 | 197 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | python | sdk | 880 | 1.129 | 1.310 | 1.470 | 6.02 | 59 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | python | raw | 1,039 | 0.949 | 1.114 | 1.264 | 3.46 | 48 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | typescript | sdk | 1,090 | 0.893 | 1.061 | 1.287 | 2.21 | 260 | 0 |
| payloadBytes=256, inFlight=1, queueType=quorum | typescript | raw | 1,176 | 0.830 | 0.982 | 1.159 | 1.38 | 145 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | dotnet | sdk | 11,350 | 1.374 | 1.645 | 2.096 | 1.70 | 266 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | dotnet | raw | 11,986 | 1.324 | 1.463 | 1.633 | 0.84 | 197 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | python | sdk | 4,423 | 3.667 | 4.248 | 5.002 | 4.47 | 59 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | python | raw | 8,617 | 1.917 | 2.277 | 2.496 | 2.02 | 48 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | typescript | sdk | 10,762 | 1.364 | 2.119 | 2.369 | 0.89 | 260 | 0 |
| payloadBytes=256, inFlight=16, queueType=quorum | typescript | raw | 12,008 | 1.317 | 1.447 | 1.638 | 0.38 | 145 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | dotnet | sdk | 34,855 | 1.652 | 2.668 | 3.187 | 1.25 | 266 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | dotnet | raw | 38,844 | 1.518 | 2.284 | 2.756 | 0.60 | 197 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | python | sdk | 4,489 | 14.011 | 16.202 | 18.416 | 4.44 | 60 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | python | raw | 10,553 | 5.965 | 7.250 | 8.019 | 1.89 | 48 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | typescript | sdk | 25,346 | 2.416 | 3.271 | 3.914 | 0.75 | 260 | 0 |
| payloadBytes=256, inFlight=64, queueType=quorum | typescript | raw | 36,580 | 1.613 | 2.234 | 2.421 | 0.26 | 145 | 0 |

Throughput relative to the direct client (same language, same case):

| case | SDK | SDK msg/s | direct client msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256, inFlight=1, queueType=classic | dotnet | 4,277 | 5,411 | 0.79x |
| payloadBytes=256, inFlight=16, queueType=classic | dotnet | 27,746 | 32,217 | 0.86x |
| payloadBytes=256, inFlight=64, queueType=classic | dotnet | 51,125 | 70,626 | 0.72x |
| payloadBytes=1024, inFlight=16, queueType=classic | dotnet | 26,752 | 31,336 | 0.85x |
| payloadBytes=16384, inFlight=16, queueType=classic | dotnet | 21,276 | 24,862 | 0.86x |
| payloadBytes=131072, inFlight=16, queueType=classic | dotnet | 5,118 | 5,768 | 0.89x |
| payloadBytes=256, inFlight=1, queueType=quorum | dotnet | 1,126 | 1,173 | 0.96x |
| payloadBytes=256, inFlight=16, queueType=quorum | dotnet | 11,350 | 11,986 | 0.95x |
| payloadBytes=256, inFlight=64, queueType=quorum | dotnet | 34,855 | 38,844 | 0.90x |
| payloadBytes=256, inFlight=1, queueType=classic | python | 2,398 | 3,884 | 0.62x |
| payloadBytes=256, inFlight=16, queueType=classic | python | 4,131 | 7,899 | 0.52x |
| payloadBytes=256, inFlight=64, queueType=classic | python | 4,079 | 7,949 | 0.51x |
| payloadBytes=1024, inFlight=16, queueType=classic | python | 3,922 | 7,864 | 0.50x |
| payloadBytes=16384, inFlight=16, queueType=classic | python | 2,909 | 6,598 | 0.44x |
| payloadBytes=131072, inFlight=16, queueType=classic | python | 1,032 | 2,853 | 0.36x |
| payloadBytes=256, inFlight=1, queueType=quorum | python | 880 | 1,039 | 0.85x |
| payloadBytes=256, inFlight=16, queueType=quorum | python | 4,423 | 8,617 | 0.51x |
| payloadBytes=256, inFlight=64, queueType=quorum | python | 4,489 | 10,553 | 0.43x |
| payloadBytes=256, inFlight=1, queueType=classic | typescript | 4,833 | 5,935 | 0.81x |
| payloadBytes=256, inFlight=16, queueType=classic | typescript | 21,549 | 31,937 | 0.67x |
| payloadBytes=256, inFlight=64, queueType=classic | typescript | 33,612 | 63,829 | 0.53x |
| payloadBytes=1024, inFlight=16, queueType=classic | typescript | 20,354 | 29,364 | 0.69x |
| payloadBytes=16384, inFlight=16, queueType=classic | typescript | 8,709 | 17,977 | 0.48x |
| payloadBytes=131072, inFlight=16, queueType=classic | typescript | 1,153 | 2,292 | 0.50x |
| payloadBytes=256, inFlight=1, queueType=quorum | typescript | 1,090 | 1,176 | 0.93x |
| payloadBytes=256, inFlight=16, queueType=quorum | typescript | 10,762 | 12,008 | 0.90x |
| payloadBytes=256, inFlight=64, queueType=quorum | typescript | 25,346 | 36,580 | 0.69x |

## consume

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | dotnet | sdk | 35,458 | - | - | - | 3.22 | 100 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | dotnet | raw | 48,928 | - | - | - | 2.12 | 71 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | python | sdk | 5,301 | - | - | - | 3.74 | 46 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | python | raw | 12,355 | - | - | - | 1.58 | 42 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | typescript | sdk | 33,079 | - | - | - | 0.78 | 125 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | typescript | raw | 57,238 | - | - | - | 0.37 | 84 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | dotnet | sdk | 48,492 | - | - | - | 2.35 | 107 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | dotnet | raw | 69,431 | - | - | - | 1.64 | 74 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | python | sdk | 5,242 | - | - | - | 3.81 | 46 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | python | raw | 12,763 | - | - | - | 1.57 | 42 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | typescript | sdk | 45,721 | - | - | - | 0.46 | 139 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | typescript | raw | 85,778 | - | - | - | 0.21 | 84 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | dotnet | sdk | 22,148 | - | - | - | 3.75 | 110 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | dotnet | raw | 23,994 | - | - | - | 2.94 | 76 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | python | sdk | 4,750 | - | - | - | 4.21 | 47 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | python | raw | 11,206 | - | - | - | 1.76 | 42 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | typescript | sdk | 21,820 | - | - | - | 0.95 | 146 | 0 |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | typescript | raw | 29,557 | - | - | - | 0.67 | 124 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | dotnet | sdk | 12,073 | - | - | - | 1.97 | 114 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | dotnet | raw | 12,238 | - | - | - | 0.88 | 78 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | python | sdk | 4,980 | - | - | - | 4.00 | 47 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | python | raw | 9,001 | - | - | - | 1.88 | 42 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | typescript | sdk | 12,407 | - | - | - | 0.65 | 158 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | typescript | raw | 12,206 | - | - | - | 0.30 | 128 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | dotnet | sdk | 35,228 | - | - | - | 2.67 | 116 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | dotnet | raw | 39,860 | - | - | - | 2.22 | 78 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | python | sdk | 5,129 | - | - | - | 3.90 | 47 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | python | raw | 12,429 | - | - | - | 1.61 | 42 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | typescript | sdk | 34,757 | - | - | - | 0.49 | 174 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | typescript | raw | 37,632 | - | - | - | 0.22 | 129 | 0 |

Throughput relative to the direct client (same language, same case):

| case | SDK | SDK msg/s | direct client msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | dotnet | 35,458 | 48,928 | 0.72x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | dotnet | 48,492 | 69,431 | 0.70x |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | dotnet | 22,148 | 23,994 | 0.92x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | dotnet | 12,073 | 12,238 | 0.99x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | dotnet | 35,228 | 39,860 | 0.88x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | python | 5,301 | 12,355 | 0.43x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | python | 5,242 | 12,763 | 0.41x |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | python | 4,750 | 11,206 | 0.42x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | python | 4,980 | 9,001 | 0.55x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | python | 5,129 | 12,429 | 0.41x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=classic | typescript | 33,079 | 57,238 | 0.58x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=classic | typescript | 45,721 | 85,778 | 0.53x |
| payloadBytes=16384, prefetch=16, handlerMs=0, queueType=classic | typescript | 21,820 | 29,557 | 0.74x |
| payloadBytes=256, prefetch=16, handlerMs=0, queueType=quorum | typescript | 12,407 | 12,206 | 1.02x |
| payloadBytes=256, prefetch=64, handlerMs=0, queueType=quorum | typescript | 34,757 | 37,632 | 0.92x |

## concurrency

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | dotnet | sdk | 149 | - | - | - | 4.56 | 97 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | dotnet | raw | 152 | - | - | - | 3.31 | 64 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | python | sdk | 128 | - | - | - | 3.85 | 46 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | python | raw | 141 | - | - | - | 2.47 | 41 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | typescript | sdk | 139 | - | - | - | 3.00 | 103 | 0 |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | typescript | raw | 146 | - | - | - | 2.09 | 82 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | dotnet | sdk | 586 | - | - | - | 1.68 | 104 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | dotnet | raw | 622 | - | - | - | 0.82 | 76 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | python | sdk | 486 | - | - | - | 1.77 | 46 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | python | raw | 493 | - | - | - | 1.14 | 42 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | typescript | sdk | 575 | - | - | - | 1.06 | 120 | 0 |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | typescript | raw | 579 | - | - | - | 0.65 | 82 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | dotnet | sdk | 2,620 | - | - | - | 0.42 | 106 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | dotnet | raw | 2,675 | - | - | - | 0.25 | 76 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | python | sdk | 2,416 | - | - | - | 0.45 | 46 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | python | raw | 2,231 | - | - | - | 0.31 | 42 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | typescript | sdk | 2,527 | - | - | - | 0.24 | 124 | 0 |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | typescript | raw | 2,439 | - | - | - | 0.15 | 82 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | dotnet | sdk | 10,806 | - | - | - | 0.29 | 108 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | dotnet | raw | 11,054 | - | - | - | 0.17 | 77 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | python | sdk | 4,691 | - | - | - | 0.42 | 46 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | python | raw | 9,594 | - | - | - | 0.17 | 42 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | typescript | sdk | 10,592 | - | - | - | 0.09 | 129 | 0 |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | typescript | raw | 11,229 | - | - | - | 0.04 | 82 | 0 |

Throughput relative to the direct client (same language, same case):

| case | SDK | SDK msg/s | direct client msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | dotnet | 149 | 152 | 0.98x |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | dotnet | 586 | 622 | 0.94x |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | dotnet | 2,620 | 2,675 | 0.98x |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | dotnet | 10,806 | 11,054 | 0.98x |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | python | 128 | 141 | 0.91x |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | python | 486 | 493 | 0.99x |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | python | 2,416 | 2,231 | 1.08x |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | python | 4,691 | 9,594 | 0.49x |
| payloadBytes=256, prefetch=1, handlerMs=5, queueType=classic | typescript | 139 | 146 | 0.95x |
| payloadBytes=256, prefetch=4, handlerMs=5, queueType=classic | typescript | 575 | 579 | 0.99x |
| payloadBytes=256, prefetch=16, handlerMs=5, queueType=classic | typescript | 2,527 | 2,439 | 1.04x |
| payloadBytes=256, prefetch=64, handlerMs=5, queueType=classic | typescript | 10,592 | 11,229 | 0.94x |

## validation

| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| payloadBytes=256 | dotnet | validate | 46,980 | 0.022 | 0.028 | 0.041 | 1.30 | 69 | 0 |
| payloadBytes=256 | dotnet | parse | 1,373,246 | 0.001 | 0.001 | 0.002 | 0.04 | 60 | 0 |
| payloadBytes=256 | python | validate | 58,058 | 0.017 | 0.019 | 0.033 | 0.86 | 43 | 0 |
| payloadBytes=256 | python | parse | 687,838 | 0.001 | 0.001 | 0.002 | 0.07 | 43 | 0 |
| payloadBytes=256 | typescript | validate | 1,465,746 | 0.001 | 0.001 | 0.001 | 0.04 | 81 | 0 |
| payloadBytes=256 | typescript | parse | 1,991,654 | 0.000 | 0.001 | 0.001 | 0.03 | 81 | 0 |
| payloadBytes=4096 | dotnet | validate | 134,297 | 0.007 | 0.008 | 0.021 | 0.40 | 76 | 0 |
| payloadBytes=4096 | dotnet | parse | 540,853 | 0.002 | 0.002 | 0.003 | 0.09 | 66 | 0 |
| payloadBytes=4096 | python | validate | 48,408 | 0.018 | 0.030 | 0.038 | 1.03 | 43 | 0 |
| payloadBytes=4096 | python | parse | 262,610 | 0.004 | 0.004 | 0.006 | 0.19 | 43 | 0 |
| payloadBytes=4096 | typescript | validate | 541,152 | 0.002 | 0.002 | 0.002 | 0.10 | 91 | 0 |
| payloadBytes=4096 | typescript | parse | 626,879 | 0.001 | 0.002 | 0.002 | 0.08 | 91 | 0 |
| payloadBytes=65536 | dotnet | validate | 96,924 | 0.009 | 0.012 | 0.033 | 0.60 | 77 | 0 |
| payloadBytes=65536 | dotnet | parse | 181,370 | 0.002 | 0.012 | 0.014 | 0.33 | 71 | 0 |
| payloadBytes=65536 | python | validate | 20,649 | 0.045 | 0.062 | 0.077 | 2.42 | 43 | 0 |
| payloadBytes=65536 | python | parse | 24,114 | 0.042 | 0.048 | 0.062 | 2.07 | 43 | 0 |
| payloadBytes=65536 | typescript | validate | 50,517 | 0.018 | 0.026 | 0.048 | 0.99 | 94 | 0 |
| payloadBytes=65536 | typescript | parse | 53,754 | 0.018 | 0.021 | 0.048 | 0.94 | 96 | 0 |

Throughput relative to the JSON parse only (same language, same case):

| case | SDK | SDK msg/s | JSON parse only msg/s | ratio |
| --- | --- | ---: | ---: | ---: |
| payloadBytes=256 | dotnet | 46,980 | 1,373,246 | 0.03x |
| payloadBytes=4096 | dotnet | 134,297 | 540,853 | 0.25x |
| payloadBytes=65536 | dotnet | 96,924 | 181,370 | 0.53x |
| payloadBytes=256 | python | 58,058 | 687,838 | 0.08x |
| payloadBytes=4096 | python | 48,408 | 262,610 | 0.18x |
| payloadBytes=65536 | python | 20,649 | 24,114 | 0.86x |
| payloadBytes=256 | typescript | 1,465,746 | 1,991,654 | 0.74x |
| payloadBytes=4096 | typescript | 541,152 | 626,879 | 0.86x |
| payloadBytes=65536 | typescript | 50,517 | 53,754 | 0.94x |


# Benchmarks

The harness in [`bench/`](../bench) measures what the SDKs add on top of a plain RabbitMQ client, and what a queue type or a payload size costs, in a way you can
repeat on your own machine. It exists so optimisation and configuration decisions rest on comparable measurements ([PT-402](ROADMAP.md)).

> **These are comparisons, not capacity claims.** Everything runs on one machine, against one broker node, with one tiny contract and handlers that do almost nothing.
> A number from here tells you how two configurations compare *here*. It does not tell you how many messages per second your system will carry: that depends on your
> hardware, network, cluster size, message shapes and handler work. Do not quote a figure from a report without quoting its environment block and profile.

## Running it

```bash
docker compose up -d --build --wait rabbitmq contract-registry        # the broker and the registry; nothing else is needed
dotnet build dotnet/samples/Bench.Cli --configuration Release         # the .NET program (Python: pip install -e "python[test]"; TypeScript: npm ci && npm run build)

python bench/run.py --profile small                                     # CI smoke run: about a minute
python bench/run.py --profile full --repeat 3 --out bench/results/me    # local run: several minutes per repeat; writes me.json and me.md
python bench/run.py --profile full --languages python --scenarios publish-confirm
python bench/run.py --selftest                                          # no broker: checks every language computes percentiles identically
```

`run.py` needs only the Python standard library. It starts one OS process per (language, scenario, variant), so CPU and memory are never shared between measurements,
registers the benchmark contract, and removes every queue it created (all names start with `bench-`, so a stale run's leftovers are deleted at the next start).
Settings come from `POLYTRANSIT_AMQP_URL`, `POLYTRANSIT_REGISTRY_URL` and `POLYTRANSIT_MGMT_URL`, as in the test suites. The management API is used only to describe the broker and to clean up.

Run it on a quiet machine, close other work, and use `--repeat 3` or more: the report shows the **median** of the runs and keeps the individual throughputs in the JSON.

## What is measured

| Scenario | Question | How |
| --- | --- | --- |
| `publish-confirm` | What does a confirmed publish cost, and how does it scale with in-flight publishes, payload size and queue type? | N publishes, each awaited until the broker's confirm; `inFlight` concurrent publishers. Per-publish latency is publish-call to confirm. |
| `consume` | How fast can the consume path drain a backlog (handler does no work)? | The queue is filled first, then consumed; the clock starts at the first handler and stops at the last. |
| `concurrency` | How does throughput scale with prefetch / concurrent handlers when handlers take time? | As `consume`, with a 5 ms asynchronous handler (`handlerMs`), at several prefetch values. |
| `validation` | What does contract validation cost per message, in-process, without a broker? | Parse the message JSON (both variants), and also validate it against the contract's JSON Schema (variant `validate`). Per-call latency. |

Each scenario lists its cases (payload size, in-flight, prefetch, queue type) in [`bench/workloads.json`](../bench/workloads.json), which all three SDK programs read, so the workload is
defined once. Add a case there and every language runs it. `payloadBytes` is the length of the contract's `body` string; the SDK also sends its envelope (about 300 bytes) which the direct client does not (see below).

### SDK versus the direct client

Every broker scenario has two variants, run in the same language with the library the SDK is built on (RabbitMQ.Client, aio-pika, amqplib):

| | `sdk` | `raw` |
| --- | --- | --- |
| Messages | `Messaging.publish` / a consumer registered with `consumes` / `AddConsumer` | the client library directly |
| Body | the protocol envelope plus the payload, validated against the contract | the payload JSON only |
| Properties | persistent, `content-type`, message id, protocol headers | persistent, `content-type`, message id |
| Confirms | the SDK waits for the broker's confirm | a confirm channel awaiting the confirm |
| Connection | the SDK's defaults | the library's defaults, except TCP no-delay is on for amqplib (its default is off; see below) so the baseline is not slowed by Nagle's algorithm |
| Queue | the same queue type, declared before the run, bound to the SDK's exchange | the same queue type, bound to its own fanout exchange |
| Consumer | prefetch = the case's `prefetch`; .NET concurrency = prefetch | the same prefetch (and, in .NET, dispatch concurrency); manual ack after the handler |

The difference is therefore the SDK's own work: serialising the envelope, validating against the contract, headers, tracing hooks and the consumer pipeline (parse, validate, retry/ack handling).
It is **not** an apples-to-apples comparison of two products, and a ratio below 1.0 is the expected price of the guarantees the SDK provides (validation, retry topology, protocol conformance), not a defect.
Tracing is left at each SDK's default (on, with no exporter registered, which is what an application without OpenTelemetry sees).

## Metrics

* **Throughput**: messages divided by the elapsed time of the measured window (for `consume`/`concurrency`, first handler start to last handler end).
* **p50 / p95 / p99 / max**: nearest-rank percentiles (rank = ceil(p/100 · n)) of per-message latency in milliseconds, computed the same way in every language (`bench/percentile-fixture.json`, checked by `run.py --selftest` and the tests).
  Latency is reported where it means something: publish-to-confirm for `publish-confirm`, and one parse/validate call for `validation`. For `consume` and `concurrency` it is **not** reported (`-`): the queue is pre-filled,
  so a message's wait is the size of the backlog, and the handler's own time is just `handlerMs`. End-to-end (publish to handled) latency under a steady offered load is not measured yet.
* **CPU**: processor seconds consumed by the whole process during the measured window (user + system, all threads). It includes the client library and the runtime's own background work (the .NET tiered JIT and GC, V8, the Python interpreter).
* **Peak RSS**: the process's peak resident memory *so far*, taken after each case. It is monotone within a program run, so read it as "needed at least this much", and compare the same case across variants rather than across cases.
* **Failures**: publishes that threw or were not confirmed, and handler runs that failed or never happened. **A case with failures is not a valid measurement**; `run.py` exits non-zero if there are any.

Warm-up messages are sent first and not counted. Payloads are generated before the clock starts.

## Profiles

| | `small` | `full` |
| --- | --- | --- |
| Purpose | Proves the harness works; run by CI on every pull request. | Produces comparable numbers on a quiet local machine. |
| Size | 120 - 2,000 messages per case | 2,000 - 50,000 messages per case; payloads up to 128 KiB |
| Meaning of the numbers | None. Shared CI runners are noisy; use them only to see that nothing broke. | Valid for comparing configurations **on the same machine and broker setup**. |

## Environment metadata

Every report records the date, git commit (`-dirty` if the tree had changes), operating system, CPU count, memory, the broker's version and Erlang/OTP, and each SDK program's runtime and library versions.
Two reports are comparable only if those match. The broker in the Compose file is a single RabbitMQ 4 node in a container with default settings: no replication, so **quorum queues here pay the full cost of
the Raft log without any availability benefit**. Measure on your own topology before choosing a queue type for production ([topology.md](topology.md)).

## Baseline

[`bench/baselines/`](../bench/baselines) holds a committed `full` run (`.json` for tooling, `.md` for people) so a change can be compared with it: run the same profile on the same machine and look at the ratios, not the absolute numbers.
The baseline was produced on the machine named in its environment block and says nothing about yours. Regenerate it when the SDKs, broker version or workloads change in a way that matters, and commit the new files with the change that caused it.

What the committed baseline shows (16 CPUs, RabbitMQ 4.4.1 single node, `full` profile, median of 3 runs; **read as relative, on that machine only**):

* **Queue type.** Against a single node, quorum queues cost a lot of publish throughput: sequential confirmed publishes of 256 bytes ran at about 1,100 msg/s on quorum against 4,300 - 4,800 msg/s on classic (all three SDKs), and 16 concurrent publishers at about 11,000 against 27,000 msg/s in .NET. Consuming a backlog at prefetch 16 was about 3 times slower on quorum; at prefetch 64 the gap shrank to about 1.4 times. A quorum queue buys durability across nodes, which a single-node run cannot show ([topology.md](topology.md)).
* **Validation dominates small messages.** Validating a 256-byte message cost about 21 µs in .NET and 17 µs in Python (47,000 and 58,000 validations per second), against 0.7 µs in TypeScript, whose validator compiles the schema to code. Parsing alone is 10 to 30 times faster in .NET and Python. For 64 KiB payloads parsing itself dominates and validation adds little.
* **SDK against the direct client.** Publishing with confirms, the SDK reached 0.7 - 0.9 of the direct client's throughput in .NET, 0.5 - 0.8 in TypeScript and 0.4 - 0.6 in Python; consuming a backlog 0.7 - 0.9, 0.5 - 0.7 and about 0.4. When handlers do real work (5 ms) the SDK is within a few percent of the direct client at every prefetch tried, except Python at prefetch 64, where its single event loop is the limit.
* **Concurrency.** With 5 ms handlers throughput scales close to linearly with prefetch (about 150 msg/s at prefetch 1, 2,600 at 16, 10,800 at 64 in .NET and TypeScript).
* **Payload size.** Confirmed publishing is flat up to a few KB and then limited by bytes: at 128 KiB the SDKs run at 1,000 - 5,000 msg/s.


## Adding to the harness

* **A case**: add an object to a scenario's `cases` in `workloads.json` (keep both profiles meaningful). Nothing else changes.
* **A scenario**: add it to `workloads.json`, implement it in each of the three programs (`dotnet/samples/Bench.Cli`, `python/bench/bench.py`, `typescript/bench/bench.mjs`), extend the result schema's `scenario` enum, and the tests' expectations.
* **A language** (the fourth-language SDK, PT-405): implement the same command line (`--scenario --variant --profile --run-id --workloads`, plus `--selftest <fixture>`), print one JSON object as the last line of stdout in the shape of [`bench/result.schema.json`](../bench/result.schema.json),
  and add it to `LANGUAGES` / `program_for` in `run.py`. `--selftest` proves your percentile maths agrees with the others.

## What it has found

* **TypeScript SDK and Nagle's algorithm.** The first full run took far too long: sequential confirmed publishes of 4 KB or more cost 43 ms each against 0.2 ms for 256 bytes, in the SDK and in plain amqplib alike. amqplib leaves `TCP_NODELAY` off, so Nagle's algorithm and the broker's delayed ACK stall each larger publish for about 40 ms. The SDK now sets `noDelay`, and `typescript/test/publish-latency.test.ts` guards it. (.NET and Python already send without delay.)

## Known limits

* Linux only: the programs read `/proc`, `ru_maxrss` in kilobytes and process groups. Plain `amqp://` URLs only (no TLS); the virtual host in the URL is honoured by every program.
* One broker node, one machine: no network latency, no replication, and the load generator shares CPUs with the broker.
* A single tiny contract. Validation cost grows with schema complexity; this harness shows the shape of the cost, not your schemas' cost (put a contract of your own into `workloads.json` to measure it).
* No end-to-end latency under a steady offered load, no long soak, no failure injection (broker restarts, slow consumers). Those are follow-ups.
* Peak RSS is process-wide and monotone; CPU includes runtime background work.
* Python and Node run one event loop, so their `inFlight` and `prefetch` scaling is concurrency, not parallelism.

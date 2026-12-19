# Request/response on Azure Service Bus and AWS SNS/SQS: wire mapping

**Status: approved by the maintainer (2026-12-18), with the recommendations below as the answers to the open questions.** Implementation follows in #297 to #301. It builds on [request-response.md](request-response.md) and ADR 003 (the RabbitMQ behaviour, the reference), [azure-service-bus.md](azure-service-bus.md) and [aws-sns-sqs.md](aws-sns-sqs.md). It changes no canonical envelope header, and no RabbitMQ behaviour.

## What stays the same (the protocol, not the broker)

A request is a command (`x-message-kind: request`, destination `x-endpoint`) with `x-reply-to`, `x-expires-at` and the request's `messageId`. A response carries `x-message-kind: response`, `x-in-reply-to` (the request's `messageId`), `x-reply-status: ok|error` and `causationId` = the request id. The reply **address** stays the protocol string `<application>._reply.<32 lower-case hex>` and a responder replies only to an address matching `^<endpoint>\._reply\.[0-9a-f]{32}\z` (`conformance/requests/reply-address.json`). That regex is the security rule that keeps a request from steering a responder into another queue; both clouds keep it and **derive the broker entity from the validated address**, so a hostile `x-reply-to` can address nothing but a reply entity of the named application.

The caller registers its pending entry before sending and removes it on every exit; the response contract is validated on both sides; the failure `code` and `message` rules are unchanged. This is `Messaging`'s job, not the adapter's. What an adapter owns is the interface the cores already define (`IRequestTransport.StartReplyConsumerAsync` / `PublishReplyAsync`, Go `RequestTransport`, the Python and TypeScript equivalents):

1. a **reply address and a way to receive replies** for this process, and
2. a way to **publish a reply** to a reply address.

## Azure Service Bus

**One session-enabled queue per application, one session per process.**

| | Mapping |
| --- | --- |
| Reply entity | the queue `<application>._reply` (new name, next to the `<endpoint>/<contract>._command` command queues), created with `RequiresSession = true`, a default message TTL of 1 hour (the longest request) and `MaxDeliveryCount` 1 |
| Reply address (protocol) | `<application>._reply.<32 hex>`, the hex part is this process's id, new at every start |
| Receiving | the process accepts the **session whose id is its hex** (`AcceptSessionAsync` / the SDK's equivalent); only this process receives it, other instances of the same application never see these replies |
| Publishing a reply | send to the queue `<application>._reply` with `SessionId = <hex>`, `TimeToLive` = one minute by default (a response carries no `x-expires-at` yet), or the time left until `x-expires-at` when the header is present (at least 1 s, at most 1 hour), `CorrelationId` and `x-*` properties as for every message, `MessageId` = a fresh id |
| Request | a command to `<endpoint>/<contract>._command` as today, plus `TimeToLive` = the request timeout (the per-message TTL the .NET `Expiration` field already maps to) |

Why sessions: Service Bus has no private temporary queue without Manage rights, and a plain shared reply queue would hand a reply to the wrong instance. A session is the broker's own "this consumer, these messages" tool, it needs no per-process entity, so `VerifyExisting` (Listen/Send only, entities from infrastructure code) keeps working.

Provisioning, like command queues: the **requesting** application creates or verifies `<application>._reply` when it declares a request sender (`CreateIfMissing` creates it, with Manage; `VerifyExisting` fails startup naming the queue and the missing `RequiresSession`, with Listen). A **responder** needs only **Send** on that queue and never creates it; a reply to a queue that does not exist is a failed reply, logged, never a created queue.

Behaviour against RabbitMQ:

| Case | RabbitMQ | Azure Service Bus |
| --- | --- | --- |
| Timeout | caller times out, pending removed | same |
| Late reply (after the timeout) | no pending entry: dropped, debug log | the session may still be open: dropped the same way; if the process is gone it expires by TTL unseen |
| Reply to a caller that is gone | mandatory publish is returned and dropped | **cannot be known at send time**: the message waits in the queue until its TTL ends (at most the request's remaining time) and expires unread, never dead-lettered noisily (dead-lettering on expiry is off on this queue) |
| Reply persistence | non-persistent | **durable** (Service Bus has no transient messages); bounded by the TTL above |
| Request not processed after the caller gave up | AMQP `expiration` plus `x-expires-at` | per-message TTL plus `x-expires-at`; the responder skips what looks expired |
| Caller's connection lost | pending fail at once or time out | the session link closes: pending requests fail with *transport unavailable* (the same callback as RabbitMQ), the receiver re-opens the session with the same id |
| Missing endpoint | mandatory return, *endpoint not found* | send to a missing command queue: *endpoint not found* (as for commands) |
| Wrong responder, duplicate reply | the first matching `x-in-reply-to` wins, others dropped | the same (it is `Messaging` logic) |

## AWS SNS/SQS

**One short-lived queue per process, no session equivalent, and no idle polling.**

| | Mapping |
| --- | --- |
| Reply entity | the queue `<prefix><escaped application>__reply__<32 hex>`, created by the requesting process **when it starts its first request** (lazily), not by infrastructure code |
| Reply address (protocol) | `<application>._reply.<32 hex>`, mapped to the queue name above |
| Queue settings | `MessageRetentionPeriod` 60 s (the SQS minimum; requests live up to an hour, but a reply is useless after the caller's wait) (open question 2); `VisibilityTimeout` 30 s; no DLQ; tag `polytransit:owner = <application>` |
| Receiving | long polling (20 s) **only while at least one request is pending**; the loop stops when none is, so an idle process makes no receive calls |
| Publishing a reply | `SendMessage` to that queue with the one `polytransit-headers` attribute (the headers of a response, including `x-in-reply-to`); a queue that no longer exists is *caller gone*: dropped, debug log, never an error |
| Cleanup | the process deletes its queue at a graceful stop. Queues of crashed processes are removed by a **janitor** at the next start of the same application: it lists `<prefix><application>__reply__` queues, and deletes those whose `LastModifiedTimestamp` is older than 15 minutes; a live process touches its queue every 5 minutes while it has pending requests, and a queue with no pending requests may be deleted and is re-created on demand |

Why a queue per process: SQS cannot receive "only my messages" from a shared queue (no sessions; FIFO message groups are not a selective receive), and a shared queue would hand a reply to a random instance, which would drop it. A per-process queue is the only mapping that never loses a reply to the wrong instance.

Rights: the requesting application needs `sqs:CreateQueue`, `TagQueue`, `DeleteQueue`, `ListQueues`, `GetQueueAttributes`, `ReceiveMessage`, `DeleteMessage` on `<prefix><application>__reply__*`. A responder needs `sqs:GetQueueUrl` and `sqs:SendMessage` on the **requesting application's** reply queues (`<prefix>*__reply__*`, or the named ones), a new cross-application grant that command queues already require in the other direction. The reply-address regex keeps a responder from writing anywhere else. `VerifyExisting` cannot create a reply queue: a requester under it needs `CreateQueue` on that one prefix only, documented as the single exception, or it fails at the first request with the missing action named.

Behaviour against RabbitMQ:

| Case | RabbitMQ | AWS SNS/SQS |
| --- | --- | --- |
| Timeout, late reply, wrong responder, duplicate reply | as above | the same; a late reply is dropped (no pending) or never read (queue deleted) |
| Reply to a caller that is gone | returned and dropped | `QueueDoesNotExist` on send: dropped, debug log; if the queue still exists but nobody reads, the 60 s retention ends it |
| Reply persistence | non-persistent | durable for at most 60 s |
| Request not processed after the caller gave up | AMQP `expiration` | **SQS has no per-message TTL**: the request waits in the command queue (up to its retention) and the responder skips it by `x-expires-at` (5 s skew tolerance) and deletes it, unprocessed. The handler never runs on an expired request, but it occupies the queue until a worker reads it |
| Caller's connection lost | pending fail or time out | a failed receive (network, credentials) fails the pending requests with *transport unavailable*, the loop retries |
| Cost of idle polling | none | none (no polling without pending requests); at most one long-poll receive per 20 s per process while requests are in flight |

## Things that cannot match RabbitMQ, and how they are refused

- **FIFO queues and topics** stay unsupported (they already are); a request to a FIFO endpoint is refused at declaration.
- **Immediate "caller gone" feedback** does not exist on either cloud. A responder never learns that its reply was undeliverable; the reply expires. This is documented, not hidden, and the caller still gets a timeout.
- **Non-persistent replies** do not exist; replies are short-lived instead.
- **A request without a reply address** (sent with `send`) keeps going to the invalid queue/dead-letter, as for RabbitMQ.
- **Anything the configured credentials cannot do** (no `CreateQueue`, a command queue that is not session-enabled, a reply queue name over the limit) refuses with `UnsupportedTransportCapabilityError` (or the SDK's equivalent) naming the missing right or setting, at startup where possible and otherwise at the first request, before any message is sent. Nothing degrades to events or to a shared queue.
- **Name limits.** The AWS reply queue name adds `__reply__` and 32 hex digits (41 characters) to the application name and prefix; at SQS's 80 characters the application name plus prefix may be at most 39 characters, validated when the request sender is declared (a clear error, no truncation).

## Conformance cases (written before the implementation, run on RabbitMQ and both clouds)

Shared fixtures (the portable behaviour; `conformance/requests` gains `lifecycle.json`):

1. **Round trip**: request, `ok` response, the response contract validated.
2. **Rejection on purpose**: `RequestFailure(code, message)` reaches the caller, not retried.
3. **Handler failure**: `handler-failed`, fixed text, no exception detail.
4. **Invalid request**: `invalid-request`, fixed text.
5. **Invalid response**: a response breaking its contract is *invalid response*, pending removed.
6. **Timeout**: no responder, the caller times out in the configured time, pending removed, and the late reply that arrives afterwards is dropped without error.
7. **Wrong responder / unknown reply**: a response whose `x-in-reply-to` matches no pending entry is dropped; a response to another process's reply address is never delivered to this one.
8. **Duplicate reply**: the first wins, the second is dropped.
9. **Reply address safety**: a request naming a reply address outside `<endpoint>._reply.<32 hex>` is refused by the responder (`reply-address.json`), and no entity of that name is created or written.
10. **Expired request**: a request past `x-expires-at` is skipped, the handler does not run.
11. **Endpoint not found**: as for commands.
12. **Unavailable broker**: with the broker paused, a request fails with *transport unavailable* or times out, never hangs; after it returns the next request works.
13. **Two instances of one application**: each gets only its own replies.
14. **Cross-SDK**: a .NET requester with a Python, TypeScript and Go responder and the reverse, on each emulator.

Provider-specific: Azure: the reply queue is not session-enabled (startup error naming it); a reply TTL shorter than the remaining time never extends a request; AWS: the janitor removes only stale queues of the same application and never a live one; the lazily created queue is deleted at stop; no receive calls while idle; a requester without `CreateQueue` fails with the action named.

## Open questions (resolved at approval: the proposals below stand)

1. **Sessions on the Service Bus emulator.** The design needs a session-enabled queue in `conformance/servicebus/emulator-config.json`. The first step of #297 is a spike proving the emulator supports it; if it does not, the Azure conformance runs against a real namespace only and the matrix cell stays at the evidence it can have.
2. **AWS reply retention and janitor.** 60 s retention and a 15-minute janitor are proposals; the alternative is a fixed per-application queue with a correlation filter in the receiver, which loses replies when several instances run and is **not recommended**.
3. **VerifyExisting on AWS.** The design allows one narrow exception (`CreateQueue` on the reply prefix). Say if a requester under `VerifyExisting` should instead be refused outright.

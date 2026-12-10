# ADR 003 / RFC: Request/response with correlation and timeout

Status: accepted (PT-302). Protocol impact: additive (new headers, one reserved message type); protocol version stays `1`.

## Context

A caller sometimes needs an answer: "what is the status of order 42?" The framework already has everything to ask
(PT-301: a command to one logical endpoint) and to correlate (PT-304: `correlationId` / `causationId`). What is missing is a
way for the answer to come back to the *caller* (one process, not "some worker of the caller's application"), a bound on how
long the caller waits, and a clear difference between "the handler said no", "the handler crashed" and "nobody answered".
The design must be defined on the wire (not in .NET or RabbitMQ terms), keep the request and the response as ordinary
registry contracts, and not leak any broker type through an SDK's public API.

## Options for the reply address

1. **One shared reply queue per application.** Replies would be consumed by whichever worker gets them, not the one waiting.
   Needs a second hop. Rejected.
2. **A durable per-caller queue.** Survives restarts nobody wants to survive: a restarted caller has no pending requests.
   Leaks queues. Rejected.
3. **A private, exclusive, auto-delete queue per caller process (chosen).** The queue is the address; it disappears with the
   process; replies to a dead caller are *returned* by the broker (mandatory) and dropped by the responder. RabbitMQ's
   "direct reply-to" pseudo-queue was not chosen because it ties the reply to the publishing channel and does not survive the
   channel recovery the SDKs already do.

## Decision

### Shape

A request is a **command** ([ADR 002](002-command-routing.md)): same endpoint addressing, same queue
`<endpoint>.<request-contract>._command`, same retry / invalid / error behaviour. Its handler returns a value that is sent back
as a **response**, a message of a second, separately registered contract. Request and response contracts are validated
independently, on both sides, against the registry. A contract is a request, a command or an event *per application*, never
more than one.

### Request headers (added to the command headers)

| Header | Value |
| --- | --- |
| `x-message-kind` | `request` (instead of `command`) |
| `x-reply-to` | The caller's reply queue (below) |
| `x-expires-at` | UTC instant after which nobody is waiting, `yyyy-MM-ddTHH:mm:ss.fffZ` |

The **request id is the envelope `messageId`**. The correlation id follows PT-304 (explicit, else inherited from the handler the
request is sent from, else absent). The AMQP per-message `expiration` is set to the
timeout in milliseconds so the broker drops a request that nobody is waiting for any more; a responder additionally skips
(acks, no reply) a request whose `x-expires-at` passed more than **5 seconds** ago, because expiry is only enforced at the head of a queue. `x-expires-at` is on the caller's clock, so the tolerance absorbs small skew; clocks that differ by more than that make a responder skip live requests (logged as a warning) and callers see timeouts, so keep hosts time-synchronised.

### Reply address

Each process that declares a request sender declares **one** queue `<application>._reply.<id>` where `<id>` is 32 lower-case hex
characters (a fresh UUID without hyphens): non-durable, exclusive, auto-delete, consumed without acknowledgement. Replies
are not retried; a lost reply is a timeout.

A responder **replies only to an address that matches** `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\._reply\.[0-9a-f]{32}\z`
(`conformance/requests/reply-address.json`). Anything else is an invalid request: without this rule a request could make the
responder publish into any queue, for example another contract's command queue.

### Response

The responder publishes to the default exchange, routing key = `x-reply-to`, persistent=false, **mandatory** (a returned reply
means the caller is gone: logged, not an error, the request is still acknowledged). The message is an ordinary envelope of the
response contract, validated before it is sent (a handler that returns an invalid response has failed: see errors), with
`causationId` = request `messageId`, the request's correlation id (its `messageId` when it had none, as for any message sent from a handler), and headers:

| Header | Value |
| --- | --- |
| `x-message-kind` | `response` |
| `x-in-reply-to` | The request's `messageId` |
| `x-reply-status` | `ok` or `error` |

### Error response

`x-reply-status: error` carries an envelope with reserved `messageType` **`polytransit.error-response`**, `contractVersion` `1.0`,
payload `{ "code": <string>, "message": <string> }`. It is defined by the protocol, not the registry. Codes match
`^[a-z][a-z0-9-]{0,63}$`; `message` is at most **1024 Unicode code points** (not UTF-16 units or bytes; `conformance/requests/failure-message.json`).

| Code | Sent when | `message` |
| --- | --- | --- |
| `handler-failed` | The request reached the error queue (the handler failed on every attempt) | Fixed text; **never** the exception's |
| `invalid-request` | The request reached the invalid queue (envelope or payload failed its contract) | Fixed text; no validation detail |
| *application code* | The handler deliberately rejects: throws / raises `RequestFailure(code, message)` | The handler's text |

A deliberate rejection is a *result*, not a failure: it is replied to at once, the request is acknowledged and nothing is
retried. Any other exception follows the normal retry schedule and the caller hears nothing until the final failure.
`handler-failed` and `invalid-request` are reserved; an application cannot raise them.

### Caller side

`request(endpoint, payload, timeout, cancellation)`:

1. Validates the endpoint, the payload (request contract) and the timeout (`0 < t <= 3600 s`, default 30 s) before anything is sent.
2. Registers a pending entry keyed by `messageId`, **then** sends (so a fast reply cannot beat the registration).
3. Waits for the entry to complete, the timeout or cancellation. **Every exit removes the entry.**

Outcomes, one distinct error each: the send's own errors (including *endpoint not found*); **timeout** (nothing arrived in time);
**cancelled** (the caller's cancellation; the request may still be processed, there is no recall); **request failed**
(`x-reply-status: error`, exposes `code` and `message`); **invalid response** (the response did not validate against the response
contract, or was not a well-formed envelope for this request).

Replies that match no pending entry (late, duplicate, from a request already cancelled or timed out, or for another process) are
**dropped** and counted at debug level; they never grow state and never fail anything. A duplicate of a reply already
delivered is dropped the same way. The first reply wins.

### Unusable requests and a lost connection

A message on a request queue without `x-message-kind: request` and a valid `x-reply-to` (for example a plain `send`) can never be answered: it goes
**straight to the invalid queue**, without retries, and no reply is attempted.

When the caller's broker connection drops, its exclusive reply queue is deleted by the broker. SDKs may fail the pending requests at once with
*transport unavailable* (TypeScript does) or let them run into their timeout (.NET, Python's automatic recovery); a caller must handle both, and
requests sent while the connection is recovering may time out. Nothing is retried on the caller's behalf.

### Delivery semantics

The request is at-least-once like every command (retries and redelivery can run the handler twice; use the idempotency inbox for
exactly-once effects). The response is at-most-once. A timeout therefore says nothing about whether the handler ran.

### Tracing

The request is sent with the `<contract> send` span; the handler's `<contract> handle` span is the parent of the reply publish;
trace context travels in `traceparent` on both messages as for any message. No new span kinds.

## Threat notes

Anyone who can publish a request can name another process's reply queue in `x-reply-to`, which lets a responder drop a message into it. A caller
accepts only a reply whose `x-in-reply-to` matches a pending request id (a random v4 UUID it never published elsewhere), so such a message is
dropped, but it is noise. Use broker permissions (who may publish to which queues) where that matters.

## Consequences

* Responder workers need no knowledge of callers beyond `x-reply-to`. Callers need an exclusive queue per process, so a
  process that only sends commands or publishes events declares none.
* A reply to a crashed caller costs one returned message. Replies sent while the caller's connection is down are lost.
* The reply queue is non-durable on purpose: a request does not outlive its caller's interest.

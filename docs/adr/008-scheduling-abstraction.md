# ADR 008: Scheduling abstraction

Status: accepted (PT-610, part of epic #65)

## Context

Applications need to deliver an event or command **later**, at a UTC instant, durably. Several engines can do the timing (a first-party
PostgreSQL scheduler, Hangfire, Quartz). Application code must not change when the engine does, and no engine may change what is
published. This ADR fixes the API, the state machine and the handoff. It adds no production engine.

Scheduling is unrelated to consumer retry queues (`<queue>._retry.<ms>`, [ADR 001](001-delayed-retry-topology.md)): retries re-deliver a
message that failed; scheduling controls the **first** delivery. Ordinary publish/consume applications do not deploy a scheduler.

## Decision

1. **One API, `IMessageScheduler`** (`PolyTransit.Abstractions`, namespace `PolyTransit.Scheduling`): `ScheduleEventAsync`,
   `ScheduleCommandAsync`, `GetStatusAsync`, `CancelAsync`, `RescheduleAsync`, `Capabilities`. It is separate from `IMessageTransport`.
2. **Providers implement `IScheduleProvider`** (create, get, cancel, reschedule, capabilities). `MessageScheduler` (in `PolyTransit.Client`)
   adapts the API to a provider, selected by dependency injection (`AddMessageScheduling<TProvider>()`). With no provider registered,
   nothing resolves: there is no default and **no fallback** to an immediate publish or to another scheduler.
3. **The message is validated and frozen at submission.** `MessageScheduler` runs the ordinary publish pipeline up to the transport
   (`MessagePublisher.Prepare`: type declared, serialized, validated against the cached contract, envelope, correlation, trace headers).
   The provider stores a `ScheduleSubmission`: the exact envelope bytes, the headers, contract name and version, message id and due time.
   Providers never rebuild or re-validate a message, so a later contract change cannot alter a stored one. The envelope `timestamp` is the
   submission time. Invalid payloads fail at schedule time, never at dispatch.
4. **One dispatch handoff.** When a schedule is due the provider calls `IScheduledMessageDispatcher.DispatchAsync(submission)`, which
   publishes the frozen bytes through the transport and returns after the broker's publisher confirm. Providers never touch the transport,
   so every engine publishes identically. The message id is stable across redeliveries.
5. **State machine.**

   ```
   Scheduled --(due, claimed)--> Dispatching --(broker confirm)--> Dispatched
        |  ^                          |
        |  +------(transient failure, retry)
        |                             +--(attempts exhausted)--> Failed
        +--(cancel)--> Cancelled
   ```

   `Scheduled -> Scheduled` is a reschedule. `Dispatched` means the broker confirmed the publish, not that anyone consumed it.
6. **Races are explicit outcomes, not exceptions.** Cancel or reschedule of a schedule that is `Dispatching` or `Dispatched` returns
   `TooLate` and changes nothing; the message may be (or has been) delivered. Cancel is idempotent (`AlreadyCancelled`). A cancelled
   schedule is never revived (`Reschedule` returns `Cancelled`). An unknown id, or one owned by someone else, is `NotFound`.
7. **Delivery is at-least-once.** A crash after the broker confirms and before the provider records `Dispatched` redelivers the same
   message id. Consumers use the inbox for duplicate suppression ([idempotency](https://github.com/tomlazelle/PolyTransitProject/wiki)).
   Exactly-once delivery and millisecond-accurate dispatch are not claimed. A message is never dispatched before its due time; a past due
   time is accepted and dispatched as soon as possible.
8. **Idempotent creation** by `ScheduleOptions.IdempotencyKey`, scoped per owner. The same key with the same content (kind, contract,
   version, endpoint, due time, payload) returns the existing schedule with `AlreadyExists`; different content throws
   `ScheduleConflictException`. The message id and timestamp are not part of the comparison.
9. **Portable `ScheduleId`**: 1 to 128 characters of `[A-Za-z0-9._:-]`, opaque, generated as `sch_` plus 32 hex digits. Safe in URLs and
   logs, identical meaning in every language.
10. **Capabilities, never approximation.** `SchedulerCapabilities` reports events, commands, cancel, reschedule, idempotent create,
    durability and owner checks. An unsupported operation throws `SchedulerCapabilityException` before anything is stored.
11. **UTC only.** Due times must have offset zero; anything else is an `ArgumentException`.
12. **Owner.** `SchedulingOptions.Owner` is the identity a service schedules as. It is stored with each schedule and sent on every read,
    cancel and reschedule; providers that report `OwnerChecks` hide other owners' schedules (`NotFound`). Status never contains the payload.
13. **A fake provider** (`FakeScheduleProvider`) implements the full state machine in memory with a controllable clock for unit tests. It
    is not durable and has no timer.

## Non-.NET adapters

Hangfire and Quartz are .NET engines. Python, TypeScript and Go reach them through a versioned HTTP/JSON gateway (PT-614) that hosts one
`IScheduleProvider` selected by configuration and exposes the same five operations plus capability discovery. The gateway validates and
freezes the message using the same rules (3). Until it exists, only the .NET SDK can schedule. Provider-specific storage, authentication
and the wire protocol of the gateway are decided in their own stories.

## Consequences

* New public API in `PolyTransit.Abstractions` and `PolyTransit.Client`; nothing existing changed and RabbitMQ protocol v1 is untouched.
* Providers (PT-611 to PT-613) implement one small interface and receive validated, frozen messages.
* A provider that cannot meet the state machine must report the gap in its capabilities rather than approximate it.

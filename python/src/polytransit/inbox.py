"""Opt-in consumer idempotency (docs/idempotency.md): remember processed message ids per consumer."""
from __future__ import annotations

import asyncio
import enum
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Callable, Collection, Protocol
import uuid


class BeginResult(enum.Enum):
    STARTED = "started"          # you own the message: run the handler, then complete() or abandon()
    DUPLICATE = "duplicate"      # already processed: acknowledge without running the handler
    IN_PROGRESS = "in_progress"  # another worker holds an unexpired lease: do not run the handler


@dataclass(frozen=True)
class Claim:
    """Outcome of ``try_begin``. ``token`` identifies the claim when ``result`` is STARTED."""

    result: BeginResult
    token: str | None = None


class InboxStore(Protocol):
    """Keyed by ``(consumer, message_id)``. ``try_begin`` must be atomic: of many concurrent callers exactly one gets STARTED."""

    async def try_begin(self, consumer: str, message_id: str, lease: timedelta) -> Claim: ...
    async def complete(self, consumer: str, message_id: str) -> None: ...
    async def abandon(self, consumer: str, message_id: str, token: str) -> None:
        """Release this claim only: if the lease expired and another worker took over, that worker's claim is left alone."""
        ...
    async def purge(self, retention: timedelta, consumers: Collection[str]) -> int:
        """Delete processed records older than ``retention`` for these consumers only (a store may be shared across applications)."""
        ...


@dataclass
class InboxOptions:
    lease: timedelta = timedelta(minutes=5)           # longer than your slowest handler
    retention: timedelta = timedelta(days=7)          # a duplicate arriving later runs the handler again
    purge_interval: timedelta = timedelta(hours=1)


class InMemoryInboxStore:
    """Development and test store: lives in this process only."""

    def __init__(self, clock: Callable[[], float] = time.time):
        self._clock = clock
        self._entries: dict[tuple[str, str], tuple[bool, float, str | None]] = {}   # (done, lease_until | completed_at, token)

    async def try_begin(self, consumer: str, message_id: str, lease: timedelta) -> Claim:
        now, key = self._clock(), (consumer, message_id)
        existing = self._entries.get(key)
        if existing is not None:
            done, until, _ = existing
            if done:
                return Claim(BeginResult.DUPLICATE)
            if until > now:
                return Claim(BeginResult.IN_PROGRESS)
        token = uuid.uuid4().hex
        self._entries[key] = (False, now + lease.total_seconds(), token)   # no await between check and set: atomic on one event loop
        return Claim(BeginResult.STARTED, token)

    async def complete(self, consumer: str, message_id: str) -> None:
        self._entries[(consumer, message_id)] = (True, self._clock(), None)

    async def abandon(self, consumer: str, message_id: str, token: str) -> None:
        e = self._entries.get((consumer, message_id))
        if e is not None and not e[0] and e[2] == token:
            del self._entries[(consumer, message_id)]

    async def purge(self, retention: timedelta, consumers: Collection[str]) -> int:
        cutoff = self._clock() - retention.total_seconds()
        old = [k for k, (done, at, _) in self._entries.items() if done and at < cutoff and k[0] in consumers]
        for k in old:
            del self._entries[k]
        return len(old)


SCHEMA = """
CREATE TABLE IF NOT EXISTS polytransit_inbox (
    consumer     text        NOT NULL,
    message_id   text        NOT NULL,
    state        text        NOT NULL CHECK (state IN ('processing', 'done')),
    lease_until  timestamptz NOT NULL,
    completed_at timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    claim_token  text,
    PRIMARY KEY (consumer, message_id)
);
ALTER TABLE polytransit_inbox ADD COLUMN IF NOT EXISTS claim_token text;
CREATE INDEX IF NOT EXISTS polytransit_inbox_done_idx ON polytransit_inbox (completed_at) WHERE state = 'done';
"""

_COMPLETE = """
INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, completed_at)
VALUES ($1, $2, 'done', now(), now())
ON CONFLICT (consumer, message_id) DO UPDATE SET state = 'done', completed_at = now()
"""


class PostgresInboxStore:
    """Durable inbox in PostgreSQL (schema: docs/inbox-postgres.sql, shared with the .NET and TypeScript SDKs).

    Needs ``pip install polytransit[postgres]``. The database clock decides lease expiry. To make your business write and the
    "processed" mark atomic, pass your own ``connection`` (inside your transaction) to :meth:`complete`.
    """

    def __init__(self, dsn: str | None = None, *, pool: Any = None, create_schema: bool = True):
        if dsn is None and pool is None:
            raise ValueError("dsn or pool is required")
        self._dsn, self._pool, self._create_schema = dsn, pool, create_schema
        self._ready = asyncio.Lock()
        self._initialised = False

    async def _get_pool(self) -> Any:
        if not self._initialised:
            async with self._ready:
                if not self._initialised:
                    if self._pool is None:
                        try:
                            import asyncpg
                        except ImportError as ex:  # pragma: no cover
                            raise RuntimeError("PostgresInboxStore needs asyncpg: pip install polytransit[postgres]") from ex
                        self._pool = await asyncpg.create_pool(self._dsn, min_size=1, max_size=10)
                    if self._create_schema:
                        await self._pool.execute(SCHEMA)
                    self._initialised = True
        return self._pool

    async def try_begin(self, consumer: str, message_id: str, lease: timedelta) -> Claim:
        pool = await self._get_pool()
        token = uuid.uuid4().hex
        row = await pool.fetchrow(
            """
            INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, claim_token)
            VALUES ($1, $2, 'processing', now() + $3::interval, $4)
            ON CONFLICT (consumer, message_id) DO UPDATE
               SET state = 'processing', lease_until = EXCLUDED.lease_until, claim_token = EXCLUDED.claim_token
             WHERE polytransit_inbox.state = 'processing' AND polytransit_inbox.lease_until < now()
            RETURNING 1
            """, consumer, message_id, lease, token)
        if row is not None:
            return Claim(BeginResult.STARTED, token)
        state = await pool.fetchval("SELECT state FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2", consumer, message_id)
        return Claim(BeginResult.DUPLICATE if state == "done" else BeginResult.IN_PROGRESS)

    async def complete(self, consumer: str, message_id: str, connection: Any = None) -> None:
        await (connection or await self._get_pool()).execute(_COMPLETE, consumer, message_id)

    async def abandon(self, consumer: str, message_id: str, token: str) -> None:
        pool = await self._get_pool()
        await pool.execute(
            "DELETE FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2 AND state = 'processing' AND claim_token = $3",
            consumer, message_id, token)

    async def purge(self, retention: timedelta, consumers: Collection[str]) -> int:
        pool = await self._get_pool()
        status = await pool.execute(
            "DELETE FROM polytransit_inbox WHERE state = 'done' AND completed_at < now() - $1::interval AND consumer = ANY($2::text[])",
            retention, list(consumers))
        return int(status.split()[-1])

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()


class InboxGuard:
    """Shared by the consumers of one application: owns the store, the settings and the purge schedule."""

    def __init__(self, store: InboxStore, options: InboxOptions | None = None, clock: Callable[[], float] = time.monotonic):
        self.store, self.options, self._clock = store, options or InboxOptions(), clock
        self._next_purge = 0.0
        self._consumers: set[str] = set()

    def register(self, consumer: str) -> None:
        """Registers a consumer whose records this application is responsible for purging."""
        self._consumers.add(consumer)

    async def purge_if_due(self) -> None:
        now = self._clock()
        if now < self._next_purge:
            return
        self._next_purge = now + self.options.purge_interval.total_seconds()
        try:
            await self.store.purge(self.options.retention, set(self._consumers))
        except Exception:  # noqa: BLE001 - housekeeping must never fail a message
            pass

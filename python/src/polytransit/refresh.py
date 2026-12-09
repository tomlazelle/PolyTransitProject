"""Runtime contract refresh (docs/contract-refresh.md).

A refresh fetches one contract from the registry, checks it, compiles a replacement validator and only then adds it to the
loaded set. Anything that goes wrong leaves the loaded set exactly as it was, and a loaded version is never modified: a
registry that answers with different content for it is reported as a conflict.
"""
from __future__ import annotations

import asyncio
import enum
import logging
import re
from collections import Counter
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Awaitable, Callable, Mapping

from .contracts import Contract, ContractIdentity, SchemaValidator

log = logging.getLogger("polytransit.refresh")

_HASH = re.compile(r"^sha256:[0-9a-f]{64}$")


class RefreshOutcome(str, enum.Enum):
    LOADED = "loaded"                  # a new entry was added
    UNCHANGED = "unchanged"            # the registry agrees with what is loaded
    CONFLICT = "conflict"              # a loaded (immutable) version has different content in the registry: kept as it was
    REJECTED = "rejected"              # wrong identity, schema type or hash
    INVALID_SCHEMA = "invalidSchema"   # the schema does not compile
    NOT_FOUND = "notFound"             # the registry has no such contract (yet)
    UNAVAILABLE = "unavailable"        # the registry could not be asked, or refused to answer


@dataclass(frozen=True)
class RefreshResult:
    identity: ContractIdentity
    outcome: RefreshOutcome
    reason: str | None = None
    hash: str | None = None

    @property
    def ok(self) -> bool:
        return self.outcome in (RefreshOutcome.LOADED, RefreshOutcome.UNCHANGED)


class ContractNotFound(Exception):
    """Raised by a fetch function when the registry has no such contract."""


class ContractRejected(Exception):
    """Raised by a fetch function when the registry answered with something unusable (unsupported schema, malformed body)."""


Fetch = Callable[[ContractIdentity], Awaitable[dict[str, Any]]]


def decide(identity: ContractIdentity, loaded_hash: str | None, body: dict[str, Any],
           expected_hash: str | None = None) -> tuple[RefreshOutcome, str | None, SchemaValidator | None]:
    """Pure decision for one fetched contract (conformance/refresh). Returns the outcome, a reason, and the compiled validator when loaded."""
    if body.get("name") != identity.name:
        return RefreshOutcome.REJECTED, f"The registry answered with name '{body.get('name')}' for {identity}.", None
    if body.get("version") != identity.version:
        return RefreshOutcome.REJECTED, f"The registry answered with version '{body.get('version')}' for {identity}.", None
    if body.get("schemaType") != "json-schema" or body.get("schemaVersion") != "2020-12":
        return RefreshOutcome.REJECTED, (
            f"{identity} uses an unsupported schema {body.get('schemaType')}/{body.get('schemaVersion')}."), None
    got = body.get("hash")
    if not isinstance(got, str) or not _HASH.match(got):
        return RefreshOutcome.REJECTED, f"The registry returned no valid hash for {identity}.", None
    if expected_hash is not None and got != expected_hash:
        return RefreshOutcome.REJECTED, (
            f"The hash for {identity} differs from the one in the notification (notification {expected_hash}, registry {got})."), None
    if loaded_hash is not None:
        if got == loaded_hash:
            return RefreshOutcome.UNCHANGED, None, None
        return RefreshOutcome.CONFLICT, (
            f"{identity} is immutable but the registry now has different content (loaded {loaded_hash}, registry {got}); "
            "keeping what is loaded."), None
    try:
        validator = SchemaValidator(body["schema"])
    except (ValueError, KeyError, TypeError) as ex:
        return RefreshOutcome.INVALID_SCHEMA, f"{identity} has a schema that does not compile: {ex}", None
    return RefreshOutcome.LOADED, None, validator


class ContractStore:
    """The loaded contracts. Readers see a whole snapshot; a refresh replaces it in one step, so nothing half-built is ever visible."""

    def __init__(self) -> None:
        self._items: Mapping[ContractIdentity, Contract] = MappingProxyType({})
        self._inflight: dict[ContractIdentity, asyncio.Task[RefreshResult]] = {}
        self.stats: Counter[str] = Counter()

    @property
    def items(self) -> Mapping[ContractIdentity, Contract]:
        return self._items

    def get(self, identity: ContractIdentity) -> Contract | None:
        return self._items.get(identity)

    def __contains__(self, identity: object) -> bool:
        return identity in self._items

    async def wait_idle(self) -> None:
        """Wait for running fetches to finish (they are shared, so nothing may close their transport before then)."""
        await asyncio.gather(*self._inflight.values(), return_exceptions=True)

    def is_refreshing(self, identity: ContractIdentity) -> bool:
        return identity in self._inflight

    def add(self, contract: Contract) -> None:
        self._items = MappingProxyType({**self._items, contract.identity: contract})

    async def refresh(self, identity: ContractIdentity, fetch: Fetch, expected_hash: str | None = None) -> RefreshResult:
        """Fetch, check and add ``identity``. Concurrent calls for one identity share a single fetch."""
        running = self._inflight.get(identity)
        if running is None:
            running = asyncio.ensure_future(self._refresh(identity, fetch, expected_hash))
            self._inflight[identity] = running
            running.add_done_callback(lambda _t: self._inflight.pop(identity, None))
        result = await asyncio.shield(running)   # a cancelled waiter does not cancel the shared fetch
        # The fetch is shared, but each caller keeps its own check: a notification that announced hash X must not get a success for a
        # registry answer with hash Y just because a reconcile fetched it first.
        if expected_hash and result.ok and result.hash and result.hash != expected_hash:
            return self._done(RefreshResult(identity, RefreshOutcome.REJECTED, (
                f"The hash for {identity} differs from the one in the notification "
                f"(notification {expected_hash}, registry {result.hash})."), result.hash))
        return result

    async def _refresh(self, identity: ContractIdentity, fetch: Fetch, expected_hash: str | None) -> RefreshResult:
        try:
            body = await fetch(identity)
        except ContractNotFound as ex:
            return self._done(RefreshResult(identity, RefreshOutcome.NOT_FOUND, str(ex)))
        except ContractRejected as ex:   # the registry answered, but with something unusable (unsupported schema, malformed body)
            return self._done(RefreshResult(identity, RefreshOutcome.REJECTED, str(ex)))
        except Exception as ex:  # noqa: BLE001 - registry down, 401/403, bad JSON: all leave the loaded set alone
            return self._done(RefreshResult(identity, RefreshOutcome.UNAVAILABLE, str(ex)))
        current = self._items.get(identity)
        outcome, reason, validator = decide(identity, current.hash if current else None, body, expected_hash)
        if outcome is RefreshOutcome.LOADED and validator is not None:
            self.add(Contract(identity, body["hash"], validator))   # the single publishing step
        return self._done(RefreshResult(identity, outcome, reason, body.get("hash") if isinstance(body.get("hash"), str) else None))

    def _done(self, result: RefreshResult) -> RefreshResult:
        self.stats[result.outcome.value] += 1
        message = "Contract refresh of %s: %s%s"
        detail = f" ({result.reason})" if result.reason else ""
        if result.outcome in (RefreshOutcome.LOADED, RefreshOutcome.UNCHANGED):
            log.info(message, result.identity, result.outcome.value, detail)
        elif result.outcome in (RefreshOutcome.NOT_FOUND, RefreshOutcome.UNAVAILABLE):
            log.warning(message, result.identity, result.outcome.value, detail)
        else:
            log.error(message, result.identity, result.outcome.value, detail)
        return result

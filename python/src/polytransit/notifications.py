"""Contract-change notifications from the registry (docs/contract-notifications.md).

A notification is a reference only ("name:version with this hash was published"), never schema bytes. It is best effort: it can be
duplicated (dropped here), delayed, reordered or lost, so treat it as a hint to fetch the authoritative contract from the registry.
"""
from __future__ import annotations

import json
import re
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable, Literal

from .contracts import ContractIdentity

EXCHANGE_NAME = "polytransit.contracts"
EVENT_TYPE = "contract.published"

_HASH = re.compile(r"^sha256:[0-9a-f]{64}$")
# RFC 3339 date-time: an explicit offset (Z or +hh:mm) is required, so the instant never depends on the reader's time zone.
_DATE_TIME = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?([Zz]|[+-]\d\d:\d\d)$")


@dataclass(frozen=True)
class ContractPublished:
    event_id: str
    name: str
    version: str
    hash: str
    published_at: str


ParseResult = Literal["event", "ignored", "invalid"]


def parse_notification(body: bytes) -> tuple[ParseResult, ContractPublished | None, str | None]:
    """Unknown extra fields are ignored; an unknown ``type`` is ``ignored`` (forward compatibility), not an error."""
    try:
        doc: Any = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as ex:
        return "invalid", None, f"The body is not valid JSON: {ex}"
    if not isinstance(doc, dict):
        return "invalid", None, "The body must be a JSON object."

    def text(key: str) -> str | None:
        v = doc.get(key)
        return v if isinstance(v, str) else None

    kind = text("type")
    if kind is None:
        return "invalid", None, "type is required."
    if kind != EVENT_TYPE:
        return "ignored", None, None
    event_id = text("eventId")
    try:
        uuid.UUID(event_id or "")
    except ValueError:
        return "invalid", None, "eventId must be a UUID string."
    name, version = text("name"), text("version")
    try:
        ContractIdentity(name or "", "1.0")
    except ValueError:
        return "invalid", None, "name must be a valid contract name."
    try:
        ContractIdentity("a.b", version or "")
    except ValueError:
        return "invalid", None, "version must be dotted numeric, such as 1.0."
    digest = text("hash")
    if digest is None or not _HASH.match(digest):
        return "invalid", None, "hash must be sha256: followed by 64 lowercase hex digits."
    at = text("publishedAt")
    try:
        if at is None or not _DATE_TIME.match(at):
            raise ValueError
        datetime.fromisoformat(at.upper().replace("Z", "+00:00"))
    except ValueError:
        return "invalid", None, "publishedAt must be an RFC 3339 date-time."
    assert event_id is not None and name is not None and version is not None
    return "event", ContractPublished(event_id, name, version, digest, at), None


class NotificationDeduper:
    """Remembers the most recent distinct event ids. A repeat does not refresh its position."""

    def __init__(self, capacity: int = 1024):
        self._capacity = capacity
        self._seen: OrderedDict[str, None] = OrderedDict()

    def try_add(self, event_id: str) -> bool:
        if event_id in self._seen:
            return False
        self._seen[event_id] = None
        while len(self._seen) > self._capacity:
            self._seen.popitem(last=False)
        return True


NotificationHandler = Callable[[ContractPublished], Awaitable[None]]
ResyncHandler = Callable[[], Awaitable[None]]

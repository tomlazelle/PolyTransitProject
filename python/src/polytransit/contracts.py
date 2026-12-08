from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import SchemaError

from .errors import ValidationError

_NAME = re.compile(r"^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$")
_VERSION = re.compile(r"^\d+(\.\d+)+$")


@dataclass(frozen=True)
class ContractIdentity:
    """``name:version`` (protocol section 1)."""

    name: str
    version: str

    def __post_init__(self) -> None:
        if not _NAME.match(self.name):
            raise ValueError(f"Invalid contract name '{self.name}': use lowercase dotted segments, e.g. orders.order-submitted.")
        if not _VERSION.match(self.version):
            raise ValueError(f"Invalid contract version '{self.version}': use dotted numbers, e.g. 1.0.")

    @classmethod
    def parse(cls, text: str) -> "ContractIdentity":
        name, sep, version = text.partition(":")
        if not sep:
            raise ValueError(f"Contract '{text}' must be written name:version.")
        return cls(name, version)

    def __str__(self) -> str:
        return f"{self.name}:{self.version}"


def _to_path(parts: Any) -> str:
    path = "$"
    for p in parts:
        path += f"[{p}]" if isinstance(p, int) else f".{p}"
    return path


class SchemaValidator:
    """JSON Schema 2020-12 validator with ``format`` assertion (uuid, date-time, ...)."""

    def __init__(self, schema: dict[str, Any]):
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError as ex:
            raise ValueError(f"Invalid JSON Schema: {ex.message}") from ex
        self._validator = Draft202012Validator(schema, format_checker=FormatChecker())

    def validate(self, instance: Any) -> list[ValidationError]:
        errors = sorted(self._validator.iter_errors(instance), key=lambda e: list(map(str, e.absolute_path)))
        seen: list[ValidationError] = []
        for e in errors:
            item = ValidationError(_to_path(e.absolute_path), e.message)
            if item not in seen:
                seen.append(item)
        return seen


@dataclass(frozen=True)
class Contract:
    identity: ContractIdentity
    hash: str
    validator: SchemaValidator

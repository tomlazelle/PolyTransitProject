from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ValidationError:
    path: str
    message: str


class PolyTransitError(Exception):
    """Base class for all SDK errors."""


class ContractValidationError(PolyTransitError):
    """A payload did not satisfy its contract; nothing was published."""

    def __init__(self, contract: str, errors: list[ValidationError]):
        self.contract = contract
        self.errors = errors
        super().__init__(
            f"Payload failed validation against {contract}: "
            + "; ".join(f"{e.path}: {e.message}" for e in errors)
        )


class StartupError(PolyTransitError):
    """Startup failed (missing contract, registry or broker unavailable, invalid schema)."""


class TransportUnavailableError(PolyTransitError):
    """The broker is not reachable right now."""

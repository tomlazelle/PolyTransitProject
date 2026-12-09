"""The single home of broker naming conventions (protocol section 4)."""
import re

_ENDPOINT = re.compile(r"(?!amq\.)[A-Za-z0-9][A-Za-z0-9._-]{0,127}", re.IGNORECASE)


def exchange_name(contract_name: str) -> str:
    return f"message.{contract_name}"


def queue_name(application: str, contract_name: str) -> str:
    return f"{application}.{contract_name}"


def invalid_queue_name(queue: str) -> str:
    return f"{queue}._invalid"


def error_queue_name(queue: str) -> str:
    return f"{queue}._error"


def retry_queue_name(queue: str, delay_ms: int) -> str:
    return f"{queue}._retry.{delay_ms}"


def valid_endpoint(endpoint: object) -> bool:
    """A logical endpoint name (conformance/commands/addressing.json): 1-128 ASCII letters, digits, '.', '_' or '-', not starting with a symbol."""
    return isinstance(endpoint, str) and _ENDPOINT.fullmatch(endpoint) is not None


def command_queue_name(endpoint: str, contract_name: str) -> str:
    """Where commands for ``endpoint`` wait; bound to no exchange, reached through the default exchange (docs/adr/002-command-routing.md)."""
    return f"{endpoint}.{contract_name}._command"

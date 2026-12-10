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


_REPLY_ADDRESS = re.compile(r"(?P<app>.+)\._reply\.[0-9a-f]{32}")


def reply_queue_name(application: str, instance_id: str) -> str:
    """The private reply queue of one caller process (docs/adr/003-request-response.md); ``instance_id`` is 32 lower-case hex characters."""
    return f"{application}._reply.{instance_id}"


def valid_reply_address(address: object) -> bool:
    """Whether a responder may publish a reply to ``address`` (conformance/requests/reply-address.json): only ever a reply queue, never any other queue."""
    if not isinstance(address, str):
        return False
    m = _REPLY_ADDRESS.fullmatch(address)
    return m is not None and valid_endpoint(m.group("app")) and not address.lower().startswith("amq.")


_FAILURE_CODE = re.compile(r"[a-z][a-z0-9-]{0,63}")


def valid_failure_code(code: object) -> bool:
    """A response error code (docs/adr/003-request-response.md)."""
    return isinstance(code, str) and _FAILURE_CODE.fullmatch(code) is not None


QUEUE_TYPES = ("classic", "quorum")


def valid_queue_type(queue_type: object) -> bool:
    """A supported queue type name (conformance/topology/queue-policy.json): exactly ``classic`` or ``quorum``."""
    return isinstance(queue_type, str) and queue_type in QUEUE_TYPES


def valid_prefetch(prefetch: object) -> bool:
    """AMQP's prefetch is 1-65535 here; 0 means unlimited in AMQP and is refused."""
    return isinstance(prefetch, int) and not isinstance(prefetch, bool) and 1 <= prefetch <= 65535


def queue_arguments(queue_type: str) -> dict[str, str]:
    """x-arguments of a consumer, invalid or error queue. Classic declares none, so an existing deployment is untouched by upgrading."""
    return {"x-queue-type": "quorum"} if queue_type == "quorum" else {}

"""The single home of broker naming conventions (protocol section 4)."""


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

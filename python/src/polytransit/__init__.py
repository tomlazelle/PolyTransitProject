"""PolyTransit: contract-governed, language-neutral messaging over RabbitMQ."""

from .client import Messaging
from .contracts import Contract, ContractIdentity, SchemaValidator
from .errors import (
    ContractValidationError, PolyTransitError, StartupError, TransportUnavailableError, ValidationError,
)
from .pipeline import ConsumerPipeline, Disposition, InboundResult, MessageContext

__all__ = [
    "Messaging", "Contract", "ContractIdentity", "SchemaValidator", "ConsumerPipeline", "Disposition", "InboundResult",
    "MessageContext", "ContractValidationError", "PolyTransitError", "StartupError", "TransportUnavailableError",
    "ValidationError",
]
__version__ = "0.1.0a1"

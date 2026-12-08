"""PolyTransit: contract-governed, language-neutral messaging over RabbitMQ."""

from .client import Messaging
from .contracts import Contract, ContractIdentity, SchemaValidator
from .errors import (
    ContractValidationError, PolyTransitError, PublishOutcomeUnknownError, PublishRejectedError, StartupError,
    TransportUnavailableError, UnroutableMessageError, ValidationError,
)
from .pipeline import ConsumerPipeline, Disposition, InboundResult, MessageContext

__all__ = [
    "Messaging", "Contract", "ContractIdentity", "SchemaValidator", "ConsumerPipeline", "Disposition", "InboundResult",
    "MessageContext", "ContractValidationError", "PolyTransitError", "StartupError", "TransportUnavailableError",
    "ValidationError", "PublishRejectedError", "UnroutableMessageError", "PublishOutcomeUnknownError",
]
__version__ = "0.1.0a1"

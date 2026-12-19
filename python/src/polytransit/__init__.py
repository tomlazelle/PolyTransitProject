"""PolyTransit: contract-governed, language-neutral messaging over RabbitMQ."""

from .client import Messaging
from .contracts import Contract, ContractIdentity, SchemaValidator
from .errors import (
    ContractValidationError, EndpointNotFoundError, InvalidMessageError, InvalidResponseError, RequestFailedError, RequestFailure, RequestTimeoutError, PolyTransitError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TopologyConflictError,
    TransportUnavailableError, UnroutableMessageError, ValidationError,
)
from .notifications import ContractPublished
from .pipeline import ConsumerPipeline, Disposition, InboundResult, MessageContext

__all__ = [
    "FailedMessageCount", "FailedMessageRecord", "FailureStage", "Messaging", "Contract", "ContractIdentity", "SchemaValidator", "ConsumerPipeline", "Disposition", "InboundResult",
    "MessageContext", "ContractValidationError", "PolyTransitError", "StartupError", "TopologyConflictError", "TransportUnavailableError",
    "ContractPublished", "InvalidMessageError", "InvalidResponseError", "RequestFailedError", "RequestFailure", "RequestTimeoutError", "EndpointNotFoundError", "ValidationError", "PublishRejectedError", "UnroutableMessageError", "PublishOutcomeUnknownError",
]
__version__ = "0.1.0a2"
from .inbox import BeginResult, InboxGuard, InboxOptions, InboxStore, InMemoryInboxStore, PostgresInboxStore  # noqa: E402
from .refresh import RefreshOutcome, RefreshResult  # noqa: E402
from .telemetry import CurrentMessage, current_message  # noqa: E402
from .scheduling import (  # noqa: E402
    CancelOutcome, CreateOutcome, FakeScheduleProvider, RescheduleOutcome, RescheduleResult, ScheduleConflictError, ScheduleId, ScheduleInfo, ScheduleKind,
    ScheduleProvider, ScheduleRejectedError, ScheduleRequest, ScheduleResult, ScheduleStatus, Scheduler, SchedulerAuthError, SchedulerCapabilities, SchedulerCapabilityError,
    SchedulerTransportMismatchError, SchedulerClosedError, SchedulerNotStartedError, SchedulerUnavailableError, SchedulingError, create_provider, register_provider,
)
from .scheduling_gateway import GatewayScheduleProvider  # noqa: E402
from .transport import (  # noqa: E402
    ConsumerEndpoint, ConsumeSettings, ConsumerTransport, EventRouteTransport, InboundTransportMessage, MessageTransport, NotificationTransport,
    OutboundTransportMessage, PublishOutcome, RequestTransport, TransportCapabilities, TransportProvisioningMode, TransportResourceMissingError,
    UnsupportedTransportCapabilityError, classify_publish_outcome,
)
from .failed_messages import FailedMessageCount, FailedMessageRecord, FailureStage  # noqa: E402
from .rabbitmq import RabbitMqTransport  # noqa: E402
from .memory_transport import InMemoryTransport  # noqa: E402
from .outbox import (  # noqa: E402
    FailedMessage, OutboxContractNotValidatedError, OutboxDispatcher, OutboxError, OutboxMessageConflictError, OutboxOptions, OutboxSchemaError, OutboxTransactionRequiredError,
    PostgresOutboxStore, PostgresOutboxWriter,
)

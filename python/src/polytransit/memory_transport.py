"""An in-process transport: no broker, no dependencies. For unit tests and as a small reference for adapter authors.

Events fan out to every consumer of the contract; commands go to the endpoint's handler. It settles nothing (a retry result is just
recorded), so it is a test double, not a messaging system: use a real transport in production.
"""
from __future__ import annotations

import asyncio

from .contracts import ContractIdentity
from .errors import EndpointNotFoundError, TransportUnavailableError, UnroutableMessageError
from .pipeline import Disposition
from .transport import (
    ConsumeSettings, ConsumerEndpoint, InboundTransportMessage, MessageTransport, OutboundTransportMessage, TransportCapabilities,
)


class InMemoryTransport(MessageTransport):
    provider = "memory"
    capabilities = TransportCapabilities.EVENTS | TransportCapabilities.CONSUMING | TransportCapabilities.COMMANDS | TransportCapabilities.UNROUTABLE_DETECTION

    def __init__(self, application_name: str = "app"):
        self.application_name = application_name
        self.published: list[OutboundTransportMessage] = []
        self.dispositions: list[Disposition] = []
        self._endpoints: list[ConsumerEndpoint] = []
        self._started = False

    @property
    def is_ready(self) -> bool:
        return self._started

    async def start(self) -> None:
        self._started = True

    async def stop(self) -> None:
        self._started = False

    def consumer_name(self, contract: ContractIdentity, command: bool) -> str:
        return f"{self.application_name}.{contract.name}" + (".cmd" if command else "")

    async def start_consuming(self, endpoints: list[ConsumerEndpoint], settings: ConsumeSettings) -> None:
        self._endpoints = list(endpoints)

    async def stop_consuming(self) -> None:
        self._endpoints = []

    async def publish(self, message: OutboundTransportMessage) -> None:
        if not self._started:
            raise TransportUnavailableError("The in-memory transport is not started.")
        targets = [e for e in self._endpoints if e.contract == message.contract and e.command == (message.endpoint is not None)]
        if message.endpoint is not None and message.endpoint != self.application_name:
            raise EndpointNotFoundError(message.endpoint, f"No endpoint {message.endpoint!r} on the in-memory transport.")
        if not targets:
            if message.endpoint is not None:
                raise EndpointNotFoundError(message.endpoint, f"Endpoint {message.endpoint!r} has no handler for {message.contract}.")
            raise UnroutableMessageError(f"No consumer for {message.contract}.")
        self.published.append(message)
        inbound = InboundTransportMessage(message.body, dict(message.headers), message.message_id)
        for endpoint in targets:
            result = await endpoint.handler.handle(inbound)
            self.dispositions.append(result.disposition)

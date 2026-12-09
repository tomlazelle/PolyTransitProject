from __future__ import annotations

import inspect
import re
from typing import Any, Awaitable, Callable, Union

import httpx

from .contracts import ContractIdentity
from .errors import StartupError
from .refresh import ContractNotFound, ContractRejected


# A bearer token, or a (sync or async) callable returning one. A callable is asked before every request, so a rotated token
# is picked up without a restart. The token is never logged or put in an error message.
RegistryToken = Union[str, Callable[[], Union[str, None, Awaitable[Union[str, None]]]], None]


_SAFE_TOKEN = re.compile(r"[\x21-\x7e]+")


class ContractNotRegistered(StartupError, ContractNotFound):
    """The registry has no such contract."""


class InvalidRegistryResponse(StartupError, ContractRejected):
    """The registry answered, but not with a usable contract."""


class RegistryClient:
    """Fetches contracts from the Contract Registry (protocol section 8). Used at startup only, never per message."""

    def __init__(
        self, base_url: str, timeout: float = 10.0, client: httpx.AsyncClient | None = None, token: RegistryToken = None
    ):
        self._token = token
        self._client = client or httpx.AsyncClient(base_url=base_url.rstrip("/"), timeout=timeout)
        self._owns = client is None

    async def get(self, identity: ContractIdentity) -> dict[str, Any]:
        headers = {}
        token = self._token() if callable(self._token) else self._token
        if inspect.isawaitable(token):
            token = await token
        if token:
            token = token.strip()  # a mounted secret usually ends in a newline
        if token:
            if not _SAFE_TOKEN.fullmatch(token):
                # Checked here so the HTTP library never sees (and reports) a bad value: the message must not contain the token.
                raise StartupError(
                    "The configured registry token contains whitespace or non-ASCII characters and is not a valid bearer token."
                )
            headers["Authorization"] = f"Bearer {token}"
        try:
            r = await self._client.get(f"/contracts/{identity.name}/{identity.version}", headers=headers)
        except httpx.HTTPError as ex:
            raise StartupError(f"Contract registry unreachable while loading {identity}: {ex}") from ex
        if r.status_code == 404:
            raise ContractNotRegistered(f"Contract {identity} is not registered in the contract registry.")
        if r.status_code == 401:
            raise StartupError(
                f"Contract registry rejected the credentials for {identity} (HTTP 401): the token is missing, expired or not "
                "valid for the registry. Pass registry_token."
            )
        if r.status_code == 403:
            raise StartupError(
                f"Contract registry refused access to {identity} (HTTP 403): the token needs the contracts:read scope "
                "and the contract's namespace."
            )
        if r.status_code != 200:
            raise StartupError(f"Contract registry returned {r.status_code} for {identity}.")
        try:
            body = r.json()
        except ValueError as ex:
            raise InvalidRegistryResponse(f"Contract registry returned malformed JSON for {identity}.") from ex
        if not isinstance(body, dict):
            raise InvalidRegistryResponse(f"Contract registry returned a malformed contract for {identity}.")
        if body.get("schemaType") != "json-schema" or body.get("schemaVersion") != "2020-12":
            raise InvalidRegistryResponse(f"Contract {identity} uses unsupported schema {body.get('schemaType')}/{body.get('schemaVersion')}.")
        return body

    async def aclose(self) -> None:
        if self._owns:
            await self._client.aclose()

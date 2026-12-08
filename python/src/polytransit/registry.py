from __future__ import annotations

from typing import Any

import httpx

from .contracts import ContractIdentity
from .errors import StartupError


class RegistryClient:
    """Fetches contracts from the Contract Registry (protocol section 8). Used at startup only, never per message."""

    def __init__(self, base_url: str, timeout: float = 10.0, client: httpx.AsyncClient | None = None):
        self._client = client or httpx.AsyncClient(base_url=base_url.rstrip("/"), timeout=timeout)
        self._owns = client is None

    async def get(self, identity: ContractIdentity) -> dict[str, Any]:
        try:
            r = await self._client.get(f"/contracts/{identity.name}/{identity.version}")
        except httpx.HTTPError as ex:
            raise StartupError(f"Contract registry unreachable while loading {identity}: {ex}") from ex
        if r.status_code == 404:
            raise StartupError(f"Contract {identity} is not registered in the contract registry.")
        if r.status_code != 200:
            raise StartupError(f"Contract registry returned {r.status_code} for {identity}.")
        body = r.json()
        if body.get("schemaType") != "json-schema" or body.get("schemaVersion") != "2020-12":
            raise StartupError(f"Contract {identity} uses unsupported schema {body.get('schemaType')}/{body.get('schemaVersion')}.")
        return body

    async def aclose(self) -> None:
        if self._owns:
            await self._client.aclose()

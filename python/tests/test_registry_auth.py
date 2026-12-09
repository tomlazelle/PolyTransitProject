"""Registry bearer tokens (docs/registry-security.md): sent on every request, rotated by a provider, 401/403 are clear errors."""
import httpx
import pytest

from polytransit.contracts import ContractIdentity
from polytransit.errors import StartupError
from polytransit.registry import RegistryClient

ID = ContractIdentity("orders.order-submitted", "1.0")
OK = {"name": "orders.order-submitted", "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12",
      "schema": {"type": "object"}, "hash": "sha256:abc"}


def client(handler, token=None):
    http = httpx.AsyncClient(base_url="http://registry", transport=httpx.MockTransport(handler))
    return RegistryClient("http://registry", client=http, token=token)


async def test_static_token_is_sent_as_bearer():
    seen = []

    def handler(request):
        seen.append(request.headers.get("authorization"))
        return httpx.Response(200, json=OK)

    await client(handler, token="static-token").get(ID)
    assert seen == ["Bearer static-token"]


async def test_no_token_sends_no_header():
    seen = []

    def handler(request):
        seen.append(request.headers.get("authorization"))
        return httpx.Response(200, json=OK)

    await client(handler).get(ID)
    assert seen == [None]


async def test_provider_is_asked_every_request_sync_or_async():
    seen = []

    def handler(request):
        seen.append(request.headers["authorization"])
        return httpx.Response(200, json=OK)

    tokens = iter(["one", "two", "three"])
    sync = client(handler, token=lambda: next(tokens))
    await sync.get(ID)
    await sync.get(ID)

    async def fetch():
        return next(tokens)

    await client(handler, token=fetch).get(ID)
    assert seen == ["Bearer one", "Bearer two", "Bearer three"]


@pytest.mark.parametrize("status,expected", [(401, "rejected the credentials"), (403, "refused access")])
async def test_authorization_failures_are_clear_and_do_not_leak_the_token(status, expected):
    with pytest.raises(StartupError) as ex:
        await client(lambda r: httpx.Response(status, json={}), token="secret-token-value").get(ID)
    assert expected in str(ex.value)
    assert "secret-token-value" not in str(ex.value)
    assert ex.value.__cause__ is None  # not a transient failure, so startup does not retry it


async def test_surrounding_whitespace_is_trimmed_but_unsafe_tokens_are_rejected_without_leaking_them():
    seen = []

    def handler(request):
        seen.append(request.headers["authorization"])
        return httpx.Response(200, json=OK)

    await client(handler, token="abc.def.ghi\n").get(ID)
    assert seen == ["Bearer abc.def.ghi"]
    for bad in ["abc\r\nX-Evil: 1", "has space", "tøken"]:
        with pytest.raises(StartupError) as ex:
            await client(handler, token=bad).get(ID)
        assert bad not in str(ex.value) and "X-Evil" not in str(ex.value)
        assert ex.value.__cause__ is None
    assert len(seen) == 1

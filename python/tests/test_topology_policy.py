"""PT-401: queue-type policies (docs/topology.md, ADR 005). Vectors need no broker; the live tests need the Compose stack."""
import asyncio
import json
import os
import uuid

import aio_pika
import httpx
import pytest

from conftest import CONFORMANCE
from polytransit import Messaging, TopologyConflictError, topology

FIXTURE = json.loads((CONFORMANCE / "topology" / "queue-policy.json").read_text())


@pytest.mark.parametrize("case", FIXTURE["queueTypes"], ids=lambda c: c["name"])
def test_queue_type_vector(case):
    assert topology.valid_queue_type(case["queueType"]) == case["valid"]
    if case["valid"]:
        assert topology.queue_arguments(case["queueType"]) == case["arguments"]
    else:
        with pytest.raises(ValueError, match="queue_type"):
            Messaging("app", registry_url="http://x", amqp_url="amqp://x", queue_type=case["queueType"])


@pytest.mark.parametrize("case", FIXTURE["prefetch"], ids=lambda c: c["name"])
def test_prefetch_vector(case):
    assert topology.valid_prefetch(case["value"]) == case["valid"]
    if not case["valid"]:
        with pytest.raises(ValueError, match="prefetch"):
            Messaging("app", registry_url="http://x", amqp_url="amqp://x", prefetch=case["value"])


def test_prefetch_must_be_an_integer():
    assert not topology.valid_prefetch(True)
    assert not topology.valid_prefetch(1.5)


def test_an_override_key_must_be_the_lower_case_contract_name():
    with pytest.raises(ValueError, match="lower-case"):
        Messaging("app", registry_url="http://x", amqp_url="amqp://x", contract_queue_types={"Orders.Order-Submitted": "quorum"})


def test_a_non_string_override_key_is_a_value_error():
    with pytest.raises(ValueError, match="lower-case"):
        Messaging("app", registry_url="http://x", amqp_url="amqp://x", contract_queue_types={1: "quorum"})


def test_a_bad_contract_override_is_refused():
    with pytest.raises(ValueError, match="contract_queue_types"):
        Messaging("app", registry_url="http://x", amqp_url="amqp://x", contract_queue_types={"a.b": "stream"})


# -- live ------------------------------------------------------------------------------------------------------------------
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
MGMT = os.environ.get("POLYTRANSIT_MGMT_URL")
live = pytest.mark.skipif(not (AMQP and REGISTRY and MGMT), reason="no RabbitMQ/registry/management configured")
SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False,
          "required": ["id"], "properties": {"id": {"type": "string", "format": "uuid"}}}


def _contract() -> str:
    name = "tests.topo-" + uuid.uuid4().hex[:10]
    r = httpx.post(f"{REGISTRY}/contracts", json={"name": name, "version": "1.0", "schemaType": "json-schema",
                                                  "schemaVersion": "2020-12", "schema": SCHEMA})
    assert r.status_code in (200, 201), r.text
    return name


def _type_of(queue: str) -> str:
    r = httpx.get(f"{MGMT}/api/queues/%2F/{queue}", auth=("guest", "guest"))
    assert r.status_code == 200, r.text
    return r.json()["type"]


async def _start(app: str, contract: str, **options) -> Messaging:
    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, **options)
    m.consumes(f"{contract}:1.0", lambda c: None)
    await m.start()
    return m


@live
async def test_quorum_policy_declares_quorum_queues_and_default_declares_classic():
    contract = _contract()
    q, c = f"topo-q-{uuid.uuid4().hex[:8]}", f"topo-c-{uuid.uuid4().hex[:8]}"
    m1 = await _start(q, contract, queue_type="quorum")
    try:
        m2 = await _start(c, contract)
        try:
            for suffix in ("", "._invalid", "._error"):
                assert _type_of(f"{q}.{contract}{suffix}") == "quorum"
            assert _type_of(f"{c}.{contract}") == "classic"
        finally:
            await m2.stop()
    finally:
        await m1.stop()


@live
async def test_a_contract_override_applies_to_that_contract_only():
    contract = _contract()
    app = f"topo-o-{uuid.uuid4().hex[:8]}"
    m = await _start(app, contract, contract_queue_types={contract: "quorum"})
    try:
        assert _type_of(f"{app}.{contract}") == "quorum"
    finally:
        await m.stop()


@live
async def test_changing_the_type_of_an_existing_queue_fails_startup_and_leaves_it_alone():
    contract = _contract()
    app = f"topo-x-{uuid.uuid4().hex[:8]}"
    first = await _start(app, contract)
    await first.stop()
    started = asyncio.get_running_loop().time()
    with pytest.raises(TopologyConflictError) as err:
        await _start(app, contract, queue_type="quorum", startup_retry_timeout=30.0)
    assert asyncio.get_running_loop().time() - started < 10   # a conflict is not retried like an outage
    assert err.value.queue == f"{app}.{contract}" and err.value.requested == "quorum"
    assert "never deletes" in str(err.value)
    assert _type_of(f"{app}.{contract}") == "classic"   # neither mutated nor deleted


@live
async def test_a_conflict_on_a_later_contract_prevents_any_consumer_from_starting():
    first, second = _contract(), _contract()
    app = f"topo-p-{uuid.uuid4().hex[:8]}"

    def make(**options) -> Messaging:
        m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, **options)
        m.consumes(f"{first}:1.0", lambda c: None)
        m.consumes(f"{second}:1.0", lambda c: None)
        return m

    ok = make()
    await ok.start()
    await ok.stop()                                                            # both queues exist as classic
    with pytest.raises(TopologyConflictError):
        await make(contract_queue_types={second: "quorum"}).start()          # the second conflicts
    for _ in range(40):                                                        # the management stats lag the broker by a few seconds
        info = httpx.get(f"{MGMT}/api/queues/%2F/{app}.{first}", auth=("guest", "guest")).json()
        if "consumers" in info:
            break
        await asyncio.sleep(0.5)
    assert "consumers" in info, f"no queue stats from the management API: {info}"
    assert info["consumers"] == 0                                              # the first never consumed

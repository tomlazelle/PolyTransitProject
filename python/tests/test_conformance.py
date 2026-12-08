"""Runs the language-neutral suite in /conformance against this SDK."""
import json

import pytest

from polytransit import ConsumerPipeline, Contract, ContractIdentity, Disposition, SchemaValidator
from conftest import CONFORMANCE, ROOT

CASES = sorted((CONFORMANCE / "inbound").glob("*.json"))


def _contract(schema_path: str, identity: str) -> Contract:
    schema = json.loads((ROOT / schema_path).read_text())
    return Contract(ContractIdentity.parse(identity), "sha256:x", SchemaValidator(schema))


def test_suite_is_not_empty():
    assert len(CASES) >= 30


@pytest.mark.parametrize("path", CASES, ids=lambda p: p.stem)
async def test_inbound_case(path):
    case = json.loads(path.read_text())
    body = case["bodyText"] if "bodyText" in case else json.dumps(case["body"])
    called = []

    async def handler(ctx):
        called.append(ctx)
        if case["handler"] == "throws":
            raise RuntimeError("boom")

    pipeline = ConsumerPipeline(_contract("contracts/orders/order-submitted/1.0.json", "orders.order-submitted:1.0"),
                                handler, max_attempts=case["maxAttempts"])
    result = await pipeline.handle(body.encode("utf-8"), case["headers"])

    expect = case["expect"]
    assert result.disposition == Disposition(expect["disposition"]), f"{path.name}: {result.reason}"
    assert bool(called) == expect["handlerCalled"]
    if "errorPath" in expect:
        assert any(expect["errorPath"] in e.path for e in result.errors)


@pytest.mark.parametrize("path", sorted((CONFORMANCE / "payloads").glob("*.json")), ids=lambda p: p.stem)
def test_payload_cases(path):
    doc = json.loads(path.read_text())
    validator = SchemaValidator(json.loads((ROOT / doc["schema"]).read_text()))
    for c in doc["cases"]:
        assert (not validator.validate(c["payload"])) == c["valid"], c["name"]

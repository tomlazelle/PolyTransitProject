"""PT-512: a contract declared validate=False is used without a registered schema and without validation (explicit opt-in).

The first tests need nothing; the live ones need the Compose stack (POLYTRANSIT_AMQP_URL / POLYTRANSIT_REGISTRY_URL).
"""
import asyncio
import os
import uuid

import pytest

from polytransit import Messaging, StartupError

AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
live = pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")


async def test_a_validated_contract_without_a_registry_fails_startup_naming_the_opt_in():
    m = Messaging("app", amqp_url="amqp://127.0.0.1:1/")
    m.publishes("scratch.note:1.0")
    with pytest.raises(StartupError) as ex:
        await m.start()
    assert "validate=False" in str(ex.value) and "scratch.note:1.0" in str(ex.value)


async def test_declaring_a_contract_both_ways_keeps_it_validated():
    m = Messaging("app", amqp_url="amqp://127.0.0.1:1/")
    m.publishes("scratch.note:1.0", validate=False)
    m.sends("scratch.note:1.0")                      # validated: wins
    with pytest.raises(StartupError):
        await m.start()


def test_validate_false_declarations_are_not_strict():
    m = Messaging("app", amqp_url="amqp://x/")
    m.publishes("a.b:1.0", validate=False)
    m.consumes("a.c:1.0", lambda ctx: None, validate=False)
    m.requests("a.ask:1.0", "a.answer:1.0", validate=False)
    m.publishes("a.d:1.0")
    assert {str(i) for i in m._strict} == {"a.d:1.0"}
    assert [str(i) for i in m._wanted()] == ["a.d:1.0"]          # only validated contracts are ever refreshed


@live
async def test_unvalidated_pub_sub_works_with_no_registered_contract_and_no_registry():
    got = []

    async def handler(ctx):
        got.append(ctx.payload)

    name = "scratch.note-" + uuid.uuid4().hex[:6]
    m = Messaging("pytest-" + uuid.uuid4().hex[:8], amqp_url=AMQP)        # no registry_url at all
    m.publishes(f"{name}:1.0", validate=False)
    m.consumes(f"{name}:1.0", handler, validate=False)
    async with m:
        await m.publish(name, {"free": "form", "n": [1, 2]})
        for _ in range(300):
            if got:
                break
            await asyncio.sleep(0.05)
    assert got == [{"free": "form", "n": [1, 2]}]


@live
async def test_a_validated_declaration_of_an_unregistered_contract_still_fails_startup():
    m = Messaging("pytest-" + uuid.uuid4().hex[:8], registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes("scratch.never-registered:1.0")
    with pytest.raises(StartupError) as ex:
        await m.start()
    assert "scratch.never-registered:1.0" in str(ex.value)


def test_accepted_versions_cannot_be_combined_with_validate_false():
    m = Messaging("app", amqp_url="amqp://x/")
    with pytest.raises(ValueError, match="accept_versions"):
        m.consumes("a.b:1.0", lambda ctx: None, accept_versions=["1.1"], validate=False)


async def test_reconcile_with_nothing_registry_backed_needs_no_registry():
    m = Messaging("app", amqp_url="amqp://x/")
    m.publishes("a.b:1.0", validate=False)
    assert await m.reconcile_contracts() == []

"""PT-404: the generated Python models (conformance/codegen/golden/python) against the shared fixtures."""
import importlib.util
import json
import sys
from dataclasses import FrozenInstanceError

import pytest

from conftest import CONFORMANCE

GOLDEN = CONFORMANCE / "codegen" / "golden" / "python"
FIXTURES = sorted((CONFORMANCE / "codegen" / "roundtrip").glob("*.json"))


def _load(module_file: str):
    spec = importlib.util.spec_from_file_location(f"golden_{module_file}", GOLDEN / f"{module_file}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses resolve string annotations through sys.modules
    spec.loader.exec_module(module)
    return module


def _snake(type_name: str) -> str:
    import re
    words = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", type_name).lower()
    return words


def _model(type_name: str):
    return getattr(_load(_snake(type_name)), type_name)


@pytest.mark.parametrize("path", FIXTURES, ids=lambda p: p.stem)
def test_payloads_survive_the_generated_model_unchanged(path):
    fixture = json.loads(path.read_text())
    model = _model(fixture["type"])
    for payload in fixture["payloads"]:
        assert model.from_dict(payload).to_dict() == payload


def test_unknown_properties_are_ignored_where_the_schema_allows_them():
    fixture = json.loads((CONFORMANCE / "codegen" / "roundtrip" / "open-object.json").read_text())
    model = _model("OpenObject")
    for payload in fixture["ignoresExtra"]:
        assert model.from_dict(payload).to_dict() == {"id": payload["id"], "detail": {"source": "test"}}


def test_optional_properties_are_omitted_and_required_nullable_ones_are_written_as_null():
    model = _model("AllConstructs")
    minimal = json.loads((CONFORMANCE / "codegen" / "roundtrip" / "all-constructs.json").read_text())["payloads"][1]
    out = model.from_dict(minimal).to_dict()
    assert "note" not in out and "grid" not in out and "order-ref" not in out
    assert out["deletedAt"] is None and "deletedAt" in out


def test_enums_and_names_follow_the_schema():
    module = _load("all_constructs")
    assert module.AllConstructsStatus("in-progress") is module.AllConstructsStatus.IN_PROGRESS
    with pytest.raises(ValueError):
        module.AllConstructsStatus("cancelled")
    model = module.AllConstructs.from_dict(json.loads((CONFORMANCE / "codegen" / "roundtrip" / "all-constructs.json").read_text())["payloads"][0])
    assert (model.big_count, model.order_ref, model.class_, model.snake_case_name) == (9007199254740991, "R-9", "x", "y")


def test_models_are_immutable_and_carry_the_contract_identity():
    module = _load("multi_version_v2_0")
    model = module.MultiVersionV2_0.from_dict({"id": "i", "label": "l"})
    with pytest.raises(FrozenInstanceError):
        model.label = "x"  # type: ignore[misc]
    assert (module.MultiVersionV2_0.CONTRACT_NAME, module.MultiVersionV2_0.CONTRACT_VERSION) == ("codegen.multi-version", "2.0")

"""Tests of the benchmark harness itself (PT-402): the workload file, result validation, aggregation, the report and the
cross-language percentile maths. They need no broker. Run: `pytest bench/tests` (jsonschema comes with the Python SDK's dependencies)."""
import copy
import importlib.util
import json
import os
import shutil
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCH))
import run  # noqa: E402

WORKLOADS = run.load_workloads()
SCENARIOS = {"publish-confirm", "consume", "concurrency", "validation"}
PARAMS = {
    "publish-confirm": {"payloadBytes", "inFlight", "queueType"},
    "consume": {"payloadBytes", "prefetch", "handlerMs", "queueType"},
    "concurrency": {"payloadBytes", "prefetch", "handlerMs", "queueType"},
    "validation": {"payloadBytes"},
}
VARIANTS = {"publish-confirm": {"sdk", "raw"}, "consume": {"sdk", "raw"}, "concurrency": {"sdk", "raw"}, "validation": {"validate", "parse"}}


def good_case(throughput=1000.0, failures=0, latency=True, params=None):
    return {"params": params or {"payloadBytes": 256}, "messages": 100, "failures": failures, "durationSec": 0.1, "throughput": throughput,
            "latencyMs": {"p50": 1.0, "p95": 2.0, "p99": 3.0, "max": 4.0} if latency else None, "cpuSec": 0.05, "peakRssMb": 50.0}


def good_result(sdk="python", scenario="publish-confirm", variant="sdk", cases=None):
    return {"sdk": sdk, "scenario": scenario, "variant": variant, "profile": "small",
            "environment": {"runtime": f"{sdk} runtime", "os": "Linux", "cpus": 4, "memoryMb": 1024}, "cases": cases or [good_case()]}


# ------------------------------------------------------------------------------------------------------- workloads file

@pytest.mark.parametrize("profile", ["small", "full"])
def test_every_profile_covers_every_scenario(profile):
    scenarios = WORKLOADS["profiles"][profile]["scenarios"]
    assert set(scenarios) == SCENARIOS
    for name, spec in scenarios.items():
        assert set(spec["variants"]) == VARIANTS[name]
        assert spec["messages"] > 0 and spec["warmup"] >= 0 and spec["cases"]
        for case in spec["cases"]:
            assert set(case) == PARAMS[name], f"{profile}/{name}: {case}"
            assert case["payloadBytes"] > 0
            if "queueType" in case:
                assert case["queueType"] in ("classic", "quorum")
            if "prefetch" in case:
                assert 1 <= case["prefetch"] <= 65535
            if "inFlight" in case:
                assert case["inFlight"] >= 1


def test_the_small_profile_exercises_both_queue_types_payload_sizes_and_concurrency():
    cases = [c for s in WORKLOADS["profiles"]["small"]["scenarios"].values() for c in s["cases"]]
    assert {c["queueType"] for c in cases if "queueType" in c} == {"classic", "quorum"}
    assert len({c["payloadBytes"] for c in cases}) >= 2
    assert len({c["prefetch"] for c in WORKLOADS["profiles"]["small"]["scenarios"]["concurrency"]["cases"]}) >= 2


def test_the_workload_contract_is_a_valid_schema_that_accepts_the_generated_payload():
    jsonschema = pytest.importorskip("jsonschema")
    schema = WORKLOADS["contract"]["schema"]
    jsonschema.Draft202012Validator.check_schema(schema)
    validator = jsonschema.Draft202012Validator(schema, format_checker=jsonschema.FormatChecker())
    assert not list(validator.iter_errors({"id": "6b8f1c2e-0f43-4a8e-9d57-3f2a1c9b7e10", "seq": 0, "body": "x" * 256}))
    assert list(validator.iter_errors({"id": "not-a-uuid", "seq": 0, "body": ""}))


def test_the_result_schema_agrees_with_validate_result():
    jsonschema = pytest.importorskip("jsonschema")
    schema = json.loads((BENCH / "result.schema.json").read_text())
    jsonschema.Draft202012Validator.check_schema(schema)
    validator = jsonschema.Draft202012Validator(schema)
    ok = good_result()
    assert not list(validator.iter_errors(ok)) and not run.validate_result(ok)
    for broken in (_without(ok, "environment"), _without(ok, "cases"), {**ok, "cases": []}, {**ok, "cases": [_without(good_case(), "cpuSec")]}):
        assert list(validator.iter_errors(broken)), broken
        assert run.validate_result(broken), broken


def _without(d, key):
    d = copy.deepcopy(d)
    d.pop(key)
    return d


# -------------------------------------------------------------------------------------------------------- plan, results

def test_plan_lists_scenario_variant_pairs_in_file_order_and_can_be_limited():
    full = run.plan(WORKLOADS, "small")
    assert full[:2] == [("publish-confirm", "sdk"), ("publish-confirm", "raw")]
    assert ("validation", "parse") in full and len(full) == 8
    assert run.plan(WORKLOADS, "small", ["consume"]) == [("consume", "sdk"), ("consume", "raw")]


def test_plan_rejects_unknown_profiles_and_scenarios():
    with pytest.raises(SystemExit):
        run.plan(WORKLOADS, "huge")
    with pytest.raises(SystemExit):
        run.plan(WORKLOADS, "small", ["nonsense"])


def test_validate_result_names_what_is_wrong():
    assert run.validate_result(good_result()) == []
    problems = run.validate_result({"sdk": "python", "cases": [{"params": {}}]})
    assert any("scenario" in p for p in problems) and any("messages" in p for p in problems) and any("latencyMs" in p for p in problems)
    assert any("must be" in p for p in run.validate_result(good_result(cases=[{**good_case(), "failures": True}])))   # a bool is not a count
    assert run.validate_result(good_result(cases=[good_case(latency=False)])) == []   # null latency is allowed


def test_validate_result_checks_the_environment_the_enums_and_that_the_cases_are_the_workloads():
    assert any("runtime" in p for p in run.validate_result({**good_result(), "environment": {"os": "x", "cpus": 1, "memoryMb": 1}}))
    assert any("'sdk'" in p for p in run.validate_result({**good_result(), "sdk": "java"}))
    assert any("'variant'" in p for p in run.validate_result({**good_result(), "variant": "fast"}))
    wanted = [{"payloadBytes": 256}, {"payloadBytes": 4096}]
    two = good_result(cases=[good_case(params=p) for p in wanted])
    assert run.validate_result(two, wanted) == []
    assert any("do not match" in p for p in run.validate_result(good_result(cases=[good_case(params=wanted[0])]), wanted))   # a case went missing
    assert any("do not match" in p for p in run.validate_result(good_result(cases=[good_case(params=p) for p in reversed(wanted)]), wanted))


def test_aggregate_takes_the_median_and_keeps_every_run():
    runs = [good_case(throughput=t) for t in (900.0, 1000.0, 5000.0)]
    runs[2]["failures"] = 2
    row = run.aggregate(runs)
    assert row["throughput"] == 1000.0 and row["throughputRuns"] == [900.0, 1000.0, 5000.0]
    assert row["runs"] == 3 and row["failures"] == 2 and row["latencyMs"]["p99"] == 3.0
    assert run.aggregate([good_case(latency=False)])["latencyMs"] is None


def test_build_report_groups_repeats_of_the_same_case():
    outputs = [good_result(cases=[good_case(throughput=t)]) for t in (100.0, 300.0, 200.0)]
    outputs.append(good_result(variant="raw", cases=[good_case(throughput=1000.0)]))
    report = run.build_report({"profile": "small"}, outputs)
    by_variant = {r["variant"]: r for r in report["results"]}
    assert len(report["results"]) == 2
    assert by_variant["sdk"]["cases"][0]["throughput"] == 200.0 and by_variant["sdk"]["cases"][0]["runs"] == 3
    assert by_variant["raw"]["cases"][0]["runs"] == 1


def _report(sdk_throughput=500.0, raw_throughput=1000.0, failures=0):
    meta = {"profile": "small", "repeat": 1, "startedAt": "2026-01-01T00:00:00Z", "gitCommit": "abc1234",
            "environment": {"os": "Linux", "cpus": 4, "memoryMb": 1024, "python": "3.12", "broker": "RabbitMQ 4"},
            "runtimes": {"python": "CPython"}, "errors": []}
    return run.build_report(meta, [good_result(cases=[good_case(sdk_throughput, failures)]), good_result(variant="raw", cases=[good_case(raw_throughput)])])


def test_markdown_report_states_the_caveat_the_environment_and_the_ratio_to_the_direct_client():
    text = run.render_markdown(_report())
    assert "not production capacity claims" in text
    assert "RabbitMQ 4" in text and "abc1234" in text
    assert "0.50x" in text
    assert "Failures across all cases: 0" in text


def test_markdown_report_lists_programs_that_failed():
    report = _report()
    report["errors"] = ["typescript/consume/sdk (run 1/1): timed out after 900 seconds"]
    text = run.render_markdown(report)
    assert "incomplete" in text and "typescript/consume/sdk" in text


def test_markdown_report_flags_failures():
    text = run.render_markdown(_report(failures=3))
    assert "Failures across all cases: 3" in text and "not a valid measurement" in text


# --------------------------------------------------------------------------------------------------- cross-language maths

def _runnable(language):
    if language == "python":
        return all(importlib.util.find_spec(m) is not None for m in ("aio_pika", "polytransit"))
    if language == "typescript":
        return shutil.which("node") is not None and (BENCH.parent / "typescript" / "dist" / "index.js").exists()
    dll = os.environ.get("POLYTRANSIT_BENCH_DOTNET") or BENCH.parent / "dotnet" / "samples" / "Bench.Cli" / "bin" / "Release" / "net10.0" / "Bench.Cli.dll"
    return shutil.which("dotnet") is not None and Path(dll).exists()


@pytest.mark.parametrize("language", run.LANGUAGES)
def test_every_language_computes_the_same_nearest_rank_percentiles(language):
    if not _runnable(language):
        pytest.skip(f"{language} benchmark program is not built here")
    assert run.selftest([language]) == []


def test_the_fixture_expectations_are_nearest_rank():
    for vector in json.loads((BENCH / "percentile-fixture.json").read_text())["vectors"]:
        values = vector["values"]
        if isinstance(values, str):
            lo, hi = values.removeprefix("range:").split("..")
            values = list(range(int(lo), int(hi) + 1))
        if not values:
            assert vector["expected"] is None
            continue
        s = sorted(values)

        def rank(p):   # ceil(p/100 * n), 1-based
            return s[-(-p * len(s) // 100) - 1]

        computed = {"p50": rank(50), "p95": rank(95), "p99": rank(99), "max": s[-1]}
        assert computed == pytest.approx({k: v for k, v in vector["expected"].items()}, abs=0.0005)

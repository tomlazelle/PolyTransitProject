import unittest
from unittest import mock

from interop.versions import run as interop_run
from tools.public_smoke.core import FAIL, PASS


class FakeProc:
    """A consumer whose stdout is a fixed list of lines (it prints READY, then what it 'received')."""

    def __init__(self, lines):
        self.stdout = iter(l + "\n" for l in lines)
        self.returncode = None

    def poll(self):
        return 0

    def terminate(self):
        pass

    def wait(self, timeout=None):
        return 0

    def kill(self):
        pass


class FakeRunner:
    def __init__(self, lang, received_from=(), produce_ok=True, ready=True):
        self.lang, self.received_from, self.produce_ok, self.ready = lang, received_from, produce_ok, ready
        self.orders = {}

    def produce(self, source, env):
        if not self.produce_ok:
            return 1, "", "boom"
        self.orders[source] = f"order-{self.lang}"
        return 0, f'{{"orderId": "order-{self.lang}"}}\n', ""

    def consume(self, app, env):
        lines = ["READY"] if self.ready else ["starting"]
        for lang, order in self.received_from:
            lines += [f"RECEIVED orders.order-submitted {order} iv-{lang}", f"RECEIVED orders.order-cancelled {order} iv-{lang}"]
        return FakeProc(lines)


def runners(**kw):
    return {lang: FakeRunner(lang, **kw.get(lang, {})) for lang in interop_run.LANGS}


class InteropVersionsTests(unittest.TestCase):
    def test_latest_and_ranges_are_refused(self):
        for bad in ("latest", "^0.1.0", ">=0.1"):
            with self.subTest(bad), mock.patch("sys.stderr"):
                self.assertEqual(interop_run.main([bad]), 2)

    def test_the_contracts_a_cell_checks_are_registered(self):
        self.assertTrue(set(interop_run.CONTRACTS) <= set(interop_run.REGISTERED))

    def run_direction(self, producers, consumers, missing=None):
        return interop_run.direction("d", producers, consumers, {}, "r", missing or {"producers": {}, "consumers": {}}, settle=0.2)

    def test_a_cell_passes_only_when_the_consumer_saw_both_contracts_of_that_producer(self):
        everyone = tuple((l, f"order-{l}") for l in interop_run.LANGS)
        consumers = runners(**{"python": {"received_from": everyone}, "dotnet": {"received_from": everyone[:3]}})
        results = self.run_direction(runners(), consumers)
        by = {r.check: r.outcome for r in results}
        self.assertEqual(by["d: go producer -> python consumer"], PASS)
        self.assertEqual(by["d: dotnet producer -> dotnet consumer"], PASS)
        self.assertEqual(by["d: go producer -> dotnet consumer"], FAIL)      # dotnet saw no go message
        self.assertEqual(by["d: go producer -> go consumer"], FAIL)           # go received nothing
        self.assertEqual(len(results), 16)

    def test_a_failing_producer_and_a_consumer_that_never_starts_are_reported_with_a_reason(self):
        everyone = tuple((l, f"order-{l}") for l in interop_run.LANGS)
        producers = runners(**{"go": {"produce_ok": False}})
        consumers = runners(**{"python": {"received_from": everyone}, "typescript": {"ready": False}})
        with mock.patch.object(interop_run, "wait_ready", side_effect=lambda rd, label, timeout=90: "" if label != "typescript" else f"{label} consumer did not become ready"):
            results = interop_run.direction("d", producers, consumers, {}, "r", {"producers": {}, "consumers": {}}, settle=0.2)
        by = {r.check: r for r in results}
        self.assertIn("producer exited 1", by["d: go producer -> python consumer"].detail)
        self.assertIn("did not become ready", by["d: python producer -> typescript consumer"].detail)

    def test_a_runner_that_could_not_be_built_fails_its_cells_with_the_cause(self):
        results = self.run_direction(runners(), runners(), {"producers": {"go": "go build failed"}, "consumers": {}})
        cell = next(r for r in results if r.check == "d: go producer -> dotnet consumer")
        self.assertEqual(cell.outcome, FAIL)
        self.assertIn("go build failed", cell.detail)


if __name__ == "__main__":
    unittest.main()

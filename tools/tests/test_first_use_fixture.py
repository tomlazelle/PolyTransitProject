"""The first-use fixture must not drift from the repository: same sample contract, registry image tag equal to the current release."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
FIXTURE = ROOT / "examples" / "first-use"


class FirstUseFixtureTests(unittest.TestCase):
    def test_the_sample_contract_is_the_repository_contract(self):
        rel = Path("orders") / "order-submitted" / "1.0.json"
        self.assertEqual((FIXTURE / "contracts" / rel).read_bytes(), (ROOT / "contracts" / rel).read_bytes())

    def test_the_default_registry_tag_is_the_current_release(self):
        version = re.search(r"<Version>([^<]+)</Version>", (ROOT / "dotnet" / "Directory.Build.props").read_text()).group(1)
        tag = re.search(r"polytransit-registry:\$\{POLYTRANSIT_VERSION:-([^}]+)\}", (FIXTURE / "compose.yaml").read_text()).group(1)
        self.assertEqual(tag, version, "bump the default in examples/first-use/compose.yaml and the README with every release")
        self.assertIn(f"`{version}`", (FIXTURE / "README.md").read_text())

    def test_the_dotnet_sample_defaults_follow_the_release(self):
        version = re.search(r"<Version>([^<]+)</Version>", (ROOT / "dotnet" / "Directory.Build.props").read_text()).group(1)
        csproj = (FIXTURE / "dotnet" / "FirstUse.csproj").read_text()
        self.assertIn(f">{version}</PolyTransitVersion>", csproj, "bump the sample's PolyTransitVersion default with every release")
        self.assertIn(f"POLYTRANSIT_VERSION:-{version}}}", (FIXTURE / "dotnet" / "run.sh").read_text(), "bump the run.sh default with every release")

    def test_the_python_sample_pins_the_current_release(self):
        version = re.search(r"<Version>([^<]+)</Version>", (ROOT / "dotnet" / "Directory.Build.props").read_text()).group(1)
        m = re.fullmatch(r"(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.(\d+))?", version)
        self.assertIsNotNone(m, f"teach this test the spelling of {version}")
        pep440 = m.group(1) + ({"alpha": "a", "beta": "b", "rc": "rc"}[m.group(2)] + m.group(3) if m.group(2) else "")  # 0.1.0-alpha.4 -> 0.1.0a4
        pins = [l.strip() for l in (FIXTURE / "python" / "requirements.txt").read_text().splitlines() if l.strip() and not l.startswith("#")]
        self.assertEqual(pins, [f"polytransit=={pep440}"], "bump the sample's pin with every release")
        self.assertIn(f"POLYTRANSIT_VERSION:-{version}}}", (FIXTURE / "python" / "run.sh").read_text())

    def test_the_typescript_sample_pins_the_current_release(self):
        import json
        version = re.search(r"<Version>([^<]+)</Version>", (ROOT / "dotnet" / "Directory.Build.props").read_text()).group(1)
        deps = json.loads((FIXTURE / "ts" / "package.json").read_text())["dependencies"]
        self.assertEqual(deps, {"polytransit": version}, "bump the sample's pin (exact, no range) with every release")
        self.assertIn(f"POLYTRANSIT_VERSION:-{version}}}", (FIXTURE / "ts" / "run.sh").read_text())

    def test_the_go_sample_pins_the_current_release(self):
        version = re.search(r"<Version>([^<]+)</Version>", (ROOT / "dotnet" / "Directory.Build.props").read_text()).group(1)
        mod = (FIXTURE / "go" / "go.mod").read_text()
        self.assertIn(f"github.com/tomlazelle/PolyTransitProject/go v{version}\n", mod, "bump the sample's pin with every release")
        self.assertNotIn("replace", mod)
        self.assertIn(f"POLYTRANSIT_VERSION:-{version}}}", (FIXTURE / "go" / "run.sh").read_text())

    def test_every_port_is_bound_to_loopback(self):
        ports = re.findall(r'-\s*"([^"]*:\d+)"', (FIXTURE / "compose.yaml").read_text())
        self.assertTrue(ports)
        self.assertTrue(all(p.startswith("127.0.0.1:") for p in ports), ports)


if __name__ == "__main__":
    unittest.main()

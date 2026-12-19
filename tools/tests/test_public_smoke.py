"""The public-feed smoke harness: version mapping, failure reporting and the report format. No network."""
import json
import tempfile
import unittest
from pathlib import Path

from tools.public_smoke import run as smoke
from tools.public_smoke.checks import published
from tools.public_smoke.core import Result, Versions, go_proxy_escape, report_json, report_markdown

SCHEMA = json.loads((Path(__file__).resolve().parent.parent / "public_smoke" / "report.schema.json").read_text())


class VersionTests(unittest.TestCase):
    def test_maps_a_prerelease_to_each_ecosystem(self):
        v = Versions.parse("0.1.0-alpha.2")
        self.assertEqual((v.semver, v.pypi, v.go), ("0.1.0-alpha.2", "0.1.0a2", "v0.1.0-alpha.2"))
        self.assertEqual(Versions.parse("v1.2.3").pypi, "1.2.3")
        self.assertEqual(Versions.parse("1.0.0-rc.1").pypi, "1.0.0rc1")
        self.assertEqual(Versions.parse("0.2.0-beta.4").pypi, "0.2.0b4")

    def test_refuses_anything_that_is_not_one_exact_release(self):
        for bad in ["latest", "^0.1.0", "0.1", "0.1.0-alpha", "1.x", ""]:
            with self.assertRaises(ValueError, msg=bad):
                Versions.parse(bad)

    def test_go_proxy_escapes_capitals(self):
        self.assertEqual(go_proxy_escape("github.com/tomlazelle/PolyTransitProject/go"), "github.com/tomlazelle/!poly!transit!project/go")


class RunTests(unittest.TestCase):
    def run_with(self, version, fixture):
        with tempfile.TemporaryDirectory() as out:
            code = smoke.main([version, "published", "--out", out], fixture=fixture)
            return code, json.loads((Path(out) / "report.json").read_text()) if (Path(out) / "report.json").exists() else None, (Path(out) / "report.md").read_text() if (Path(out) / "report.md").exists() else ""

    def test_a_version_nobody_published_fails_and_names_each_missing_artifact(self):
        code, doc, md = self.run_with("9.9.9-alpha.1", {})
        self.assertEqual(code, 1)
        self.assertEqual(doc["overall"], "fail")
        failed = [r for r in doc["results"] if r["outcome"] == "fail"]
        self.assertEqual(len(failed), len(doc["results"]))
        self.assertTrue(all("does not serve" in r["detail"] or "no tag" in r["detail"] for r in failed))
        self.assertIn("api.nuget.org", failed[0]["detail"])  # names the registry URL
        self.assertIn("FAIL", md)

    def test_everything_served_passes_and_the_report_validates_against_the_documented_shape(self):
        ids = published.nuget_ids()
        self.assertEqual(len(ids), 20)
        fixture = {f"https://api.nuget.org/v3-flatcontainer/{i.lower()}/0.1.0-alpha.2/{i.lower()}.nuspec": (200, b"<package/>") for i in ids}
        fixture["https://registry.npmjs.org/polytransit/0.1.0-alpha.2"] = (200, json.dumps({"dist": {"integrity": "sha512-x"}}).encode())
        fixture["https://pypi.org/pypi/polytransit/0.1.0a2/json"] = (200, json.dumps({"urls": [{"filename": "x.whl", "digests": {"sha256": "ab"}}]}).encode())
        for mod in published.GO_MODULES:
            fixture[f"https://proxy.golang.org/{go_proxy_escape(mod)}/@v/v0.1.0-alpha.2.info"] = (200, json.dumps({"Version": "v0.1.0-alpha.2"}).encode())
        fixture["https://hub.docker.com/v2/repositories/tomlazellegmail/polytransit-registry/tags/0.1.0-alpha.2"] = (200, json.dumps({"digest": "sha256:cd"}).encode())
        code, doc, _ = self.run_with("0.1.0-alpha.2", fixture)
        self.assertEqual(code, 0)
        self.assertEqual(doc["overall"], "pass")
        self.assertEqual(len(doc["results"]), 20 + 1 + 1 + 3 + 1)
        for key in SCHEMA["required"]:
            self.assertIn(key, doc)
        item = SCHEMA["properties"]["results"]["items"]["properties"]
        self.assertIn(doc["overall"], SCHEMA["properties"]["overall"]["enum"])
        for r in doc["results"]:
            self.assertEqual(set(r), set(SCHEMA["properties"]["results"]["items"]["required"]))
            self.assertIn(r["outcome"], item["outcome"]["enum"])
            self.assertIsInstance(r["commands"], list)
            for key in ("ecosystem", "check", "package", "version", "url", "digest", "detail", "log"):
                self.assertIsInstance(r[key], str, key)
        digests = {r["ecosystem"]: r["digest"] for r in doc["results"] if r["ecosystem"] not in ("nuget", "go")}
        self.assertEqual((digests["npm"], digests["pypi"], digests["docker"]), ("sha512-x", "x.whl=sha256:ab", "sha256:cd"))
        self.assertTrue(all(r["digest"] == "" for r in doc["results"] if r["ecosystem"] == "go"))

    def test_a_crashing_check_is_a_failure_not_a_pass(self):
        orig = published.run
        published.run = lambda ctx: (_ for _ in ()).throw(RuntimeError("boom"))
        try:
            code, doc, _ = self.run_with("0.1.0-alpha.2", {})
        finally:
            published.run = orig
        self.assertEqual(code, 1)
        self.assertIn("boom", doc["results"][0]["detail"])

    def test_a_non_json_answer_is_one_failed_result_and_the_other_results_survive(self):
        ids = published.nuget_ids()
        fixture = {f"https://api.nuget.org/v3-flatcontainer/{i.lower()}/0.1.0-alpha.2/{i.lower()}.nuspec": (200, b"<package/>") for i in ids}
        fixture["https://registry.npmjs.org/polytransit/0.1.0-alpha.2"] = (200, b"<html>captive portal</html>")
        code, doc, _ = self.run_with("0.1.0-alpha.2", fixture)
        self.assertEqual(code, 1)
        self.assertEqual(sum(r["outcome"] == "pass" for r in doc["results"] if r["ecosystem"] == "nuget"), 20)
        npm = [r for r in doc["results"] if r["ecosystem"] == "npm"][0]
        self.assertEqual(npm["outcome"], "fail")
        self.assertIn("502", npm["detail"])

    def test_a_bad_version_is_a_usage_error(self):
        self.assertEqual(smoke.main(["latest"]), 2)

    def test_report_with_no_results_is_not_a_pass(self):
        self.assertEqual(report_json("x", Versions.parse("0.1.0-alpha.1"), [])["overall"], "fail")

    def test_markdown_escapes_table_separators(self):
        doc = report_json("0.1.0-alpha.1", Versions.parse("0.1.0-alpha.1"), [Result("npm", "c", "p", "1", "fail", detail="a|b")])
        self.assertNotIn("a|b", report_markdown(doc))



class RegistryImageTests(unittest.TestCase):
    def test_jwt_shape_and_signature(self):
        import base64, hashlib, hmac, json
        from tools.public_smoke.checks import registry_image as ri
        tok = ri.mint_jwt("contracts:read", "smoke")
        h, b, sig = tok.split(".")
        pad = lambda x: x + "=" * (-len(x) % 4)
        claims = json.loads(base64.urlsafe_b64decode(pad(b)))
        self.assertEqual((claims["iss"], claims["aud"], claims["scope"], claims["namespaces"]), (ri.ISSUER, ri.AUDIENCE, "contracts:read", "smoke"))
        self.assertGreater(claims["exp"], 0)
        want = base64.urlsafe_b64encode(hmac.new(ri.KEY.encode(), f"{h}.{b}".encode(), hashlib.sha256).digest()).rstrip(b"=").decode()
        self.assertEqual(sig, want)
        self.assertGreaterEqual(len(ri.KEY.encode()), 32)

    def test_platforms_parsed(self):
        from tools.public_smoke.checks import registry_image as ri
        text = "Manifests:\n  Platform:    linux/amd64\n  Platform:    linux/arm64\n  Platform:    unknown/unknown\n"
        self.assertEqual(ri.parse_platforms(text), {"linux/amd64", "linux/arm64"})

if __name__ == "__main__":
    unittest.main()


class NuGetCheckTests(unittest.TestCase):
    """The README and consumer parts of the NuGet check, with a canned registry and a stubbed `dotnet`."""

    def ctx(self, fixture, runner=None):
        from tools.public_smoke.core import Context
        out = Path(tempfile.mkdtemp())
        c = Context(Versions.parse("0.1.0-alpha.2"), out, fixture)
        if runner:
            c.run = runner
        return c

    def readme_fixture(self, ids, broken=()):
        fx = {}
        for i in ids:
            base = f"https://api.nuget.org/v3-flatcontainer/{i.lower()}/0.1.0-alpha.2"
            fx[f"{base}/{i.lower()}.nuspec"] = (200, b"<package><readme>README.md</readme></package>")
            fx[f"{base}/readme"] = (404, b"") if i in broken else (200, (f"# {i}\n" + "text " * 200).encode())
        return fx

    def test_every_package_page_needs_its_own_readme(self):
        from tools.public_smoke.checks import nuget
        ids = published.nuget_ids()
        results = nuget.check_readmes(self.ctx(self.readme_fixture(ids, broken={"PolyTransit.Client"})))
        failed = [r for r in results if r.outcome == "fail"]
        self.assertEqual([r.package for r in failed], ["PolyTransit.Client"])
        self.assertIn("HTTP 404", failed[0].detail)

    def test_a_readme_that_belongs_to_another_package_fails(self):
        from tools.public_smoke.checks import nuget
        ids = published.nuget_ids()
        fx = self.readme_fixture(ids)
        fx["https://api.nuget.org/v3-flatcontainer/polytransit.admin/0.1.0-alpha.2/readme"] = (200, ("# Something else\n" + "x " * 400).encode())
        failed = [r for r in nuget.check_readmes(self.ctx(fx)) if r.outcome == "fail"]
        self.assertEqual([r.package for r in failed], ["PolyTransit.Admin"])

    def test_the_consumer_builds_from_nuget_org_only_and_a_failed_restore_is_a_failure(self):
        from tools.public_smoke.checks import nuget
        seen = []

        def runner(argv, cwd, name, env=None, timeout=900):
            seen.append((argv, env))
            log = Path(cwd) / "x.log"
            log.write_text("isolation: ok\n" if argv[1].endswith(".dll") else "")
            return (0 if argv[1].endswith(".dll") or argv[1] == "build" else 1), log

        ok = nuget.check_scenario(self.ctx({}, runner), "azure")
        self.assertEqual(ok.outcome, "pass")
        build_argv, build_env = seen[0]
        self.assertIn("-p:Scenario=azure", build_argv)
        self.assertIn("-p:PolyTransitVersion=0.1.0-alpha.2", build_argv)
        self.assertIn("NUGET_PACKAGES", build_env)  # a private cache
        self.assertIn("nuget.org", nuget.NUGET_CONFIG)
        self.assertNotIn("local", nuget.NUGET_CONFIG)

        def failing(argv, cwd, name, env=None, timeout=900):
            log = Path(cwd) / "y.log"
            log.write_text("restore failed")
            return 1, log

        bad = nuget.check_scenario(self.ctx({}, failing), "aws")
        self.assertEqual(bad.outcome, "fail")
        self.assertIn("restore or build", bad.detail)


class NpmCheckTests(unittest.TestCase):
    def test_a_core_only_install_must_have_no_cloud_sdk(self):
        from tools.public_smoke.checks import npm
        with tempfile.TemporaryDirectory() as d:
            nm = Path(d)
            (nm / "polytransit").mkdir()
            self.assertEqual(npm.leaked_cloud_sdks(nm), [])
            (nm / "@azure" / "service-bus").mkdir(parents=True)
            (nm / "@aws-sdk" / "client-sqs").mkdir(parents=True)
            (nm / "@types" / "node").mkdir(parents=True)
            self.assertEqual(npm.leaked_cloud_sdks(nm), ["@aws-sdk/client-sqs", "@azure/service-bus"])

    def test_provenance_needs_a_slsa_attestation_for_the_exact_version(self):
        from tools.public_smoke.checks import npm
        from tools.public_smoke.core import Context
        url = "https://registry.npmjs.org/-/npm/v1/attestations/polytransit@0.1.0-alpha.2"
        good = {url: (200, json.dumps({"attestations": [{"predicateType": "https://slsa.dev/provenance/v1"}]}).encode())}
        none = {url: (200, json.dumps({"attestations": [{"predicateType": "https://github.com/npm/attestation/tree/main/specs/publish/v0.1"}]}).encode())}
        make = lambda fx: Context(Versions.parse("0.1.0-alpha.2"), Path(tempfile.mkdtemp()), fx)
        self.assertEqual(npm.check_provenance(make(good), "0.1.0-alpha.2").outcome, "pass")
        self.assertEqual(npm.check_provenance(make(none), "0.1.0-alpha.2").outcome, "fail")
        self.assertEqual(npm.check_provenance(make({}), "0.1.0-alpha.2").outcome, "fail")


class PyPICheckTests(unittest.TestCase):
    def test_the_probe_output_is_parsed_into_loaded_modules_and_hints(self):
        from tools.public_smoke.checks import pypi
        loaded, hints = pypi.parse_probe("LOADED ['azure']\nHINT polytransit.azure_servicebus True\nNOERROR polytransit.aws_sns_sqs\n")
        self.assertEqual(loaded, ["azure"])
        self.assertEqual(hints, {"polytransit.azure_servicebus": True, "polytransit.aws_sns_sqs": False})
        self.assertEqual(pypi.parse_probe("LOADED []\n")[0], [])


class GoCheckTests(unittest.TestCase):
    MOD = "module x\n\ngo 1.26\n\nrequire (\n\tgithub.com/tomlazelle/PolyTransitProject/go v0.1.0-alpha.2\n\tgithub.com/aws/aws-sdk-go-v2 v1.41.0 // indirect\n)\n"

    def test_parse_mod_finds_requirements_and_replaces(self):
        from tools.public_smoke.checks import go
        requires, replaces = go.parse_mod(self.MOD + "replace github.com/tomlazelle/PolyTransitProject/go => ../\n")
        self.assertIn("github.com/aws/aws-sdk-go-v2", requires)
        self.assertEqual(len(replaces), 1)
        self.assertEqual(go.parse_mod(self.MOD)[1], [])

    def check(self, mods):
        from tools.public_smoke.checks import go
        from tools.public_smoke.core import Context
        fx = {f"https://proxy.golang.org/{go_proxy_escape(m)}/@v/v0.1.0-alpha.2.mod": (200, t.encode()) for m, t in mods.items()}
        return go.check_published_mods(Context(Versions.parse("0.1.0-alpha.2"), Path(tempfile.mkdtemp()), fx))

    def test_a_replace_directive_or_a_cloud_sdk_in_the_core_fails(self):
        from tools.public_smoke.checks import go
        clean = {go.CORE: "module a\n\ngo 1.26\n", go.AZURE: "module b\n\ngo 1.26\nrequire github.com/Azure/azure-sdk-for-go/sdk/azcore v1.0.0\n", go.AWS: "module c\n"}
        self.assertTrue(all(r.outcome == "pass" for r in self.check(clean)))
        with_replace = dict(clean, **{go.AWS: "module c\n\nreplace x => ../\n"})
        self.assertEqual([r.outcome for r in self.check(with_replace)], ["pass", "pass", "fail"])
        cloud_core = dict(clean, **{go.CORE: "module a\nrequire github.com/aws/aws-sdk-go-v2 v1.0.0\n"})
        self.assertEqual(self.check(cloud_core)[0].outcome, "fail")
        self.assertEqual(self.check({})[0].outcome, "fail")

"""Is every artifact of the pinned release actually served by its public registry? (the first, cheapest check)

It derives the package list from the repository (every IsPackable project), so it cannot drift from what a release should publish.
"""
import re
import urllib.parse

from ..core import DOCKER_IMAGE, FAIL, PASS, ROOT, Result, go_proxy_escape

NAME = "published"
GO_MODULES = ["github.com/tomlazelle/PolyTransitProject/go", "github.com/tomlazelle/PolyTransitProject/go/azureservicebus", "github.com/tomlazelle/PolyTransitProject/go/awssnssqs"]


def nuget_ids() -> list[str]:
    ids = []
    for proj in sorted((ROOT / "dotnet" / "src").glob("*/*.csproj")):
        text = re.sub(r"<!--.*?-->", "", proj.read_text(encoding="utf-8-sig"), flags=re.S)  # a commented-out line is not a setting
        if re.search(r"<IsPackable>\s*true\s*</IsPackable>", text):
            ident = re.search(r"<PackageId>\s*([^<\s]+)\s*</PackageId>", text)
            ids.append(ident.group(1) if ident else proj.parent.name)
    return ids


def run(ctx):
    v = ctx.versions
    out = []
    for pid in nuget_ids():
        low = pid.lower()
        url = f"https://api.nuget.org/v3-flatcontainer/{low}/{v.semver.lower()}/{low}.nuspec"
        status, _ = ctx.http(url)
        out.append(Result("nuget", "published", pid, v.semver, PASS if status == 200 else FAIL, f"https://www.nuget.org/packages/{pid}/{v.semver}",
                          detail="" if status == 200 else f"nuget.org does not serve {pid} {v.semver} (HTTP {status} from {url})"))
    status, doc = ctx.http_json(f"https://registry.npmjs.org/polytransit/{v.semver}")
    out.append(Result("npm", "published", "polytransit", v.semver, PASS if status == 200 else FAIL, f"https://www.npmjs.com/package/polytransit/v/{v.semver}",
                      digest=(doc or {}).get("dist", {}).get("integrity", ""), detail="" if status == 200 else f"registry.npmjs.org does not serve polytransit {v.semver} (HTTP {status})"))
    status, doc = ctx.http_json(f"https://pypi.org/pypi/polytransit/{v.pypi}/json")
    files = (doc or {}).get("urls") or []
    sha = ", ".join(f"{f.get('filename', '?')}=sha256:{f.get('digests', {}).get('sha256', '')}" for f in files)
    out.append(Result("pypi", "published", "polytransit", v.pypi, PASS if status == 200 else FAIL, f"https://pypi.org/project/polytransit/{v.pypi}/",
                      digest=sha, detail="" if status == 200 else f"pypi.org does not serve polytransit {v.pypi} (HTTP {status})"))
    for mod in GO_MODULES:
        url = f"https://proxy.golang.org/{go_proxy_escape(mod)}/@v/{v.go}.info"
        # the proxy knows a nested module by its path (.../go/azureservicebus); the git tag go/azureservicebus/v... is the proxy's business. No digest: .info carries only the version.
        status, doc = ctx.http_json(url)
        out.append(Result("go", "published", mod, v.go, PASS if status == 200 else FAIL, f"https://pkg.go.dev/{mod}@{v.go}",
                          detail="" if status == 200 else f"proxy.golang.org does not serve {mod}@{v.go} (HTTP {status})"))
    url = f"https://hub.docker.com/v2/repositories/{DOCKER_IMAGE}/tags/{urllib.parse.quote(v.semver)}"
    status, doc = ctx.http_json(url)
    out.append(Result("docker", "published", f"{DOCKER_IMAGE}:{v.semver}", v.semver, PASS if status == 200 else FAIL, f"https://hub.docker.com/r/{DOCKER_IMAGE}/tags",
                      digest=(doc or {}).get("digest", ""), detail="" if status == 200 else f"Docker Hub has no tag {v.semver} for {DOCKER_IMAGE} (HTTP {status})"))
    return out

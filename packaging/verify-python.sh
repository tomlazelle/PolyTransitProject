#!/usr/bin/env bash
# PT-906: build the Python distribution, install ONLY the wheel into an empty virtualenv, and check the public API, metadata and entry point.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
work="${VERIFY_WORK:-$root/artifacts}/python-verify"
rm -rf "$work" && mkdir -p "$work"
python3 -m venv "$work/build-env"
"$work/build-env/bin/pip" install --quiet build
"$work/build-env/bin/python" -m build "$root/python" --outdir "$work/dist"
ls "$work/dist"

python3 -m venv "$work/clean-env"
"$work/clean-env/bin/pip" install --quiet "$work"/dist/*.whl   # the wheel only: no source tree on the path, so a missing module or dependency fails here
cd "$work"   # not the repository, so nothing can be imported from source
expected="$(grep -oP '(?<=^version = ")[^"]+' "$root/python/pyproject.toml")"
"$work/clean-env/bin/python" -I - "$expected" <<'PY'
import importlib.metadata as md, sys
import polytransit
expected = sys.argv[1]
assert polytransit.__version__ == expected, f"__version__ {polytransit.__version__} != pyproject {expected}"
assert md.version("polytransit") == expected, "installed metadata version differs"
meta = md.metadata("polytransit")
assert meta["License-Expression"] == "Apache-2.0" or "Apache" in (meta.get("License") or ""), "license metadata missing"
missing = [n for n in polytransit.__all__ if not hasattr(polytransit, n)]
assert not missing, f"__all__ names that do not exist: {missing}"
# The documented entry points and the optional extras' absence must not break import.
from polytransit import Messaging, ContractIdentity, InMemoryInboxStore
from polytransit.admin import main as admin_main
assert callable(admin_main)
# The clean environment has none of the optional extras (asyncpg, opentelemetry): reaching this line proves the package imports without them.
print("python package ok:", polytransit.__version__, "exports:", len(polytransit.__all__))
PY
"$work/clean-env/bin/polytransit-admin" --help > /dev/null && echo "polytransit-admin entry point ok"

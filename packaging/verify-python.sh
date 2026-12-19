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
# The clean environment has none of the optional extras (asyncpg, opentelemetry, azure, aws): reaching this line proves the package imports without them.
assert not any(m == "azure" or m.startswith("azure.") for m in sys.modules), "import polytransit must not load the Azure SDK"
try:
    import polytransit.azure_servicebus  # noqa: F401
except ImportError as ex:
    assert "polytransit[azure]" in str(ex), f"the missing-extra error must name the extra: {ex}"
else:
    raise SystemExit("polytransit.azure_servicebus imported without the azure extra")
assert not any(m in ("aioboto3", "aiobotocore", "boto3", "botocore") for m in sys.modules), "import polytransit must not load the AWS SDK"
try:
    import polytransit.aws_sns_sqs  # noqa: F401
except ImportError as ex:
    assert "polytransit[aws]" in str(ex), f"the missing-extra error must name the extra: {ex}"
else:
    raise SystemExit("polytransit.aws_sns_sqs imported without the aws extra")
print("python package ok:", polytransit.__version__, "exports:", len(polytransit.__all__))
PY
# With the extra the Azure transport imports and declares only what it supports (PT-930).
python3 -m venv "$work/azure-env"
"$work/azure-env/bin/pip" install --quiet "$(ls "$work"/dist/*.whl)[azure]"
"$work/azure-env/bin/python" -I - <<'PY'
from polytransit import TransportCapabilities
from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport
t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="Endpoint=sb://x;SharedAccessKeyName=k;SharedAccessKey=v"))
assert t.provider == "azure-service-bus" and TransportCapabilities.EVENTS in t.capabilities and TransportCapabilities.COMMANDS in t.capabilities and TransportCapabilities.REQUEST_REPLY in t.capabilities and TransportCapabilities.NOTIFICATIONS not in t.capabilities
print("python azure extra ok")
PY
# With the extra the AWS transport imports and declares only what it supports (PT-940).
python3 -m venv "$work/aws-env"
"$work/aws-env/bin/pip" install --quiet "$(ls "$work"/dist/*.whl)[aws]"
"$work/aws-env/bin/python" -I - <<'PY'
from polytransit import TransportCapabilities
from polytransit.aws_sns_sqs import AwsSnsSqsOptions, AwsSnsSqsTransport
t = AwsSnsSqsTransport("app", AwsSnsSqsOptions(region="eu-west-1"))
assert t.provider == "aws-sns-sqs" and TransportCapabilities.EVENTS in t.capabilities and TransportCapabilities.COMMANDS in t.capabilities and TransportCapabilities.REQUEST_REPLY in t.capabilities and TransportCapabilities.NOTIFICATIONS not in t.capabilities
print("python aws extra ok")
PY
"$work/clean-env/bin/polytransit-admin" --help > /dev/null && echo "polytransit-admin entry point ok"

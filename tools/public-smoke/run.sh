#!/usr/bin/env bash
# Public-feed smoke for one released version. Local only, never CI. usage: bash tools/public-smoke/run.sh <version> [check ...]
set -euo pipefail
cd "$(dirname "$0")/../.."
exec python3 -I -m tools.public_smoke.run "$@"

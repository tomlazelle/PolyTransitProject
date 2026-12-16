#!/usr/bin/env bash
# Deletes everything azure-up.sh created (the resource group with its namespace and budget) and the GitHub secret that held the connection string.
# Safe to run twice. Needs `az login` and `gh auth login`.
set -euo pipefail

group="${RESOURCE_GROUP:-polytransit-live}"
repo="${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}"

if [ "$(az group exists -n "$group")" = "true" ]; then
  echo "Deleting resource group $group (waits until it is gone)"
  az group delete -n "$group" --yes
fi
if gh secret list --env live-cloud --repo "$repo" | grep -q "^POLYTRANSIT_ASB_CONNECTION_STRING"; then   # only an absent secret is fine: any other failure stops the script
  gh secret delete POLYTRANSIT_ASB_CONNECTION_STRING --env live-cloud --repo "$repo"
fi
if [ "$(az group exists -n "$group")" = "true" ]; then echo "::error::resource group $group still exists" >&2; exit 1; fi
echo "Azure live-cloud resources removed."

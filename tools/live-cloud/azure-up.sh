#!/usr/bin/env bash
# Creates the disposable Azure Service Bus namespace the live-cloud workflow tests against (docs/live-cloud.md) and stores its connection string
# as the secret POLYTRANSIT_ASB_CONNECTION_STRING of the GitHub environment live-cloud. Needs `az login` and `gh auth login`.
# The namespace is Standard tier (about $0.0134 an hour while it exists); everything lives in one resource group, so azure-down.sh removes it all.
#
#   BUDGET_EMAIL=you@example.com tools/live-cloud/azure-up.sh
#
# Optional: LOCATION (default eastus; Standard costs the same in every region), RESOURCE_GROUP (default polytransit-live), BUDGET_AMOUNT (default 25 USD a month),
# GITHUB_REPOSITORY (default: the repository of the current directory).
set -euo pipefail

: "${BUDGET_EMAIL:?set BUDGET_EMAIL to the address that receives the budget alerts}"
location="${LOCATION:-eastus}"
group="${RESOURCE_GROUP:-polytransit-live}"
amount="${BUDGET_AMOUNT:-25}"
repo="${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}"
subscription="$(az account show --query id -o tsv)"
# Refuse early: an environment that does not exist (or has no required reviewers) must be created by hand first, see "Opting in" in docs/live-cloud.md.
gh api "repos/$repo/environments/live-cloud" --jq .name >/dev/null || { echo "The GitHub environment live-cloud does not exist in $repo: create it first (docs/live-cloud.md, Opting in)." >&2; exit 1; }
start="$(date -u +%Y-%m-01T00:00:00Z)"; end="$(date -u -d '+1 year' +%Y-%m-01T00:00:00Z)"   # before anything billable is created (GNU date)
namespace="ptlive$(openssl rand -hex 4)"

echo "Subscription $(az account show --query name -o tsv); resource group $group in $location; namespace $namespace"
az provider register --namespace Microsoft.ServiceBus --wait >/dev/null
az group create -n "$group" -l "$location" -o none
az servicebus namespace create -g "$group" -n "$namespace" -l "$location" --sku Standard -o none
az servicebus namespace authorization-rule create -g "$group" --namespace-name "$namespace" -n pt-smoke-manage --rights Manage Send Listen -o none

# The monthly budget belongs to the resource group, so deleting the group deletes it too.
az rest --method put -o none \
  --url "https://management.azure.com/subscriptions/$subscription/resourceGroups/$group/providers/Microsoft.Consumption/budgets/pt-live-monthly?api-version=2023-05-01" \
  --body "{\"properties\":{\"category\":\"Cost\",\"amount\":$amount,\"timeGrain\":\"Monthly\",\"timePeriod\":{\"startDate\":\"$start\",\"endDate\":\"$end\"},\"notifications\":{\"half\":{\"enabled\":true,\"operator\":\"GreaterThan\",\"threshold\":50,\"contactEmails\":[\"$BUDGET_EMAIL\"],\"thresholdType\":\"Actual\"},\"full\":{\"enabled\":true,\"operator\":\"GreaterThan\",\"threshold\":100,\"contactEmails\":[\"$BUDGET_EMAIL\"],\"thresholdType\":\"Actual\"}}}}"

# The connection string goes straight into the secret; it is never printed.
az servicebus namespace authorization-rule keys list -g "$group" --namespace-name "$namespace" -n pt-smoke-manage --query primaryConnectionString -o tsv \
  | tr -d '\n' | gh secret set POLYTRANSIT_ASB_CONNECTION_STRING --env live-cloud --repo "$repo"
echo "Ready: namespace $namespace, secret stored in the live-cloud environment of $repo. Run Actions -> Live cloud smoke, then tools/live-cloud/azure-down.sh."

#!/usr/bin/env bash
# Removes everything aws-up.sh created, and any ptsmoke- queue or topic a run left behind, plus the GitHub environment variables. Safe to run twice.
# The OIDC provider is deleted only when aws-up.sh created it (it carries the tag polytransit-live=1).
set -euo pipefail

repo="${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}"
# The region aws-up.sh used is stored as a variable; never guess it, or leftovers in another region would be missed.
region="${AWS_REGION:-$(gh variable get AWS_REGION --env live-cloud --repo "$repo" 2>/dev/null || true)}"
[ -n "$region" ] || { echo "Set AWS_REGION to the region aws-up.sh used." >&2; exit 1; }
account="$(aws sts get-caller-identity --query Account --output text)"
role="polytransit-live-smoke"
provider="arn:aws:iam::$account:oidc-provider/token.actions.githubusercontent.com"
export AWS_DEFAULT_REGION="$region"

for url in $(aws sqs list-queues --queue-name-prefix ptsmoke- --query 'QueueUrls[]' --output text); do
  [ "$url" = "None" ] || aws sqs delete-queue --queue-url "$url"
done
for arn in $(aws sns list-topics --query "Topics[?contains(TopicArn, ':ptsmoke-')].TopicArn" --output text); do
  [ "$arn" = "None" ] || aws sns delete-topic --topic-arn "$arn"
done
if aws iam get-role --role-name "$role" >/dev/null 2>&1; then
  aws iam delete-role-policy --role-name "$role" --policy-name ptsmoke 2>/dev/null || true
  aws iam delete-role --role-name "$role"
fi
if aws iam get-open-id-connect-provider --open-id-connect-provider-arn "$provider" --query 'Tags[?Key==`polytransit-live`].Value' --output text 2>/dev/null | grep -q 1; then
  aws iam delete-open-id-connect-provider --open-id-connect-provider-arn "$provider"
fi
if aws budgets describe-budget --account-id "$account" --budget-name pt-live-monthly >/dev/null 2>&1; then
  aws budgets delete-budget --account-id "$account" --budget-name pt-live-monthly
fi
for v in POLYTRANSIT_AWS_ROLE_ARN AWS_REGION; do
  if gh variable list --env live-cloud --repo "$repo" | grep -q "^$v"; then gh variable delete "$v" --env live-cloud --repo "$repo"; fi
done
echo "AWS live-cloud resources removed."

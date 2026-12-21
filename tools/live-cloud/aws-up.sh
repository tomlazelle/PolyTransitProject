#!/usr/bin/env bash
# Creates what the live-cloud workflow needs in a DISPOSABLE AWS account (docs/live-cloud.md): GitHub's OIDC identity provider, a role the live-cloud
# environment can assume with the least-privilege policy (queues and topics prefixed ptsmoke- only), and a monthly budget. It then sets the variables
# POLYTRANSIT_AWS_ROLE_ARN and AWS_REGION on the GitHub environment live-cloud. No long-lived keys exist anywhere. Needs a signed-in `aws` CLI (administrator
# of that disposable account) and `gh auth login`.
#
#   BUDGET_EMAIL=you@example.com tools/live-cloud/aws-up.sh
#
# Optional: AWS_REGION (default us-east-1), BUDGET_AMOUNT (default 25 USD a month), GITHUB_REPOSITORY (default: the repository of the current directory).
set -euo pipefail

: "${BUDGET_EMAIL:?set BUDGET_EMAIL to the address that receives the budget alerts}"
region="${AWS_REGION:-us-east-1}"
amount="${BUDGET_AMOUNT:-25}"
repo="${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}"
account="$(aws sts get-caller-identity --query Account --output text)"
# Refuse early: an environment that does not exist (or has no required reviewers) must be created by hand first, see "Opting in" in docs/live-cloud.md.
gh api "repos/$repo/environments/live-cloud" --jq .name >/dev/null || { echo "The GitHub environment live-cloud does not exist in $repo: create it first (docs/live-cloud.md, Opting in)." >&2; exit 1; }
role="polytransit-live-smoke"
provider="arn:aws:iam::$account:oidc-provider/token.actions.githubusercontent.com"
# The "sub" claim GitHub puts in the token. Repositories can use immutable identifiers (repo:<owner>@<id>/<name>@<id>) instead of repo:<owner>/<name>;
# ask the repository which prefix it uses, or the role would trust a subject that never arrives (AssumeRoleWithWebIdentity: Not authorized).
subject_prefix="$(gh api "repos/$repo/actions/oidc/customization/sub" --jq '.sub_claim_prefix // empty' 2>/dev/null || true)"
subject_prefix="${subject_prefix:-repo:$repo}"
echo "Account $account, region $region, role $role, repository $repo, token subject $subject_prefix:environment:live-cloud"

if ! aws iam get-open-id-connect-provider --open-id-connect-provider-arn "$provider" >/dev/null 2>&1; then
  aws iam create-open-id-connect-provider --url https://token.actions.githubusercontent.com --client-id-list sts.amazonaws.com \
    --tags Key=polytransit-live,Value=1 >/dev/null   # AWS validates GitHub's certificate chain itself; no thumbprint is needed
fi

trust="$(cat <<JSON
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"$provider"},"Action":"sts:AssumeRoleWithWebIdentity",
 "Condition":{"StringEquals":{"token.actions.githubusercontent.com:aud":"sts.amazonaws.com","token.actions.githubusercontent.com:sub":"$subject_prefix:environment:live-cloud"}}}]}
JSON
)"
if aws iam get-role --role-name "$role" >/dev/null 2>&1; then
  aws iam update-assume-role-policy --role-name "$role" --policy-document "$trust"
else
  aws iam create-role --role-name "$role" --assume-role-policy-document "$trust" --max-session-duration 3600 --tags Key=polytransit-live,Value=1 >/dev/null
fi
policy="$(cat <<JSON
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["sqs:CreateQueue","sqs:TagQueue","sqs:DeleteQueue","sqs:GetQueueUrl","sqs:GetQueueAttributes","sqs:SetQueueAttributes","sqs:SendMessage","sqs:ReceiveMessage","sqs:DeleteMessage","sqs:ChangeMessageVisibility","sqs:ListQueues"],"Resource":"arn:aws:sqs:$region:$account:ptsmoke-*"},
 {"Effect":"Allow","Action":["sns:CreateTopic","sns:DeleteTopic","sns:GetTopicAttributes","sns:Subscribe","sns:Unsubscribe","sns:ListSubscriptionsByTopic","sns:Publish"],"Resource":"arn:aws:sns:$region:$account:ptsmoke-*"},
 {"Effect":"Allow","Action":["sns:ListTopics","sqs:ListQueues"],"Resource":"*"}]}
JSON
)"
aws iam put-role-policy --role-name "$role" --policy-name ptsmoke --policy-document "$policy"

budget="$(cat <<JSON
{"BudgetName":"pt-live-monthly","BudgetLimit":{"Amount":"$amount","Unit":"USD"},"TimeUnit":"MONTHLY","BudgetType":"COST"}
JSON
)"
notifications="$(cat <<JSON
[{"Notification":{"NotificationType":"ACTUAL","ComparisonOperator":"GREATER_THAN","Threshold":50,"ThresholdType":"PERCENTAGE"},"Subscribers":[{"SubscriptionType":"EMAIL","Address":"$BUDGET_EMAIL"}]},
 {"Notification":{"NotificationType":"ACTUAL","ComparisonOperator":"GREATER_THAN","Threshold":100,"ThresholdType":"PERCENTAGE"},"Subscribers":[{"SubscriptionType":"EMAIL","Address":"$BUDGET_EMAIL"}]}]
JSON
)"
aws budgets describe-budget --account-id "$account" --budget-name pt-live-monthly >/dev/null 2>&1 \
  || aws budgets create-budget --account-id "$account" --budget "$budget" --notifications-with-subscribers "$notifications"

arn="arn:aws:iam::$account:role/$role"
gh variable set POLYTRANSIT_AWS_ROLE_ARN --env live-cloud --repo "$repo" --body "$arn"
gh variable set AWS_REGION --env live-cloud --repo "$repo" --body "$region"
echo "Ready: $arn. Run Actions -> Live cloud smoke, then tools/live-cloud/aws-down.sh."

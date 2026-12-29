#!/usr/bin/env bash
# Delete everything the POC created (bucket contents, stack, ECR repo).
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/_outputs.sh
[[ -n "$BUCKET" && "$BUCKET" != "None" ]] && aws s3 rm "s3://$BUCKET" --recursive --region "$REGION" --only-show-errors
aws cloudformation delete-stack --region "$REGION" --stack-name "$STACK"
aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name "$STACK"
aws ecr delete-repository --region "$REGION" --repository-name "$STACK" --force >/dev/null || true
echo "Deleted $STACK"

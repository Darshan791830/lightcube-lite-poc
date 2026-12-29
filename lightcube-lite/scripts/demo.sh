#!/usr/bin/env bash
# Generate the lane scenario (3 customers with 100/50/150 files + 60 API pushes + 1 bad file),
# drop it in S3, then follow the logs. Ctrl+C stops following; the jobs keep running.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/_outputs.sh
rm -rf samples/inbox samples/api
python3 -m app.main samples --out samples --rows "${ROWS:-400}" --bad-file
aws s3 cp --recursive samples/ "s3://$BUCKET/" --region "$REGION" --only-show-errors --exclude ".keep"
echo "Uploaded. Watch tasks here: $(out ClusterConsoleUrl)"
echo "Following logs (the leader task prints the report when the queue drains)..."
aws logs tail "$LOGS" --region "$REGION" --follow --since 1m --format short

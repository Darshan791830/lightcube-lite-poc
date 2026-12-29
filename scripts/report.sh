#!/usr/bin/env bash
# Print the report again at any time: runs a one-off Fargate task with the "report" command.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/_outputs.sh
TASK=$(aws ecs run-task --region "$REGION" --cluster "$CLUSTER" --launch-type FARGATE \
  --task-definition "$(out WorkerTaskDef)" \
  --network-configuration "awsvpcConfiguration={subnets=[$(out Subnets)],securityGroups=[$(out TaskSecurityGroup)],assignPublicIp=${ASSIGN_PUBLIC_IP:-ENABLED}}" \
  --overrides '{"containerOverrides":[{"name":"worker","command":["report"]}]}' \
  --query 'tasks[0].taskArn' --output text)
echo "Report task $TASK started, waiting for it to finish (~1 min)..."
aws ecs wait tasks-stopped --region "$REGION" --cluster "$CLUSTER" --tasks "$TASK"
aws logs get-log-events --region "$REGION" --log-group-name "$LOGS" \
  --log-stream-name "worker/worker/${TASK##*/}" --query 'events[].message' --output text | tr '\t' '\n'

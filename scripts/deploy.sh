#!/usr/bin/env bash
# Build the image, push it to ECR, and deploy the CloudFormation stack.
# Needs: AWS CLI v2 (logged in), Docker with buildx.
# Optional env: AWS_REGION, STACK, VPC_ID, SUBNET_IDS (comma list), ARCH (X86_64|ARM64),
#               LANES_PER_TASK (4), MAX_TASKS (5), SIMULATE_MS_PER_ROW (5), ASSIGN_PUBLIC_IP
set -euo pipefail
cd "$(dirname "$0")/.."

REGION="${AWS_REGION:-$(aws configure get region || echo us-west-2)}"
STACK="${STACK:-lightcube-poc}"
ARCH="${ARCH:-X86_64}"
LANES_PER_TASK="${LANES_PER_TASK:-4}"
MAX_TASKS="${MAX_TASKS:-5}"
SIMULATE_MS_PER_ROW="${SIMULATE_MS_PER_ROW:-5}"
ASSIGN_PUBLIC_IP="${ASSIGN_PUBLIC_IP:-ENABLED}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
REPO="$STACK"
TAG="$(date +%Y%m%d%H%M%S)"
IMAGE="$ACCOUNT.dkr.ecr.$REGION.amazonaws.com/$REPO:$TAG"
[[ "$ARCH" == "ARM64" ]] && PLATFORM=linux/arm64 || PLATFORM=linux/amd64

if [[ -z "${VPC_ID:-}" ]]; then
  VPC_ID="$(aws ec2 describe-vpcs --region "$REGION" --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)"
  [[ "$VPC_ID" == "None" ]] && { echo "No default VPC. Set VPC_ID and SUBNET_IDS."; exit 1; }
fi
if [[ -z "${SUBNET_IDS:-}" ]]; then
  SUBNET_IDS="$(aws ec2 describe-subnets --region "$REGION" --filters Name=vpc-id,Values="$VPC_ID" Name=default-for-az,Values=true \
               --query 'Subnets[].SubnetId' --output text | tr '\t' ',')"
fi
echo "Region=$REGION Stack=$STACK VPC=$VPC_ID Subnets=$SUBNET_IDS Arch=$ARCH"

aws ecr describe-repositories --region "$REGION" --repository-names "$REPO" >/dev/null 2>&1 \
  || aws ecr create-repository --region "$REGION" --repository-name "$REPO" --image-scanning-configuration scanOnPush=true >/dev/null
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$ACCOUNT.dkr.ecr.$REGION.amazonaws.com"
docker buildx build --platform "$PLATFORM" -t "$IMAGE" --push .

aws cloudformation deploy --region "$REGION" --stack-name "$STACK" \
  --template-file infra/lightcube-poc.yaml --capabilities CAPABILITY_IAM \
  --parameter-overrides VpcId="$VPC_ID" SubnetIds="$SUBNET_IDS" ImageUri="$IMAGE" \
      CpuArchitecture="$ARCH" LanesPerTask="$LANES_PER_TASK" MaxTasks="$MAX_TASKS" SimulateMsPerRow="$SIMULATE_MS_PER_ROW" \
      AssignPublicIp="$ASSIGN_PUBLIC_IP"

aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query 'Stacks[0].Outputs[].[OutputKey,OutputValue]' --output table

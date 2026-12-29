# shellcheck shell=bash disable=SC2034
# shared helper: load stack outputs into shell variables
REGION="${AWS_REGION:-$(aws configure get region || echo us-west-2)}"
STACK="${STACK:-lightcube-poc}"
out() { aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
          --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }
BUCKET="$(out BucketName)"; CLUSTER="$(out ClusterName)"; LOGS="$(out LogGroupName)"

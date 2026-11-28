# source scripts/env-aws.sh
# 本物の AWS に向ける。エミュレータ用の変数を外し、リージョンは PROBE_REGION で変えられる（既定は東京）。
unset AWS_ENDPOINT_URL AWS_CONFIG_FILE AWS_SHARED_CREDENTIALS_FILE AWS_CA_BUNDLE
export AWS_REGION="${PROBE_REGION:-ap-northeast-1}"   # 本物側のリージョン（既定は東京）
export AWS_DEFAULT_REGION="$AWS_REGION"
export TARGET=aws
aws sts get-caller-identity

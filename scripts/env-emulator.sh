# source scripts/env-emulator.sh
# AWS Emulator（127.0.0.1:9297）に向ける。本物の認証情報を指す変数は外す。
PORT="${EMULATOR_PORT:-9297}"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE
export AWS_ENDPOINT_URL="https://127.0.0.1:${PORT}"
export AWS_CONFIG_FILE="$HOME/.aws/emulator/${PORT}/config"
export AWS_SHARED_CREDENTIALS_FILE="$HOME/.aws/emulator/${PORT}/emulator_credentials"
export AWS_CA_BUNDLE="$HOME/.aws/emulator/${PORT}/ca.pem"
export AWS_REGION=us-east-1
export AWS_DEFAULT_REGION=us-east-1
export TARGET=emulator
curl -s --cacert "$AWS_CA_BUNDLE" "${AWS_ENDPOINT_URL}/__admin/health" && echo

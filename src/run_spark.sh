#!/usr/bin/env bash
# Lance un script PySpark en lui passant explicitement la config S3 (SeaweedFS Onyxia).
# Usage : ./src/run_spark.sh src/silver/clean_silver.py
set -euo pipefail
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-$(aws configure get aws_access_key_id)}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-$(aws configure get aws_secret_access_key)}"
export AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-$(aws configure get aws_session_token)}"
EP="$AWS_S3_ENDPOINT"; [[ "$EP" != http* ]] && EP="https://$EP"
export PYTHONUNBUFFERED=1
spark-submit \
  --conf spark.hadoop.fs.s3a.endpoint="$EP" \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider \
  --conf spark.hadoop.fs.s3a.access.key="$AWS_ACCESS_KEY_ID" \
  --conf spark.hadoop.fs.s3a.secret.key="$AWS_SECRET_ACCESS_KEY" \
  --conf spark.hadoop.fs.s3a.session.token="$AWS_SESSION_TOKEN" \
  --conf spark.hadoop.fs.s3a.attempts.maximum=3 \
  --conf spark.hadoop.fs.s3a.retry.limit=3 \
  "$@" 2>&1 | grep -v -E "WARN|SLF4J|log4j|setLogLevel|incubator|pandas|require_minimum"

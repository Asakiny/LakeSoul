# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
#
# Shared settings. Source it; every value can be overridden from the caller.

export LSB_ROOT="${LSB_ROOT:-/opt/lsbench}"
export LSB_RESULTS="${LSB_RESULTS:-$LSB_ROOT/results}"

# Object store shared by every lakehouse format.
export AWS_ENDPOINT="${AWS_ENDPOINT:-http://127.0.0.1:9000}"
export AWS_ENDPOINT_URL="$AWS_ENDPOINT"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-lsbench}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-lsbench123}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_DEFAULT_REGION="$AWS_REGION"
export AWS_ALLOW_HTTP=true
export AWS_BUCKET="${AWS_BUCKET:-lsbench}"

# LakeSoul metadata.
export LAKESOUL_PG_URL="${LAKESOUL_PG_URL:-jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified}"
export LAKESOUL_PG_USERNAME="${LAKESOUL_PG_USERNAME:-lakesoul_test}"
export LAKESOUL_PG_PASSWORD="${LAKESOUL_PG_PASSWORD:-lakesoul_test}"
export LAKESOUL_WAREHOUSE="${LAKESOUL_WAREHOUSE:-s3://$AWS_BUCKET/lakesoul}"
export LAKESOUL_BIN="${LAKESOUL_BIN:-$LSB_ROOT/lakesoul/app/lakesoul}"
export LAKESOUL_PORT="${LAKESOUL_PORT:-6543}"

# Resource budget given to whichever engine is under test.
export LSB_CPUS="${LSB_CPUS:-$(nproc)}"
export LSB_MEM_GB="${LSB_MEM_GB:-8}"

export JAVA_HOME="${LSB_JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export PATH="$JAVA_HOME/bin:$PATH"

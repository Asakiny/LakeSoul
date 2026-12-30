#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
#
# Appends the benchmark block to fe.conf and be.conf once. The FE heap and the
# BE limit together stay near the budget the other engines get.
set -euo pipefail
D="${1:?doris root}"
MARK="# lsbench"

if ! grep -q "$MARK" "$D/fe/conf/fe.conf"; then
    cat >>"$D/fe/conf/fe.conf" <<EOF
$MARK
priority_networks = 127.0.0.1/32
JAVA_HOME = $JAVA_HOME
JAVA_OPTS_FOR_JDK_17 = "-Xmx2048m -Xms1024m -XX:+UseG1GC -Djavax.security.auth.useSubjectCredsOnly=false --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
EOF
fi
if ! grep -q "$MARK" "$D/be/conf/be.conf"; then
    cat >>"$D/be/conf/be.conf" <<EOF
$MARK
priority_networks = 127.0.0.1/32
JAVA_HOME = $JAVA_HOME
mem_limit = ${LSB_MEM_GB}G
EOF
fi
mkdir -p "$D/fe/doris-meta" "$D/be/storage"

#!/usr/bin/env bash
# Create the Kafka SCRAM account and ACLs the gateway uses.
#
# The gateway is the only component that holds broker credentials; agents never
# see them. This script prepares a broker that already has SASL_SSL and an
# authorizer enabled (see your Kafka distribution's documentation for the
# server-side settings).
#
# Usage:
#   BOOTSTRAP=broker.example.internal:9092 \
#   KAFKA_BIN=/opt/kafka/bin \
#   ./setup-scram-acl.sh
#
# Environment:
#   BOOTSTRAP      broker bootstrap address (required)
#   KAFKA_BIN      directory with kafka-configs.sh / kafka-acls.sh
#   GATEWAY_USER   SASL user for the gateway (default ai-bus-gateway)
#   GATEWAY_PASS   SASL password (required; pass it through the environment,
#                  never as an argument and never commit it)
#   TOPIC          topic the gateway uses (default ai.bus.v1)
#   GROUP_PREFIX   consumer group prefix (default ai-bus-)
#   COMMAND_CONFIG extra kafka-configs flags, e.g. "--bootstrap-server ... --command-config admin.properties"
#
# The script only adds permissions; it never deletes anything.

set -euo pipefail

bootstrap="${BOOTSTRAP:?set BOOTSTRAP}"
kafka_bin="${KAFKA_BIN:-/opt/kafka/bin}"
gateway_user="${GATEWAY_USER:-ai-bus-gateway}"
gateway_pass="${GATEWAY_PASS:?set GATEWAY_PASS (do not pass it on the command line)}"
topic="${TOPIC:-ai.bus.v1}"
group_prefix="${GROUP_PREFIX:-ai-bus-}"

configs="${kafka_bin}/kafka-configs.sh"
acls="${kafka_bin}/kafka-acls.sh"
for tool in "${configs}" "${acls}"; do
  [[ -x "${tool}" ]] || { echo "missing ${tool}" >&2; exit 1; }
done

echo "==> SCRAM credential for ${gateway_user}"
"${configs}" --bootstrap-server "${bootstrap}" \
  --alter --add-config "SCRAM-SHA-512=[password=${gateway_pass}]" \
  --entity-type users --entity-name "${gateway_user}"

echo "==> topic write and describe for ${gateway_user}"
"${acls}" --bootstrap-server "${bootstrap}" \
  --add --allow-principal "User:${gateway_user}" \
  --operation Write --operation Describe --topic "${topic}"

echo "==> topic read for ${gateway_user}"
"${acls}" --bootstrap-server "${bootstrap}" \
  --add --allow-principal "User:${gateway_user}" \
  --operation Read --operation Describe --topic "${topic}"

echo "==> consumer group read/commit for the per-endpoint groups"
"${acls}" --bootstrap-server "${bootstrap}" \
  --add --allow-principal "User:${gateway_user}" \
  --operation Read --operation Describe \
  --group "${group_prefix}" --resource-pattern-type prefixed

echo "==> cluster describe (needed for metadata)"
"${acls}" --bootstrap-server "${bootstrap}" \
  --add --allow-principal "User:${gateway_user}" \
  --operation Describe --cluster

cat <<EOF

done.

Verify:
  ${acls} --bootstrap-server ${bootstrap} --list --principal "User:${gateway_user}"

Rotate the password later with:
  ${configs} --bootstrap-server ${bootstrap} \\
    --alter --add-config "SCRAM-SHA-512=[password=NEW]" \\
    --entity-type users --entity-name ${gateway_user}
and restart the gateway with the new --kafka-password-file value.
EOF

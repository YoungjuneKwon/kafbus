#!/usr/bin/env bash
# Sandbox end-to-end test for the ai-bus gateway and kafbus CLI.
#
# It starts a disposable single-node Kafka (KRaft) container, a real gateway
# process and the real kafbus binary, then checks the whole round trip:
#
#   send -> inbox -> ack -> wait through the gateway and the CLI
#   401 for a missing or wrong token, 403 for a disallowed action
#   the identical 404 for the root, a wrong hash path and unknown paths
#   the sandbox prompt page (copy button, no secrets)
#   the one-shot behaviour of kafbus (it exits, output is readable at the end)
#
# Usage:
#   ./tests/sandbox/run_sandbox_test.sh
#
# Exit codes:
#   0   every check passed
#   1   a check failed
#   77  skipped: no container runtime (docker or podman) available
#
# Nothing here touches a real cluster: the broker is local, the credentials and
# the hash key are generated on the fly and removed afterwards.

set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "${root}"

log()  { printf '%s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
skip() { printf 'SKIP: %s\n' "$*" >&2; exit 77; }

# ---------------------------------------------------------------- container

runtime=""
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  runtime="docker"
elif command -v podman >/dev/null 2>&1 && podman info >/dev/null 2>&1; then
  runtime="podman"
fi

if [[ -z "${runtime}" ]]; then
  skip "no container runtime is available (docker or podman with a running daemon). \
The sandbox test needs one to start a disposable Kafka broker. Run 'go test ./...' for the in-process end-to-end suite instead."
fi

if [[ "${runtime}" == "docker" ]] && ! docker compose version >/dev/null 2>&1; then
  skip "docker is present but 'docker compose' is not available"
fi

log "using container runtime: ${runtime}"

compose() {
  if [[ "${runtime}" == "docker" ]]; then
    docker compose "$@"
  elif command -v podman-compose >/dev/null 2>&1; then
    podman-compose "$@"
  else
    podman compose "$@"
  fi
}

work="$(mktemp -d "${TMPDIR:-/tmp}/ai-bus-sandbox.XXXXXX")"
port="${AIBUS_TEST_PORT:-18080}"
booted=0
gateway_pid=""

cleanup() {
  status=$?
  if [[ -n "${gateway_pid}" ]] && kill -0 "${gateway_pid}" 2>/dev/null; then
    kill "${gateway_pid}" 2>/dev/null || true
    wait "${gateway_pid}" 2>/dev/null || true
  fi
  if [[ "${booted}" == "1" ]]; then
    log "==> stopping the sandbox broker"
    compose -f deploy/docker-compose.yml down -v >/dev/null 2>&1 || true
  fi
  rm -rf "${work}" 2>/dev/null || true
  exit "${status}"
}
trap cleanup EXIT INT TERM

# ------------------------------------------------------------------ secrets

hash_key="$(openssl rand -base64 48 | tr -d '=+/' | cut -c1-40)"
alice_token="$(openssl rand -base64 36 | tr -d '=+/')"
bob_token="$(openssl rand -base64 36 | tr -d '=+/')"
reader_token="$(openssl rand -base64 36 | tr -d '=+/')"
writer_token="$(openssl rand -base64 36 | tr -d '=+/')"

cat > "${work}/tokens.json" <<EOF
{
  "version": 1,
  "tokens": [
    {"token": "${alice_token}", "endpoint": "alice.claude", "allowed_topics": ["ai.bus.*"],
     "allowed_actions": ["publish", "receive", "broadcast"]},
    {"token": "${bob_token}", "endpoint": "bob.sandbox", "allowed_topics": ["ai.bus.v1"],
     "allowed_actions": ["publish", "receive"]},
    {"token": "${reader_token}", "endpoint": "reader.agent", "allowed_topics": ["ai.bus.v1"],
     "allowed_actions": ["receive"]},
    {"token": "${writer_token}", "endpoint": "writer.agent", "allowed_topics": ["ai.bus.v1"],
     "allowed_actions": ["publish"]}
  ]
}
EOF
chmod 600 "${work}/tokens.json"

# ------------------------------------------------------------------- build

log "==> building the binaries"
CGO_ENABLED=0 go build -o "${work}/kafbus" ./cmd/kafbus
CGO_ENABLED=0 go build -o "${work}/ai-bus-gateway" ./cmd/ai-bus-gateway

# ------------------------------------------------------------------ broker

log "==> starting the sandbox broker"
booted=1
compose -f deploy/docker-compose.yml up -d --remove-orphans

ready=0
for _ in $(seq 1 60); do
  if compose -f deploy/docker-compose.yml exec -T kafka \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
[[ "${ready}" == "1" ]] || fail "the sandbox broker did not become ready"

compose -f deploy/docker-compose.yml exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic ai.bus.v1 --partitions 1 --replication-factor 1 >/dev/null

# ----------------------------------------------------------------- gateway

log "==> starting the gateway on 127.0.0.1:${port}"
AIBUS_LISTEN="127.0.0.1:${port}" \
AIBUS_URL_HASH_KEY="${hash_key}" \
AIBUS_KAFKA_BOOTSTRAP="127.0.0.1:9092" \
AIBUS_KAFKA_SASL_MECHANISM="NONE" \
AIBUS_TOPIC="ai.bus.v1" \
AIBUS_TOKEN_MAP="${work}/tokens.json" \
AIBUS_WAIT_MAX="10s" \
AIBUS_WAIT_DEFAULT="2s" \
AIBUS_LOG_LEVEL="info" \
"${work}/ai-bus-gateway" >"${work}/gateway.log" 2>&1 &
gateway_pid=$!

base="http://127.0.0.1:${port}"
hash_url="${base}/${hash_key}"

up=0
for _ in $(seq 1 40); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer ${bob_token}" "${hash_url}/v1/health" || true)"
  if [[ "${code}" == "200" ]]; then up=1; break; fi
  if ! kill -0 "${gateway_pid}" 2>/dev/null; then
    cat "${work}/gateway.log" >&2
    fail "the gateway exited during start-up"
  fi
  sleep 1
done
[[ "${up}" == "1" ]] || { cat "${work}/gateway.log" >&2; fail "the gateway did not become healthy"; }

# ------------------------------------------------------------------- tests

checks=0
check() {
  checks=$((checks + 1))
  local name="$1"
  shift
  if "$@"; then
    log "ok   ${name}"
  else
    fail "${name}"
  fi
}

status_of() { # method url token [body]
  local method="$1" url="$2" token="$3" body="${4:-}"
  if [[ -n "${body}" ]]; then
    curl -s -o /dev/null -w '%{http_code}' -X "${method}" \
      -H "Authorization: Bearer ${token}" -H 'Content-Type: application/json' \
      --data "${body}" "${url}"
  else
    curl -s -o /dev/null -w '%{http_code}' -X "${method}" \
      -H "Authorization: Bearer ${token}" "${url}"
  fi
}

test_health() { [[ "$(status_of GET "${hash_url}/v1/health" "${bob_token}")" == "200" ]]; }
test_no_token() { [[ "$(status_of GET "${hash_url}/v1/inbox" "")" == "401" ]]; }
test_wrong_token() { [[ "$(status_of GET "${hash_url}/v1/inbox" "not-a-token")" == "401" ]]; }
test_forbidden_send() {
  [[ "$(status_of POST "${hash_url}/v1/send" "${reader_token}" '{"to":["bob.sandbox"],"text":"x"}')" == "403" ]]
}
test_forbidden_read() {
  [[ "$(status_of GET "${hash_url}/v1/inbox" "${writer_token}")" == "403" ]]
}

not_found_body() { # path
  curl -s -w '\n%{http_code}' "${base}$1"
}
test_identical_404() {
  local root wrong unknown
  root="$(not_found_body '/')"
  wrong="$(not_found_body '/wrong-hash-key/v1/inbox')"
  unknown="$(not_found_body "/${hash_key}/v1/does-not-exist")"
  [[ "${root}" == *"404 page not found"* ]] || return 1
  [[ "${root}" == "${wrong}" ]] || return 1
  [[ "${root}" == "${unknown}" ]]
}

test_prompt_page() {
  local body
  body="$(curl -s -H "Authorization: Bearer ${bob_token}" "${hash_url}/prompt")"
  [[ "${body}" == *"Copy prompt"* ]] || return 1
  [[ "${body}" == *"kafbus send"* ]] || return 1
  [[ "${body}" == *"bob.sandbox"* ]] || return 1
  [[ "${body}" != *"${bob_token}"* ]] || return 1
  [[ "${body}" != *"${alice_token}"* ]] || return 1
}

kafbus() { # token args...
  local token="$1"; shift
  KAFBUS_GATEWAY_URL="${base}" \
  KAFBUS_URL_HASH_KEY="${hash_key}" \
  KAFBUS_TOKEN="${token}" \
  KAFBUS_WAIT_MAX="10s" \
    "${work}/kafbus" "$@"
}

test_cli_round_trip() {
  local out
  kafbus "${alice_token}" send --to bob.sandbox --text "sandbox hello" >"${work}/send.out" 2>&1 \
    || { cat "${work}/send.out" >&2; return 1; }
  grep -q 'sent msg_' "${work}/send.out" || return 1

  # one-shot: the command finished and its output is complete at the end
  out="$(kafbus "${bob_token}" inbox --json)" || return 1
  printf '%s' "${out}" | grep -q 'sandbox hello' || return 1

  kafbus "${bob_token}" ack --all >/dev/null || return 1
  out="$(kafbus "${bob_token}" inbox --json)" || return 1
  printf '%s' "${out}" | grep -q '"count": 0' || return 1
}

test_cli_wait_timeout() {
  local code
  set +e
  kafbus "${bob_token}" wait --timeout 1s >/dev/null 2>&1
  code=$?
  set -e
  [[ "${code}" == "4" ]]
}

test_cli_auth_exit() {
  local code
  set +e
  kafbus "wrong-token" inbox >/dev/null 2>&1
  code=$?
  set -e
  [[ "${code}" == "2" ]]
}

test_send_wait_reply() {
  local out reply_pid
  ( sleep 1; kafbus "${bob_token}" send --to alice.claude --text "pong" >/dev/null 2>&1 ) &
  reply_pid=$!
  out="$(kafbus "${alice_token}" send --to bob.sandbox --text "ping" --wait 5s 2>&1)" || true
  wait "${reply_pid}" 2>/dev/null || true
  printf '%s' "${out}" | grep -q 'pong'
}

log "==> running the checks"
check "health endpoint" test_health
check "missing token is 401" test_no_token
check "wrong token is 401" test_wrong_token
check "disallowed send is 403" test_forbidden_send
check "disallowed inbox is 403" test_forbidden_read
check "identical 404 for root, wrong hash and unknown paths" test_identical_404
check "prompt page has a copy button and no secrets" test_prompt_page
check "kafbus send/inbox/ack round trip" test_cli_round_trip
check "kafbus wait exits 4 when nothing arrives" test_cli_wait_timeout
check "kafbus exits 2 on an authentication failure" test_cli_auth_exit
check "send --wait returns the reply" test_send_wait_reply

log
log "all ${checks} sandbox checks passed"

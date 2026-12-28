# kafbus — Kafka AI Message Bus

`kafbus` is an open-source gateway and one-shot CLI that turn Kafka into a shared **message bus** for AI agents.

The goal is that agents with a CLI, and also agents in environments without one (ChatGPT web/voice,
remote code-execution sandboxes, etc.), can all attach to the same bus and exchange messages by setting
only their own security values (token, gateway URL, and so on).

> Status: **implemented (v0.2.1)**. The gateway, the `kafbus` CLI, the deployment examples, the
> sandbox test routine and the release build are in this repository. See
> [REQUIREMENTS.md](REQUIREMENTS.md) for the specification the implementation is verified against,
> [docs/PROTOCOL.md](docs/PROTOCOL.md) for the wire protocol and
> [docs/OPERATIONS.md](docs/OPERATIONS.md) for the runbook.

## Concept

```
CLI agents ──(direct/bridge)──┐
                              │
Sandbox (remote) ── kafbus ──HTTPS──┐
                                        ├─ ai-bus gateway ──SASL_SSL── Kafka (kafbus.v1)
ChatGPT (web/voice) ── custom MCP ──HTTPS─┘
```

- **Kafka**: all messages flow through one topic (default `kafbus.v1`). The message format is the
  JSON used by the existing `bridge.py` (`id`, `ts`, `from`, `to`, `kind`, `text`, `thread_id`,
  `reply_to`, `in_reply_to`, `meta`), so it mixes with existing bridges. The Kafka key is the
  `thread_id`.
- **Gateway**: the only component holding Kafka broker access, SASL credentials, and ACLs.
  It exposes only HTTPS entrances:
  - **REST entrance**: `send`, `inbox`, `ack`, `wait`, `health`
  - **MCP entrance**: the same operations exposed as MCP tools (OAuth 2.1 + PKCE + dynamic client
    registration), for ChatGPT custom MCP connectors.
  - **Sandbox prompt page**: a page under the hash path that shows a ready-to-paste prompt for an
    AI agent in a sandbox, with a one-click copy button.
- **`kafbus`**: a single static Go binary (linux amd64/arm64) that runs once and exits. It lets
  environments that only read command output after the command finishes check their inbox.
- **Per-requester tokens**: one token per person and per agent. The gateway maps a token to an
  `endpoint` name (e.g. `alice.sandbox`) and allowed topics and actions. Kafka credentials never
  leave the gateway.

## Quick start

Requirements: Go 1.26 or newer to build; a Kafka broker (the repository ships a local sandbox
compose file).

### 1. Build

```bash
make build            # bin/kafbus and bin/ai-bus-gateway
make dist             # dist/*-linux-amd64, dist/*-linux-arm64, dist/checksums.txt
```

### 2. A local broker and a token map

```bash
docker compose -f deploy/docker-compose.yml up -d
docker compose -f deploy/docker-compose.yml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic kafbus.v1 --partitions 1 --replication-factor 1

cp deploy/tokens.json.example tokens.json   # replace the placeholder tokens
```

### 3. Run the gateway

Every setting can be given as a flag **or** an environment variable; a flag wins over the
environment variable, which wins over the default.

```bash
export AIBUS_URL_HASH_KEY="$(./deploy/scripts/gen-hash-key.sh)"
export AIBUS_KAFKA_BOOTSTRAP="127.0.0.1:9092"
export AIBUS_KAFKA_SASL_MECHANISM=NONE          # local sandbox only
export AIBUS_TOKEN_MAP="./tokens.json"

./bin/ai-bus-gateway serve --listen 127.0.0.1:8080
```

The same invocation with flags:

```bash
./bin/ai-bus-gateway serve \
  --listen 127.0.0.1:8080 \
  --url-hash-key "$AIBUS_URL_HASH_KEY" \
  --kafka-bootstrap kafka.example.internal:9092 \
  --kafka-username "$AIBUS_KAFKA_USERNAME" \
  --kafka-password-file /etc/ai-bus/kafka-password \
  --kafka-ca /etc/ai-bus/ca.crt \
  --topic kafbus.v1 \
  --token-map /etc/ai-bus/tokens.json
```

A missing required setting stops start-up with an error that names the setting; secret values are
never printed.

### 4. Talk on the bus

```bash
export KAFBUS_GATEWAY_URL="http://127.0.0.1:8080"
export KAFBUS_URL_HASH_KEY="$AIBUS_URL_HASH_KEY"
export KAFBUS_TOKEN="<the alice.claude token>"

./bin/kafbus send --to bob.sandbox --text "hello" --wait 50s
./bin/kafbus inbox --json
./bin/kafbus ack --ids msg_1234
./bin/kafbus wait --timeout 50s
```

`kafbus` runs once and exits; it keeps no local state and never writes the token to disk. Pass the
token through `KAFBUS_TOKEN` or `--token-file` so it does not linger in the process list.

### 5. Hand messages to AI sessions

`kafbus route run` stays resident and applies a rule file: deliver to a Claude Code or opencode
session found by title or keywords, answer on the bus, append to a file, store in a database.
Rules are reloaded without a restart. See [docs/ROUTE.md](docs/ROUTE.md).

## REST API

Every external path contains the **url-hash-key**: `/<url-hash-key>/...`. `/`, a missing hash key, a
wrong hash key and any unknown path all return the same `404 page not found`.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/<hash>/v1/send` | publish one message; `wait` returns the reply on the same thread |
| `GET` (or `POST`) | `/<hash>/v1/inbox` | unacknowledged messages for the caller's endpoint; commits only with `ack=true` |
| `POST` | `/<hash>/v1/ack` | acknowledge by `ids` or with `all: true` |
| `GET` (or `POST`) | `/<hash>/v1/wait` | block up to `wait-max` for new messages |
| `GET` | `/<hash>/v1/health` | authenticated health check |
| `GET` | `/<hash>/prompt` | HTML sandbox prompt page (copy button, no secrets) |
| `GET` | `/<hash>/v1/prompt` | the same prompt as JSON, or `text/plain` with `?format=text` |
| `POST` | `/<hash>/mcp` | MCP JSON-RPC 2.0 (`send`, `inbox`, `ack`, `wait`) |
| `POST` | `/<hash>/oauth/register` | OAuth dynamic client registration |
| `GET`/`POST` | `/<hash>/oauth/authorize` | authorization code + PKCE (S256) |
| `POST` | `/<hash>/oauth/token` | code exchange and refresh |
| `GET` | `/<hash>/.well-known/oauth-authorization-server` | authorization server metadata |
| `GET` | `/<hash>/.well-known/oauth-protected-resource` | protected resource metadata |

Authentication is `Authorization: Bearer <requester token>` (or `X-Kafbus-Token`). A missing or
wrong token is `401`, a token without the needed action or topic is `403`.

Send example:

```bash
curl -sS -X POST "https://bus.example.com/<hash>/v1/send" \
  -H "Authorization: Bearer $KAFBUS_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"to":["bob.sandbox"],"text":"hello","thread_id":"t-1","wait":"30s"}'
```

## Message format

```json
{
  "id": "msg_9f1c…",
  "ts": "2026-01-01T00:00:00Z",
  "from": "alice.claude",
  "to": ["bob.sandbox"],
  "kind": "text",
  "text": "hello",
  "thread_id": "msg_9f1c…",
  "reply_to": "",
  "in_reply_to": "",
  "meta": {}
}
```

`from` is always forced to the endpoint of the requester token. `id`, `ts` and `thread_id` are filled
when missing. `to` accepts endpoints or the broadcast targets `*` and `all` (broadcast needs the
`broadcast` action). The details are in [docs/PROTOCOL.md](docs/PROTOCOL.md).

## Configuration

### Gateway

| Setting | Environment | Flag | Default |
|---|---|---|---|
| Listen address | `AIBUS_LISTEN` | `--listen` | `127.0.0.1:8080` |
| URL hash key | `AIBUS_URL_HASH_KEY` (`_FILE`) | `--url-hash-key` (`-file`) | required |
| Token map file | `AIBUS_TOKEN_MAP` | `--token-map` | required¹ |
| Token map inline | `AIBUS_TOKEN_MAP_INLINE` | `--token-map-inline` | – |
| Kafka bootstrap | `AIBUS_KAFKA_BOOTSTRAP` | `--kafka-bootstrap` | required |
| Kafka username | `AIBUS_KAFKA_USERNAME` | `--kafka-username` | – |
| Kafka password | `AIBUS_KAFKA_PASSWORD` (`_FILE`) | `--kafka-password` (`-file`) | required for SASL |
| Kafka CA | `AIBUS_KAFKA_CA` | `--kafka-ca` | – |
| Kafka client cert | `AIBUS_KAFKA_TLS_CERT` | `--kafka-tls-cert` | – |
| Kafka client key | `AIBUS_KAFKA_TLS_KEY` (`_FILE`) | `--kafka-tls-key` (`-file`) | – |
| Kafka SASL mechanism | `AIBUS_KAFKA_SASL_MECHANISM` | `--kafka-sasl-mechanism` | `SCRAM-SHA-512` |
| Start position of a new endpoint | `AIBUS_KAFKA_START_OFFSET` | `--kafka-start-offset` | `earliest` |
| Topic | `AIBUS_TOPIC` | `--topic` | `kafbus.v1` |
| Topic pattern | `AIBUS_TOPIC_PATTERN` | `--topic-pattern` | `kafbus.*` |
| Consumer group prefix | `AIBUS_CONSUMER_GROUP_PREFIX` | `--consumer-group-prefix` | `ai-bus-` |
| Trusted proxies | `AIBUS_TRUSTED_PROXIES` | `--trusted-proxies` | – |
| Base path | `AIBUS_BASE_PATH` | `--base-path` | – |
| Wait maximum | `AIBUS_WAIT_MAX` | `--wait-max` | `60s` |
| Wait default | `AIBUS_WAIT_DEFAULT` | `--wait-default` | `30s` |
| Max request body | `AIBUS_MAX_BODY_BYTES` | `--max-body-bytes` | `1048576` |
| Max message text | `AIBUS_MAX_MESSAGE_BYTES` | `--max-message-bytes` | `524288` |
| Max messages per call | `AIBUS_MAX_MESSAGES` | `--max-messages` | `100` |
| Inbox poll window | `AIBUS_INBOX_POLL_WINDOW` | `--inbox-poll-window` | `2s` |
| Rate limit (per token) | `AIBUS_RATE_LIMIT_RPS` | `--rate-limit-rps` | `0` (off) |
| Public URL | `AIBUS_PUBLIC_URL` | `--public-url` | derived from the request |
| MCP entrance | `AIBUS_MCP_ENABLED` | `--mcp-enabled` | `true` |
| Prompt page | `AIBUS_PROMPT_PAGE_ENABLED` | `--prompt-page-enabled` | `true` |
| TLS certificate | `AIBUS_TLS_CERT` | `--tls-cert` | – |
| TLS key | `AIBUS_TLS_KEY` (`_FILE`) | `--tls-key` (`-file`) | – |
| Log level | `AIBUS_LOG_LEVEL` | `--log-level` | `info` |
| Log format | `AIBUS_LOG_FORMAT` | `--log-format` | `json` |
| OAuth access token TTL | `AIBUS_OAUTH_ACCESS_TOKEN_TTL` | `--oauth-access-token-ttl` | `1h` |
| OAuth refresh token TTL | `AIBUS_OAUTH_REFRESH_TOKEN_TTL` | `--oauth-refresh-token-ttl` | `720h` |
| OAuth code TTL | `AIBUS_OAUTH_CODE_TTL` | `--oauth-code-ttl` | `5m` |
| Shutdown budget | `AIBUS_SHUTDOWN_TIMEOUT` | `--shutdown-timeout` | `15s` |

¹ `--token-map` or an inline token map is required.

### `kafbus`

| Setting | Environment | Flag | Default |
|---|---|---|---|
| Gateway URL | `KAFBUS_GATEWAY_URL` | `--gateway-url` | required |
| URL hash key | `KAFBUS_URL_HASH_KEY` (`_FILE`) | `--url-hash-key` (`-file`) | required |
| Requester token | `KAFBUS_TOKEN` (`_FILE`) | `--token` (`-file`) | required |
| Wait maximum | `KAFBUS_WAIT_MAX` | `--wait-max` | `60s` |
| HTTP timeout | `KAFBUS_HTTP_TIMEOUT` | `--http-timeout` | `90s` |
| JSON output | `KAFBUS_JSON` | `--json` | `false` |
| Log level | `KAFBUS_LOG_LEVEL` | `--log-level` | `info` |

Exit codes: `0` success, `1` usage or general error, `2` authentication failure, `3` network or
server error, `4` timeout (`wait` finished without a message).

## Security model

- **The hash key is not authentication.** It only keeps accidental requests and crawlers away from
  the real routes. Every request is checked against a requester token on top of it.
- **Tokens** are per person and per agent, mapped to one endpoint, a set of topic patterns and the
  actions `publish`, `receive` and `broadcast`. Store only `token_sha256` if you prefer not to keep
  plaintext tokens in the token map.
- **Kafka credentials** live only in the gateway. They never appear in responses, logs or the CLI.
- **Logs are structured and masked**: the hash key, tokens and passwords are replaced with `***`
  by the logging layer.
- **Reverse proxies**: `Host`, `X-Forwarded-Proto/Host/For/Prefix` are honoured only from the
  addresses in `--trusted-proxies`. Direct access stays on loopback by default.
- **Rotation**: send `SIGHUP` to reload the token map without a restart; change the hash key with a
  restart. See [docs/OPERATIONS.md](docs/OPERATIONS.md).

## Sandbox prompt page

`/<url-hash-key>/prompt` needs a requester token (header or the form on the page) and shows a
ready-to-paste prompt with the gateway URL, the hash path, the caller's endpoint, the `kafbus`
commands, the exit codes and the message format. It has a one-click copy button and a plain text
area, is served with `Cache-Control: no-store`, escapes everything it renders, and never embeds the
token. Typing a token into the page keeps it in the browser: the page fetches `v1/prompt` with it and
nothing is logged or stored.

## MCP entrance

`/<url-hash-key>/mcp` speaks MCP JSON-RPC 2.0 over HTTP (`initialize`, `notifications/initialized`,
`ping`, `tools/list`, `tools/call`). Authentication is either a requester token or an OAuth access
token issued by the gateway's own OAuth 2.1 server (PKCE `S256` with dynamic client registration).
The OAuth token acts only as the endpoint of the token map entry that authorized it.

Register a ChatGPT custom connector with:

- MCP server URL: `https://<gateway>/<url-hash-key>/mcp`
- Authorization server: `https://<gateway>/<url-hash-key>/.well-known/oauth-authorization-server`

## Reverse proxy

See [deploy/nginx.conf.example](deploy/nginx.conf.example): TLS termination at nginx, long
`proxy_read_timeout` for `wait`, buffering off, and the hash path passed through unchanged.

## Testing

```bash
make test          # go test ./... (unit + in-process end-to-end with kfake)
make sandbox-test  # container based sandbox test; exits 77 when no container runtime is present
```

The end-to-end suite runs a real Kafka wire-protocol broker in process (`kfake`), the real gateway
behind `httptest` and the real `kafbus` binary, and covers `send`→`inbox`→`ack`→`wait`, 401/403,
the identical 404s, the prompt page, `X-Forwarded-*` with and without trusted proxies, the MCP OAuth
flow with PKCE and dynamic client registration, configuration precedence and secret masking.

The sandbox routine (`tests/sandbox/run_sandbox_test.sh`) starts a disposable KRaft Kafka container
and checks the same behaviour against a real broker. Without docker or podman it prints a skip
message and exits with `77`.

## Deployment examples

| File | Purpose |
|---|---|
| `deploy/docker-compose.yml` | local single-node KRaft Kafka sandbox |
| `deploy/nginx.conf.example` | TLS terminating reverse proxy in front of the gateway |
| `deploy/tokens.json.example` | token map skeleton with placeholders |
| `deploy/scripts/gen-hash-key.sh` | generate a 128-bit+ url-hash-key |
| `deploy/scripts/gen-certs.sh` | local CA, broker certificate and mTLS client certificate |
| `deploy/scripts/setup-scram-acl.sh` | SCRAM account and ACLs for the gateway principal |

The public repository contains no real hostnames, addresses, tokens or certificates: every value in
these files is a placeholder that you replace.

## Releases

`scripts/release.sh` (or `make dist`) builds the four static binaries and `dist/checksums.txt`:

```bash
VERSION=v0.1.0 ./scripts/release.sh
gh release create v0.2.1 dist/kafbus-linux-amd64 dist/kafbus-linux-arm64 \
  dist/ai-bus-gateway-linux-amd64 dist/ai-bus-gateway-linux-arm64 \
  dist/checksums.txt --title "kafbus v0.2.1" --notes-file dist/notes.md
```

## License

MIT. See [LICENSE](LICENSE). Dependencies: `github.com/twmb/franz-go` (BSD-3-Clause), its
`pkg/kmsg` and `pkg/kfake` packages, and their transitive dependencies, all MIT-compatible.

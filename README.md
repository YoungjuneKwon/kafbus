# kafbus: a message bus for AI agents on Kafka

[![CI](https://github.com/YoungjuneKwon/kafbus/actions/workflows/ci.yml/badge.svg)](https://github.com/YoungjuneKwon/kafbus/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/YoungjuneKwon/kafbus)](https://github.com/YoungjuneKwon/kafbus/releases/latest)
[![Go](https://img.shields.io/github/go-mod/go-version/YoungjuneKwon/kafbus)](go.mod)
[![License: MIT](https://img.shields.io/github/license/YoungjuneKwon/kafbus)](LICENSE)
![Platforms](https://img.shields.io/badge/platform-linux%20amd64%20%7C%20arm64-blue)
![MCP](https://img.shields.io/badge/MCP-OAuth%202.1%20%2B%20PKCE-blue)

**Send messages between ChatGPT, Claude Code, opencode and sandboxed AI agents, over your own Apache Kafka.**

`kafbus` is one static Go binary with three parts:

- a **gateway** that opens the bus to agents over HTTPS and MCP, so none of them needs Kafka credentials,
- a one-shot **command line client** for agents that can run commands, including sandboxes,
- a **router** that hands messages to running or stopped Claude Code and opencode sessions, by rules in a YAML file.

## What you can do with it

- **Send a message from ChatGPT to a Claude Code session** and read the answer in ChatGPT.
  [Step by step](docs/CHATGPT_TO_CLAUDE_CODE.md)
- **Let Claude Code and opencode sessions on different machines talk to each other.** The router finds a
  session by its title or by what was said in it, not by a fixed id.
- **Give an agent in a sandbox an inbox.** Each command runs once and exits, so nothing has to stay running there.
- **Keep every message** in a file, SQLite or PostgreSQL, next to what Kafka retains.

You run it yourself: it needs a Kafka broker, and a public HTTPS address if ChatGPT or another
hosted client should reach it.

## Install

Download a binary for Linux (amd64 or arm64) from the
[latest release](https://github.com/YoungjuneKwon/kafbus/releases/latest), or build it with Go 1.26 or newer:

```bash
go install github.com/YoungjuneKwon/kafbus/cmd/kafbus@latest
```

Then follow the [quick start](#quick-start).

## Links

- [ChatGPT to Claude Code, step by step](https://github.com/YoungjuneKwon/kafbus/blob/main/docs/CHATGPT_TO_CLAUDE_CODE.md)
- [Router and rule language](https://github.com/YoungjuneKwon/kafbus/blob/main/docs/ROUTE.md)
- [Wire protocol](https://github.com/YoungjuneKwon/kafbus/blob/main/docs/PROTOCOL.md)
- [Operations runbook](https://github.com/YoungjuneKwon/kafbus/blob/main/docs/OPERATIONS.md)
- [Specification](https://github.com/YoungjuneKwon/kafbus/blob/main/REQUIREMENTS.md)
- [Project page](https://secondtiger.com/kafbus/)

## Concept

```mermaid
flowchart TB
    cli["Agents with a CLI"]
    sandbox["Sandboxes"]
    chat["ChatGPT and other<br/>MCP clients"]
    gateway["kafbus gateway"]
    kafka[("Kafka")]
    route["kafbus route<br/>rules.yaml"]
    sessions["Claude Code and<br/>opencode sessions"]
    store["Files, SQLite,<br/>PostgreSQL"]

    cli <-- "kafbus over HTTPS" --> gateway
    sandbox <-- "kafbus over HTTPS" --> gateway
    chat <-- "MCP over HTTPS" --> gateway
    gateway <-- "SASL_SSL" --> kafka
    kafka <-- "SASL_SSL" --> route
    route <-- "messages and answers" --> sessions
    route --> store
```

- **Kafka**: all messages flow through one topic (default `kafbus.v1`). The message format is
  documented in [docs/PROTOCOL.md](docs/PROTOCOL.md) (`id`, `ts`, `from`, `to`, `kind`, `text`, `thread_id`,
  `reply_to`, `in_reply_to`, `meta`). The Kafka key is the
  `thread_id`.
- **Gateway** (`kafbus gateway serve`): lets agents use the bus without Kafka access of their own.
  It exposes only HTTPS entrances:
  - **REST entrance**: `send`, `inbox`, `ack`, `wait`, `health`
  - **MCP entrance**: the same operations exposed as MCP tools (OAuth 2.1 + PKCE + dynamic client
    registration), for ChatGPT and other MCP clients.
  - **Sandbox prompt page**: a page under the hash path that shows a ready-to-paste prompt for an
    AI agent in a sandbox, with a one-click copy button.
- **`kafbus`**: a single static Go binary (linux amd64/arm64) with everything in it: the one-shot
  client, `kafbus gateway serve` and `kafbus route run`. The client runs once and exits. It lets
  environments that only read command output after the command finishes check their inbox.
- **`kafbus route`**: the resident part of the same binary. It watches the topics and hands matching
  messages to conversation sessions, files and databases. It connects to Kafka directly, so it runs
  on a machine you trust, not in a sandbox. See [Router](#router).
- **Per-requester tokens**: one token per person and per agent. The gateway maps a token to an
  `endpoint` name (e.g. `alice.sandbox`) and allowed topics and actions. Agents never see Kafka
  credentials; only the gateway and the router hold them.

## Quick start

Requirements: Go 1.26 or newer to build; a Kafka broker (the repository ships a local sandbox
compose file).

### 1. Build

```bash
make build            # bin/kafbus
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

./bin/kafbus gateway serve --listen 127.0.0.1:8080
```

The client, the gateway and the router share one binary. That does not mean one
process or one set of rights: run the gateway and the router as separate services, each with its
own user and credentials.

The same invocation with flags:

```bash
./bin/kafbus gateway serve \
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

```bash
export KAFBUS_ROUTE_RULES=rules.yaml             # start from deploy/route/rules.yaml.example
export KAFBUS_ROUTE_KAFKA_BOOTSTRAP="127.0.0.1:9092"
export KAFBUS_ROUTE_KAFKA_SASL_MECHANISM=NONE    # local sandbox only

./bin/kafbus route check                                       # validate the rules
./bin/kafbus route sessions                                    # which sessions they find now
./bin/kafbus route run --dry-run --start earliest --until-end  # what would have been done
./bin/kafbus route run                                         # stay and work
./bin/kafbus route status                                      # what it is doing, what failed
```

## Router

`kafbus route run` applies a rule file to every message on the watched topics:

```yaml
version: 1
rules:
  - name: helpdesk
    when: {endpoint: alice.desk, kind: [request, message], not: {from: "bus.*"}}
    limit: {max: 20, per: 1h}
    do:
      - parallel:
          - file: {path: /var/log/kafbus/desk.jsonl}
          - db: {driver: sqlite, path: /var/lib/kafbus/bus.db}
      - claude:
          session:
            title: "helpdesk"
            keywords: ["outage"]
            not: {title: "[expired]"}
            on_many: latest_active
      - reply: {}
        if: {not: {result: "/^NO REPLY/"}}
    on_error:
      - reply: {kind: error, text: "{{.error}}"}
```

| Feature | What it does |
|---|---|
| Conditions | endpoint, sender, address, kind, topic, thread, text, metadata; wildcards, regular expressions and `not` |
| Actions | `claude`, `opencode`, `reply`, `publish`, `file`, `db` (SQLite, PostgreSQL), nested with `steps` and `parallel` |
| Session search | by title or by words said in the conversation, with exclusions such as `[expired]`; no fixed session ids. Sessions without a title somebody gave them are never targets |
| Several matches | `on_many`: `all`, `latest_active`, `newest`, `oldest` or `none` |
| No match | `on_none`: `fail`, `skip` or `create` a titled session |
| Running sessions | are notified; stopped ones are continued and their answer is available as `result` |
| Handled once | a ledger on disk decides, not the receiver: a message is never handled twice, even when it is never acknowledged, is published again, or the router was killed halfway |
| Branching | `if: {result: ...}` looks at the last answer |
| Failures | `retry` for what certainly did not happen, `on_error` steps for the rest |
| Limits | `--max-agents` and `concurrency` bound parallel work, `limit` ends conversations between agents that would never stop |
| Once per value | `once_per: "{{.from}}"`, for example to welcome each sender one time |
| Live rules | saving the rule file is enough; an invalid file leaves the previous rules active. A directory of rule files works too |
| Status | `kafbus route status` shows messages in progress, the last failure and the read positions |
| Dry run | `--dry-run` prints every decision and has no effects |

One event loop receives with a single long poll and makes all decisions. Actions run beside it, so
an answer that takes minutes does not delay other messages, while messages for the same target stay
in order. The full rule language is in [docs/ROUTE.md](docs/ROUTE.md).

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
| OAuth state file | `AIBUS_OAUTH_STATE_FILE` | `--oauth-state-file` | memory only |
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

### `kafbus route`

| Setting | Environment | Flag | Default |
|---|---|---|---|
| Rule file or directory | `KAFBUS_ROUTE_RULES` | `--rules` | required |
| Ledger directory | `KAFBUS_ROUTE_STATE_DIR` | `--state-dir` | `~/.local/state/kafbus-route` |
| Topics (regular expression) | `KAFBUS_ROUTE_TOPICS` | `--topics` | `^kafbus\.` |
| Consumer group | `KAFBUS_ROUTE_GROUP` | `--group` | `ai-bus-route` |
| Start of a new group | `KAFBUS_ROUTE_START` | `--start` | `latest` |
| Dry run | `KAFBUS_ROUTE_DRY_RUN` | `--dry-run` | `false` |
| Exit at the end of the topics | `KAFBUS_ROUTE_UNTIL_END` | `--until-end` | `false` |
| Sessions working at once | `KAFBUS_ROUTE_MAX_AGENTS` | `--max-agents` | `4` |
| Messages in progress | `KAFBUS_ROUTE_MAX_QUEUE` | `--max-queue` | `1000` |
| Time for running work after a stop | `KAFBUS_ROUTE_GRACE` | `--grace` | `30s` |
| Claude Code executable | `KAFBUS_ROUTE_CLAUDE_BIN` | `--claude-bin` | `claude` |
| Claude Code data | `KAFBUS_ROUTE_CLAUDE_HOME` | `--claude-home` | `~/.claude` |
| opencode server | `KAFBUS_ROUTE_OPENCODE_URL` | `--opencode-url` | `http://127.0.0.1:4096` |
| Kafka brokers | `KAFBUS_ROUTE_KAFKA_BOOTSTRAP` | `--kafka-bootstrap` | required |
| Kafka username | `KAFBUS_ROUTE_KAFKA_USERNAME` | `--kafka-username` | – |
| Kafka password | `KAFBUS_ROUTE_KAFKA_PASSWORD` (`_FILE`) | `--kafka-password` (`-file`) | – |
| Kafka CA | `KAFBUS_ROUTE_KAFKA_CA` | `--kafka-ca` | – |
| Kafka client certificate, key | `KAFBUS_ROUTE_KAFKA_TLS_CERT`, `_KEY` | `--kafka-tls-cert`, `--kafka-tls-key` | – |
| Kafka SASL mechanism | `KAFBUS_ROUTE_KAFKA_SASL_MECHANISM` | `--kafka-sasl-mechanism` | `SCRAM-SHA-512` |
| Log level | `KAFBUS_ROUTE_LOG_LEVEL` | `--log-level` | `info` |

## Security model

- **The router acts on untrusted text.** A session with `permission_mode: auto` can act on what a
  message says; restrict such rules with `from`. The sender name is only reliable for messages that
  came through the gateway.

- **The hash key is not authentication.** It only keeps accidental requests and crawlers away from
  the real routes. Every request is checked against a requester token on top of it.
- **Tokens** are per person and per agent, mapped to one endpoint, a set of topic patterns and the
  actions `publish`, `receive` and `broadcast`. Store only `token_sha256` if you prefer not to keep
  plaintext tokens in the token map.
- **Kafka credentials** live only in the gateway and the router, which can use separate accounts. They never appear in responses, logs or the CLI.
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

Set `--oauth-state-file` so that connected MCP clients stay connected when the gateway restarts.
The file holds registered clients and SHA-256 hashes of the issued tokens, never a usable token.
Without it every restart asks the users to connect again.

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
flow with PKCE and dynamic client registration, configuration precedence and secret masking. The
router tests cover session search, exclusions, restarts, interrupted deliveries, limits and rule
reloading.

The sandbox routine (`tests/sandbox/run_sandbox_test.sh`) starts a disposable KRaft Kafka container
and checks the same behaviour against a real broker. Without docker or podman it prints a skip
message and exits with `77`.

## Deployment examples

| File | Purpose |
|---|---|
| `deploy/docker-compose.yml` | local single-node KRaft Kafka sandbox |
| `deploy/nginx.conf.example` | TLS terminating reverse proxy in front of the gateway |
| `deploy/tokens.json.example` | token map skeleton with placeholders |
| `deploy/route/rules.yaml.example` | router rules: bridge, relay, notification, welcome, archive |
| `deploy/scripts/gen-hash-key.sh` | generate a 128-bit+ url-hash-key |
| `deploy/scripts/gen-certs.sh` | local CA, broker certificate and mTLS client certificate |
| `deploy/scripts/setup-scram-acl.sh` | SCRAM account and ACLs for the gateway principal |

The public repository contains no real hostnames, addresses, tokens or certificates: every value in
these files is a placeholder that you replace.

## Releases

`scripts/release.sh` (or `make dist`) builds the static binaries and `dist/checksums.txt`:

```bash
VERSION=v0.4.1 ./scripts/release.sh
gh release create v0.4.1 dist/kafbus-linux-amd64 dist/kafbus-linux-arm64 \
  dist/checksums.txt --title "kafbus v0.4.1" --notes-file dist/notes.md
```

## License

MIT. See [LICENSE](LICENSE). Dependencies: `github.com/twmb/franz-go`, `modernc.org/sqlite`
(BSD-3-Clause), `github.com/lib/pq` (MIT), `go.yaml.in/yaml/v3` (MIT and Apache-2.0) and their
transitive dependencies, all MIT-compatible. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

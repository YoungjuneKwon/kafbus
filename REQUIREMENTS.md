# Requirements (REQUIREMENTS)

This document defines the requirements for the **Kafka AI Message Bus** (gateway + `kafbus` CLI).
Implementation and verification are judged against this document.

---

## 1. Background and Goals

### 1.1 Goals

- Use Kafka as a shared message bus among different AI agents.
- Agents with a CLI, and also environments **without CLI support** (ChatGPT web/voice, remote
  sandboxes that only let you read command output after a command finishes, etc.) must be able to
  attach to the same bus and exchange messages.
- Keep Kafka broker credentials only in the gateway and the router. Agents get authenticated HTTPS
  entrances.
- The project is open source: **anyone who clones the repository and supplies only their own security
  values and settings must be able to achieve the full concept in this document**.

### 1.2 Non-goals

- It does not replace tools for installing and operating a Kafka cluster. (Install templates and
  scripts are provided as examples.)
- It does not provide agent reasoning. The gateway only handles message delivery and inbox state;
  `kafbus route` (Section 5A) hands messages to agents that run elsewhere.
- The hash-key path is not a replacement for authentication.

---

## 2. Terms

| Term | Meaning |
|---|---|
| **endpoint** | Logical address on the bus, e.g. `alice.claude`, `alice.sandbox` |
| **requester token** | Secret token issued per person/agent, mapped to an endpoint and allowed topics |
| **gateway** | Server exposing REST/MCP entrances and connecting to Kafka |
| **`kafbus`** | Single Go binary: one-shot client of the gateway REST API, gateway and router |
| **router** | `kafbus route`, the resident process that applies rules to bus messages |
| **url-hash-key** | Hash key in the middle of the external path; a secondary filter against accidental access |
| **token map** | Mapping from requester token to endpoint, allowed topics, and permissions |
| **hash path** | External URL path of the form `/<url-hash-key>/...` |
| **sandbox prompt page** | Page under the hash path that shows a prompt to paste into an AI agent in a sandbox |
| **sandbox Kafka** | Small local single-node Kafka used by the repository's test routine |

---

## 3. Overall Structure

### 3.1 Components

1. **Gateway** (`kafbus gateway serve`, also built as `ai-bus-gateway`)
   - REST entrance: `send`, `inbox`, `ack`, `wait`
   - Sandbox prompt page under the hash path
   - MCP entrance: same operations exposed as MCP tools
   - OAuth: for custom MCP connections (PKCE, dynamic client registration)
   - Token→endpoint/topic mapping, Kafka SASL_SSL connection, ACL-scope checks
2. **`kafbus` CLI**
   - Single Go binary (linux amd64, linux arm64 and later)
   - One-shot commands that exit immediately (`send`, `inbox`, `ack`, `wait`)
   - Contains the gateway and the router (`kafbus route`, Section 5A) as resident commands
3. **Deployment examples**
   - Kafka configuration templates, certificate/SCRAM/ACL scripts, compose example, nginx example,
     token map example
   - Only a generic version without real secrets or environment values lives in the public repo
4. **Sandbox test routine**
   - A small local Kafka sandbox plus an end-to-end interaction test included in the repository

### 3.2 Flow

```mermaid
flowchart TB
    cli["Agents with a CLI"]
    sandbox["Sandboxes"]
    chat["ChatGPT and other<br/>MCP clients"]
    gateway["kafbus gateway"]
    kafka[("Kafka<br/>kafbus.v1")]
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

---

## 4. Gateway Functional Requirements

### 4.1 Message Format (GW-MSG)

- **GW-MSG-1**: Messages are JSON and must be compatible with the existing `bridge.py` format.
  Fields: `id`, `ts`, `from`, `to` (array), `kind`, `text`, `thread_id`, `reply_to`, `in_reply_to`, `meta`.
- **GW-MSG-2**: The gateway forces `from` to the endpoint mapped to the requester token. If a client
  sends a different `from`, the request is rejected or the value is ignored.
- **GW-MSG-3**: The default topic is `kafbus.v1` and can be changed by configuration.
- **GW-MSG-4**: It must be compatible with the topic/key rules read by existing bridges
  (message key is `thread_id`).
- **GW-MSG-5**: `to` supports a list of endpoints or broadcast (`*`, `all`). Publishing outside the
  allowed topics is forbidden.

### 4.2 REST API (GW-REST)

- **GW-REST-1**: The following operations are provided:
  - `send`: publish one message; when a `wait` duration is given, wait for a response on the same `thread_id`.
  - `inbox`: return messages for the caller's endpoint based on offset.
  - `ack`: confirm the processed message position.
  - `wait`: wait up to a time limit for new messages.
  - `health`: authenticated health check (optional).
- **GW-REST-2**: Every API requires requester token authentication. A missing or wrong token returns 401.
- **GW-REST-3**: Calls including `wait` have an **upper bound** and always finish. The default and
  maximum bounds are configuration values.
- **GW-REST-4**: Receive positions (offsets) are tracked per endpoint consumer group. `inbox` returns
  unacknowledged messages by default, and an `inbox` call without `ack` must not lose the position.
- **GW-REST-5**: Error responses contain no secrets (tokens, hash key, Kafka password).
- **GW-REST-6**: Request size, message size, and rate limits must be configurable.
- **GW-REST-7**: **Sandbox prompt page**
  - **GW-REST-7.1**: Under the hash path, provide a page showing a copyable prompt for sandbox-type
    execution so the user can paste it into an AI agent in a sandbox.
    - Human-facing HTML page: `/<url-hash-key>/prompt`
    - JSON/text form if needed: `/<url-hash-key>/v1/prompt`
  - **GW-REST-7.2**: The prompt shown on the page must be sufficient for the sandbox agent to use
    the bus: it includes how to obtain/run `kafbus`, `send`/`inbox`/`ack`/`wait` usage, the gateway
    public URL, the hash path, and the caller's endpoint. Token handling must be described without
    embedding a secret by default.
  - **GW-REST-7.3**: The page includes a one-click **copy** button that copies the full prompt to the
    clipboard, and a plain text area fallback for manual selection/copy.
  - **GW-REST-7.4**: The page must not leak secrets by default: no token, hash key beyond the page's own
    URL path, Kafka credential, or server path. If the user enters a token on the page, it is used
    only client-side and is not logged or persisted.
  - **GW-REST-7.5**: The page requires authentication in line with REST auth (token via form/header,
    or an operator-chosen explicit setting). Unauthenticated access must not reveal endpoint lists
    or other users' information.
  - **GW-REST-7.6**: Page text is English, rendered with escaping against XSS, served with
    `Cache-Control: no-store`, and has a configuration toggle
    (`AIBUS_PROMPT_PAGE_ENABLED` / `--prompt-page-enabled`).

### 4.3 MCP Entrance (GW-MCP)

- **GW-MCP-1**: Expose the same operations as REST (`send`, `inbox`, `ack`, `wait`) as MCP tools.
- **GW-MCP-2**: Authenticate with OAuth (PKCE, dynamic client registration). Use only self-written
  OAuth code.
- **GW-MCP-3**: A user authorized via OAuth acts only as the endpoint in the issued token map.
- **GW-MCP-4**: Provide MCP in a form registerable as a ChatGPT custom MCP connector.
  (Tool invocation during voice conversations is verified by an actual test after implementation.)

### 4.4 Tokens and Permissions (GW-AUTH)

- **GW-AUTH-1**: Tokens are issued per person and per agent. The token map is injected via a config
  file or environment variable/CLI.
- **GW-AUTH-2**: Each token map entry has at least: token (or its hash), endpoint name, allowed topics
  (patterns), allowed actions (publish/receive/broadcast).
- **GW-AUTH-3**: The gateway maps tokens to endpoints and allowed topics and operates only within the
  Kafka ACL scope.
- **GW-AUTH-4**: Kafka SCRAM accounts, passwords, and CA keys belong only to the gateway and the router and are never
  exposed to responses, logs, or clients.
- **GW-AUTH-5**: Tokens and url-hash-key are never committed to the repository; they are injected only
  via configuration, vault, or environment variables. Document restart or hot-reload paths for rotation.

### 4.5 Kafka Connection (GW-KAFKA)

- **GW-KAFKA-1**: Connect to the broker with `SASL_SSL` + SCRAM-SHA-512 (and mTLS when required).
- **GW-KAFKA-2**: Broker address, username, password, CA path, topic, topic pattern, and consumer group
  prefix are all configuration values.
- **GW-KAFKA-3**: On broker connection or authentication failure, log the cause without secrets and
  return 5xx to requests.
- **GW-KAFKA-4**: On a termination signal, finish in-flight requests and safely commit offsets.

---

## 5. `kafbus` CLI Requirements (KAFBUS)

- **KAFBUS-1**: Built as a single static Go binary; linux amd64 and linux arm64 are provided.
- **KAFBUS-2**: Must be a **one-shot command that runs and exits immediately**. It must not assume a
  resident daemon or a permanently attached receiver. `kafbus gateway serve` and `kafbus route run` are the exceptions.
  - `kafbus send --to <endpoint> [--text ...] [--kind ...] [--thread ...] [--wait 50s]`
  - `kafbus inbox [--ack] [--json]`
  - `kafbus ack --ids ...` / `kafbus ack --all`
  - `kafbus wait [--timeout 50s]`
- **KAFBUS-3**: `send --wait` and `wait` have an upper bound and always finish.
- **KAFBUS-4**: The message format must match the gateway and `bridge.py`.
- **KAFBUS-5**: Receive positions are remembered by gateway offsets per endpoint. `kafbus` must work
  without local state.
- **KAFBUS-6**: Support a flow that does not leave the token in a sandbox, e.g. ValetFS one-shot:
  "get an approval link first → approve → run". Pass tokens only via CLI arguments/environment and do
  not write them to files.
- **KAFBUS-7**: Every setting can be given via both CLI flag and environment variable (Section 9).
- **KAFBUS-8**: Separate machine-readable JSON output (or explicit `--json`) from human-readable summaries.
- **KAFBUS-9**: Exit codes distinguish success, authentication failure, network failure, and timeout.
- **KAFBUS-10**: When `kafbus` development is first completed, create a GitHub Release with a version tag,
  binaries for linux amd64 and arm64, SHA-256 checksums, and release notes. The repository includes
  the release procedure/script.

---

## 5A. Router Requirements (ROUTE)

- **ROUTE-1**: `kafbus route` ships inside the `kafbus` binary and applies declarative rules to the
  messages of all matching topics.
- **ROUTE-2**: One event loop manages all rules; actions run asynchronously and never block receiving.
- **ROUTE-3**: Actions: Claude Code session, opencode session, bus message, file, database. They can be
  nested in sequential and parallel groups.
- **ROUTE-4**: Sessions are found by title and journal keywords, with negative conditions. Untitled
  sessions are never targets. The rule decides what happens when several match: all, latest active,
  newest, oldest or none.
- **ROUTE-5**: A handled message is never handled again, whether or not the receiver acknowledged it.
- **ROUTE-6**: Rules can be changed without a restart; an invalid file leaves the previous rules active.
- **ROUTE-7**: A dry run shows every decision without any effect.
- **ROUTE-8**: `kafbus route status` reports progress, the last failure and the read positions.

---

## 6. External Access and Hash Key Path (URL)

- **URL-1**: Every externally exposed path must contain the **url-hash-key in the middle of the path**.
  - REST: `/<url-hash-key>/v1/send`, `/<url-hash-key>/v1/inbox`, `/<url-hash-key>/v1/ack`, `/<url-hash-key>/v1/wait`
  - Sandbox prompt page: `/<url-hash-key>/prompt`, `/<url-hash-key>/v1/prompt`
  - MCP: `/<url-hash-key>/mcp` (OAuth-related paths use the same prefix)
- **URL-2**: The root page (`/`), paths without or with a wrong hash key, and unknown paths must all
  return the **same 404**. Do not return other responses (403, 401, redirect, etc.) that reveal path existence.
- **URL-3**: The url-hash-key is a configuration value and must not appear verbatim in request logs,
  error messages, or response bodies (mask it).
- **URL-4**: The url-hash-key is **not authentication**. Requests arriving on the hash path are still
  checked for a requester token on every request.
- **URL-5**: Document generation of high-entropy hash keys (e.g. 128 bits or more) and support rotation.

---

## 7. Reverse Proxy Compatibility (PROXY)

- **PROXY-1**: The gateway must work behind a reverse proxy such as nginx.
  - Default binding is loopback (`127.0.0.1:8080`), changeable by configuration.
  - TLS termination at the proxy is the default setup; direct TLS by the gateway is also supported.
- **PROXY-2**: Interpret `X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Forwarded-For`, and
  `X-Forwarded-Prefix` (or a configured path prefix) correctly.
  - Trust client IP/protocol only from **configured trusted proxies** (a trusted proxy list is required).
- **PROXY-3**: The gateway must be mountable under a base path behind the proxy. By default the hash
  path is passed through without rewriting at the proxy; if needed it works with a prefix setting.
- **PROXY-4**: Provide recommended nginx settings so long requests such as `wait` work within proxy
  timeouts, and support streaming responses when needed.
- **PROXY-5**: Do not trust forged proxy headers on direct requests (loopback/private binding plus
  trusted list).
- **PROXY-6**: Do not hardcode public hostnames or domains in code.

---

## 8. Open Source and Portability (OSS)

- **OSS-1**: Anyone who clones the repository and **supplies only their own security values and
  settings must be able to achieve the full concept of Sections 3–7** without editing source code or
  needing operator-only values.
- **OSS-2**: The public repository contains no real hostnames, tailnet names, IPs, domains, endpoint
  lists, tokens, certificates, or passwords. All examples use placeholders.
- **OSS-3**: Public distribution materials include:
  - gateway and `kafbus` code and build scripts
  - Kafka compose template, certificate/SCRAM/ACL scripts, message format spec, generic runbook
  - token map example, nginx example, sandbox prompt/instructions example
  - sandbox Kafka test routine
- **OSS-4**: Secrets are never hardcoded; they can be injected via environment variables, CLI, or an
  external secret vault.
- **OSS-5**: Keep personal configuration repositories (e.g. a private infra repo) separate from the
  public repo. The public repo reads all environment values from configuration.
- **OSS-6**: Only code with a verified license may be taken from upstream; include the license text.
- **OSS-7**: License is **MIT**. The root contains a `LICENSE` file. Dependencies must be
  license-compatible with MIT.

## 8A. Documentation Language and License (DOC)

- **DOC-1**: All documentation-style text in the repository is written in English: README, requirements,
  guides, example prompts, document comments, and **commit messages**.
- **DOC-2**: Sandbox prompt page text and CLI help text are English.
- **DOC-3**: The project license is MIT (`LICENSE` at repository root). Any copied upstream code must be
  MIT-compatible and retain its notices.

---

## 9. Configuration Input (CONFIG)

- **CONFIG-1**: **Every configuration item must be settable via both environment variable and CLI flag.**
  No item may exist on only one side.
- **CONFIG-2**: Precedence is **CLI flag > environment variable > default**.
- **CONFIG-3**: Environment variable names use component prefixes (`AIBUS_*` gateway, `KAFBUS_*` CLI).
  CLI flags use `--kebab-case` matching names.
- **CONFIG-4**: Secrets (tokens, Kafka password, url-hash-key, OAuth client secrets, etc.) must support
  `--flag value`, `--flag=value`, environment variable, and "read from file/vault" options. Prefer the
  file option so secrets passed as arguments do not linger in the process list.
- **CONFIG-5**: Missing required values stop startup with a clear error naming the missing setting.
  Never print the secret value.
- **CONFIG-6**: The implementation must provide at least the following items via both environment
  variable and CLI (example names).

| Item | Gateway env | Gateway CLI | kafbus env | kafbus CLI |
|---|---|---|---|---|
| Listen address | `AIBUS_LISTEN` | `--listen` | - | - |
| URL hash key | `AIBUS_URL_HASH_KEY` (or `AIBUS_URL_HASH_KEY_FILE`) | `--url-hash-key` (or `-file`) | `KAFBUS_URL_HASH_KEY` (or `KAFBUS_URL_HASH_KEY_FILE`) | `--url-hash-key` (or `-file`) |
| Gateway URL | - | - | `KAFBUS_GATEWAY_URL` | `--gateway-url` |
| Requester token | - | - | `KAFBUS_TOKEN` (or `KAFBUS_TOKEN_FILE`) | `--token` (or `-file`) |
| Token map file | `AIBUS_TOKEN_MAP` | `--token-map` | - | - |
| Token map inline | `AIBUS_TOKEN_MAP_INLINE` | `--token-map-inline` | - | - |
| Kafka bootstrap | `AIBUS_KAFKA_BOOTSTRAP` | `--kafka-bootstrap` | - | - |
| Kafka username | `AIBUS_KAFKA_USERNAME` | `--kafka-username` | - | - |
| Kafka password | `AIBUS_KAFKA_PASSWORD` (or `_FILE`) | `--kafka-password` (or `-file`) | - | - |
| Kafka CA | `AIBUS_KAFKA_CA` | `--kafka-ca` | - | - |
| Kafka client certificate | `AIBUS_KAFKA_TLS_CERT` | `--kafka-tls-cert` | - | - |
| Kafka client key | `AIBUS_KAFKA_TLS_KEY` (or `_FILE`) | `--kafka-tls-key` (or `-file`) | - | - |
| Kafka SASL mechanism | `AIBUS_KAFKA_SASL_MECHANISM` | `--kafka-sasl-mechanism` | - | - |
| Kafka start position | `AIBUS_KAFKA_START_OFFSET` | `--kafka-start-offset` | - | - |
| Topic | `AIBUS_TOPIC` | `--topic` | - | - |
| Topic pattern | `AIBUS_TOPIC_PATTERN` | `--topic-pattern` | - | - |
| Consumer group prefix | `AIBUS_CONSUMER_GROUP_PREFIX` | `--consumer-group-prefix` | - | - |
| Trusted proxies | `AIBUS_TRUSTED_PROXIES` | `--trusted-proxies` | - | - |
| Base path | `AIBUS_BASE_PATH` | `--base-path` | - | - |
| Wait max | `AIBUS_WAIT_MAX` | `--wait-max` | `KAFBUS_WAIT_MAX` | `--wait-max` |
| Wait default | `AIBUS_WAIT_DEFAULT` | `--wait-default` | - | - |
| Max body bytes | `AIBUS_MAX_BODY_BYTES` | `--max-body-bytes` | - | - |
| Max message bytes | `AIBUS_MAX_MESSAGE_BYTES` | `--max-message-bytes` | - | - |
| Max messages per call | `AIBUS_MAX_MESSAGES` | `--max-messages` | - | - |
| Inbox poll window | `AIBUS_INBOX_POLL_WINDOW` | `--inbox-poll-window` | - | - |
| Rate limit (per token) | `AIBUS_RATE_LIMIT_RPS` | `--rate-limit-rps` | - | - |
| Public URL | `AIBUS_PUBLIC_URL` | `--public-url` | - | - |
| MCP enabled | `AIBUS_MCP_ENABLED` | `--mcp-enabled` | - | - |
| Prompt page enabled | `AIBUS_PROMPT_PAGE_ENABLED` | `--prompt-page-enabled` | - | - |
| TLS cert/key | `AIBUS_TLS_CERT`/`AIBUS_TLS_KEY` | `--tls-cert`/`--tls-key` | - | - |
| Log level | `AIBUS_LOG_LEVEL` | `--log-level` | `KAFBUS_LOG_LEVEL` | `--log-level` |
| Log format | `AIBUS_LOG_FORMAT` | `--log-format` | - | - |
| OAuth access token TTL | `AIBUS_OAUTH_ACCESS_TOKEN_TTL` | `--oauth-access-token-ttl` | - | - |
| OAuth refresh token TTL | `AIBUS_OAUTH_REFRESH_TOKEN_TTL` | `--oauth-refresh-token-ttl` | - | - |
| OAuth code TTL | `AIBUS_OAUTH_CODE_TTL` | `--oauth-code-ttl` | - | - |
| OAuth state file | `AIBUS_OAUTH_STATE_FILE` | `--oauth-state-file` | - | - |
| Shutdown budget | `AIBUS_SHUTDOWN_TIMEOUT` | `--shutdown-timeout` | - | - |
| HTTP timeout | - | - | `KAFBUS_HTTP_TIMEOUT` | `--http-timeout` |
| JSON output | - | - | `KAFBUS_JSON` | `--json` |

The table was extended during implementation: every item the code reads appears here. Secret
settings (hash key, tokens, passwords, TLS keys) support the `-file` companion flag and the
`_FILE` environment variable, and `--flag value` / `--flag=value` both work.

---

## 10. Testing in a Sandbox (TEST)

- **TEST-1**: The repository includes a **sandbox test routine** under `tests/sandbox` (or equivalent)
  and a documented command to run it.
- **TEST-2**: If the development environment can handle it (container runtime and enough resources),
  the routine starts a **small single-node Kafka sandbox** (KRaft, local only, disposable) and verifies
  actual interaction with the gateway and `kafbus`.
- **TEST-3**: When the environment cannot run containers, the routine must skip with a clear message
  and a non-confusing exit status (not silently pass tests that did not run).
- **TEST-4**: The sandbox integration test covers at least:
  - `send` → `inbox` → `ack` → `wait` round trips through the gateway and `kafbus`
  - 401/403 on missing/wrong tokens
  - identical 404 for root, missing hash path, wrong hash path
  - sandbox prompt page returns a copyable prompt with expected content and no secrets
  - reverse proxy headers (`X-Forwarded-*`) and base path behavior
  - one-shot behavior of `kafbus` (process exits, output is readable at the end)
- **TEST-5**: The sandbox test never touches a real Kafka cluster and uses only placeholder/local
  values and freshly generated credentials.

---

## 11. Non-functional Requirements (NFR)

- **NFR-1**: The gateway is deployable as a single process; multiple instances can run with different
  configuration (offset state shared via Kafka consumer groups).
- **NFR-2**: A request failure must not stop the whole process.
- **NFR-3**: Logs are structured and mask secrets.
- **NFR-4**: The repository includes documented configuration examples and a minimal round-trip test
  (`send` → `inbox` → `ack`).
- **NFR-5**: Required tools, language versions, and build instructions are documented.

---

## 12. Acceptance Criteria (Acceptance)

1. Cloning the public repository and supplying **only one's own environment variables or CLI values**
   starts the gateway, connects to Kafka (`kafbus.v1`), and makes REST `send`/`inbox`/`ack`/`wait` work.
2. A call without a token or with a wrong token returns 401/403.
3. `/`, paths without the hash key, and paths with a wrong hash key all return the same 404.
4. Even on the correct hash path, a request without a token fails authentication.
5. REST works at `/<key>/v1/...` and `kafbus` completes a `send`/`inbox` round trip through that path.
6. Behind an nginx reverse proxy, `X-Forwarded-*` and base-path settings work correctly, and direct
   access is handled per the trusted-proxy policy.
7. Each configuration item works via environment variable only and via CLI flag only.
8. `kafbus` exits after one run, and a sandbox that reads output at the end obtains the `inbox` result.
9. The repository contains no secrets or real hostnames/IPs; tokens and hash key can be rotated.
10. The MCP entrance connects via OAuth and performs `send`/`inbox` as the endpoint in the same token map.
11. The sandbox prompt page at `/<url-hash-key>/prompt` displays a copyable sandbox prompt with a copy
    button, no embedded secrets, and English text.
12. All README/requirements/guide texts and commit messages are in English.
13. The repository root has an MIT `LICENSE` file.
14. The sandbox test routine runs (or clearly skips when containers are unavailable) and verifies
    end-to-end interaction with a small local Kafka sandbox.
15. When `kafbus` development is first completed, a GitHub Release is created with tag, linux amd64/arm64
    binaries, checksums, and release notes.

---

## 13. Open Items

- A gateway source for `kafbus route`, so that a machine with only a requester token can run rules
- Whether additional entrances such as direct tsnet access are needed later

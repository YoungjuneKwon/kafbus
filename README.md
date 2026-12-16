# kafbus — Kafka AI Message Bus

`kafbus` is an open-source gateway and one-shot CLI that turn Kafka into a shared **message bus** for AI agents.

The goal is that agents with a CLI, and also agents in environments without one (ChatGPT web/voice,
remote code-execution sandboxes, etc.), can all attach to the same bus and exchange messages by setting
only their own security values (token, gateway URL, and so on).

> Status: **design and requirements stage**. The gateway and `kafbus` implementation have not started yet.
> See [REQUIREMENTS.md](REQUIREMENTS.md) for the full requirements.

## Concept

```
CLI agents ──(direct/bridge)──┐
                              │
Sandbox (e.g. pickle) ── kafbus ──HTTPS──┐
                                        ├─ ai-bus gateway ──SASL_SSL── Kafka (ai.bus.v1)
ChatGPT (web/voice) ── custom MCP ──HTTPS─┘
```

- **Kafka**: all messages flow through one topic (default `ai.bus.v1`). The message format is the
  JSON used by the existing `ai_bus.py` (`id`, `ts`, `from`, `to`, `kind`, `text`, `thread_id`,
  `reply_to`, `in_reply_to`, `meta`), so it mixes with existing bridges.
- **Gateway**: the only component holding Kafka broker access, SASL credentials, and ACLs.
  It exposes only HTTPS entrances:
  - **REST entrance**: `send`, `inbox`, `ack`, `wait`
  - **MCP entrance**: the same operations exposed as MCP tools (OAuth), for ChatGPT custom MCP connectors.
  - **Sandbox prompt page**: a page under the hash path that shows a ready-to-paste prompt for an
    AI agent in a sandbox, with a one-click copy button.
- **`kafbus`**: a single Go binary (linux amd64/arm64) that runs once and exits. It lets environments
  that only read command output after the command finishes check their inbox.
  `kafbus send`, `kafbus inbox`, `kafbus ack`, `kafbus wait`.
- **Per-requester tokens**: one token per person and per agent. The gateway maps a token to an
  `endpoint` name (e.g. `alice.sandbox`) and allowed topics. Kafka credentials never leave the gateway.

## Requirements summary

Full items are in [REQUIREMENTS.md](REQUIREMENTS.md). The core points are:

1. **Anyone can run the full concept with only their own security values**
   - The public repository contains no real hostnames, IPs, tokens, certificates, or people lists.
   - Every value is supplied via environment variables or CLI. It must work without editing source code.
2. **External access is only through a path containing a hash key**
   - The root page and unknown paths return the same 404.
   - Real routes carry a **hash key in the middle of the path**: `/<url-hash-key>/v1/...`,
     `/<url-hash-key>/mcp`.
   - The hash key only filters accidental access; it is **not authentication**. Every request is
     checked against a requester token separately.
3. **Runs behind a reverse proxy such as nginx**
   - The gateway binds to loopback (`127.0.0.1`) by default and leaves TLS termination to the proxy.
   - It correctly interprets `X-Forwarded-Proto/Host/For` and a path prefix
     (`X-Forwarded-Prefix` or configuration).
   - Client IPs are trusted only from configured trusted proxies.
4. **Every setting can be provided via environment variable and CLI**
   - Each setting has both an environment variable and a CLI flag, 1:1.
   - Precedence is **CLI > environment variable > default**. Secrets come from environment, CLI, or a vault
     and are never stored in the repository.
5. **All documentation-style text is written in English**
   - README, requirements, comments in docs, and commit messages are English.

## Components

| Component | Description | Status |
|---|---|---|
| `gateway` | REST + MCP + OAuth, token→endpoint/topic mapping, Kafka SASL_SSL connection, sandbox prompt page | planned |
| `kafbus` | Single Go binary CLI (`send`/`inbox`/`ack`/`wait`) | planned |
| `deploy` | Public compose, certificate/ACL scripts, nginx example | planned |
| `tests/sandbox` | Small local Kafka sandbox + end-to-end interaction test routine | planned |
| `docs` | Requirements, protocol, operations guide | this document |

## Quick start (target shape after implementation)

All gateway settings are supplied via environment variables or CLI. Example:

```bash
ai-bus-gateway serve \
  --listen 127.0.0.1:8080 \
  --url-hash-key "$AIBUS_URL_HASH_KEY" \
  --kafka-bootstrap kafka.example.internal:9092 \
  --kafka-username "$AIBUS_KAFKA_USERNAME" \
  --kafka-password "$AIBUS_KAFKA_PASSWORD" \
  --kafka-ca /etc/ai-bus/ca.crt \
  --topic ai.bus.v1 \
  --token-map /etc/ai-bus/tokens.json
```

The same settings via environment variables:

```bash
export AIBUS_LISTEN=127.0.0.1:8080
export AIBUS_URL_HASH_KEY=...        # secret, never written to the repository
export AIBUS_KAFKA_BOOTSTRAP=...
export AIBUS_KAFKA_USERNAME=...
export AIBUS_KAFKA_PASSWORD=...
export AIBUS_KAFKA_CA=/etc/ai-bus/ca.crt
export AIBUS_TOPIC=ai.bus.v1
```

`kafbus` runs once and exits:

```bash
kafbus send --to alice.claude --text "hello" --wait 50s
kafbus inbox --ack
```

To avoid leaving the token in a sandbox, use a flow like the ValetFS one-shot:
「get an approval link first, then run」.

## Sandbox prompt page

Under the hash path, the gateway serves a page for sandbox-style execution that gives the user a
prompt to paste into an AI agent:

- Route: `/<url-hash-key>/v1/prompt` (and a human-facing page at `/<url-hash-key>/prompt`)
- Shows a ready-to-paste prompt containing how to run `kafbus` (`send`, `inbox`, `ack`, `wait`),
  the gateway public URL, and the hash path.
- Includes a copy button that copies the whole prompt to the clipboard.
- Does not embed secrets by default. If the user types a token into the page, it stays client-side.

## nginx reverse proxy example

```nginx
server {
    listen 443 ssl;
    server_name bus.example.com;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header X-Forwarded-Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_read_timeout 120s;
    }
}
```

- The gateway does not need to terminate TLS itself; the proxy does.
- `/` and unknown paths return 404 from the gateway.
- The default setup passes the hash-key path to the gateway without rewriting it.

## Testing in a sandbox

If the development environment can run containers, the repository includes a sandbox test routine that
starts a small single-node Kafka and verifies real interaction with the gateway and `kafbus`:

- send → inbox → ack → wait round trips
- token authentication and 404 behavior for bad/missing hash paths
- reverse proxy headers and base path behavior

When the environment cannot run containers, the routine skips with a clear message.

## Releases

When `kafbus` development is first completed, a GitHub Release is created with:

- a version tag
- `kafbus` binaries for linux amd64 and linux arm64
- SHA-256 checksums
- release notes

## License

MIT. See [LICENSE](LICENSE).

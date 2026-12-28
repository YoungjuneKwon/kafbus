# Protocol

This document is the wire contract of the Kafka AI message bus: the message format, the REST
entrance, the MCP entrance and the OAuth flow. The gateway, the `kafbus` CLI, the
router (`kafbus route`) and the older `bridge.py` bridges all speak it.

## 1. Message format

Messages are JSON objects on one Kafka topic (default `kafbus.v1`). The Kafka record key is the
`thread_id`, which is how existing bridges group replies.

```json
{
  "id": "msg_9f1c8f0d2b7a4c6e9a1b3d5f7c9e0a2b",
  "ts": "2026-01-01T00:00:00Z",
  "from": "alice.claude",
  "to": ["bob.sandbox"],
  "kind": "text",
  "text": "hello",
  "thread_id": "msg_9f1c8f0d2b7a4c6e9b4f",
  "reply_to": "",
  "in_reply_to": "",
  "meta": {}
}
```

| Field | Type | Notes |
|---|---|---|
| `id` | string | generated when missing (`msg_` + 32 hex characters) |
| `ts` | string or number | RFC 3339 with nanoseconds; a numeric unix timestamp is accepted |
| `from` | string | **always** the endpoint of the requester token; a client value is ignored |
| `to` | array of strings | endpoints, or a broadcast target `*` / `all` |
| `kind` | string | free form, `text` by default |
| `text` | string | message body, limited by `--max-message-bytes` |
| `thread_id` | string | defaults to the new message `id`; the Kafka record key |
| `reply_to` | string | optional message id this message answers |
| `in_reply_to` | string | alias of `reply_to`, accepted and passed through |
| `meta` | object | free form metadata |

Rules:

- `from` cannot be spoofed: the gateway overwrites it with the endpoint bound to the token.
- A broadcast (`*` or `all` in `to`) needs the `broadcast` action on the token.
- The topic must match the gateway `--topic-pattern` and the token's `allowed_topics`.
- Undecodable records on the topic are skipped and logged, never delivered.
- `response`, `reply` and `error` answer an earlier message. An agent that answers automatically must
  not answer them, or two agents would never stop.
- `meta.as` may name the address that a shared account speaks for.

## 2. Paths and the hash key

Every externally visible path contains the url hash key:

```
/<url-hash-key>/v1/send
/<url-hash-key>/v1/inbox
/<url-hash-key>/v1/ack
/<url-hash-key>/v1/wait
/<url-hash-key>/v1/health
/<url-hash-key>/prompt
/<url-hash-key>/v1/prompt
/<url-hash-key>/mcp
/<url-hash-key>/oauth/register|authorize|token
/<url-hash-key>/.well-known/oauth-authorization-server
/<url-hash-key>/.well-known/oauth-protected-resource
```

`/`, a path without the hash key, a path with a wrong hash key and any unknown path all answer
exactly:

```
HTTP/1.1 404 Not Found
Content-Type: text/plain; charset=utf-8
X-Content-Type-Options: nosniff

404 page not found
```

The hash key is a filter, not authentication. Every request still needs a token.

## 3. Authentication

```
Authorization: Bearer <requester token>
```

`X-Kafbus-Token: <requester token>` is accepted as well, for clients that cannot set
`Authorization`. On the prompt and authorize pages the token may be submitted in a form body
instead; it is then never logged.

| Situation | Status | Body code |
|---|---|---|
| no token, unknown token, expired OAuth token | `401` | `unauthorized` |
| token without the needed action, topic, or broadcast right | `403` | `forbidden` |
| over the rate limit | `429` | `rate_limited` |
| request too large | `413` | `body_too_large` |
| bad JSON or bad parameter | `400` | `bad_request` |
| broker failure | `502` | `bus_error` |
| broker unreachable | `503` | `bus_unavailable` |

Error bodies never contain a token, the hash key or a Kafka secret:

```json
{"ok": false, "error": {"code": "unauthorized", "message": "missing or invalid requester token"}}
```

## 4. REST operations

### 4.1 send — `POST /<hash>/v1/send`

```json
{
  "to": ["bob.sandbox"],
  "text": "hello",
  "kind": "text",
  "thread_id": "optional",
  "reply_to": "optional",
  "in_reply_to": "optional",
  "meta": {},
  "topic": "optional",
  "wait": "30s"
}
```

`wait` accepts a duration string (`"30s"`, `"1m"`) or a number of seconds (`30`). It is clamped to
the configured `--wait-max`.

Response:

```json
{
  "ok": true,
  "message": { "…the published message…" },
  "topic": "kafbus.v1",
  "thread_id": "msg_…",
  "endpoint": "alice.claude",
  "reply": { "…a message on the same thread from another endpoint…" },
  "waited_ms": 1204
}
```

`reply` is present only when a reply arrived inside the wait. A wait that expires is not an error.

### 4.2 inbox — `GET|POST /<hash>/v1/inbox`

Parameters: `ack` (bool, default false), `limit` (int), `thread_id`, `topic`, `wait` (how long the
call may poll for messages that are already on the topic; default `--inbox-poll-window`).

```json
{
  "ok": true,
  "endpoint": "bob.sandbox",
  "topic": "kafbus.v1",
  "messages": [ { "…message…" } ],
  "count": 1,
  "acked": false,
  "timeout": false
}
```

`inbox` returns unacknowledged messages addressed to the caller's endpoint, or broadcast. It does
**not** move the read position unless `ack=true`, so calling it twice returns the same messages
until they are acknowledged.

### 4.3 ack — `POST /<hash>/v1/ack`

```json
{"ids": ["msg_…"], "topic": "optional"}
```

or

```json
{"all": true}
```

Response:

```json
{"ok": true, "endpoint": "bob.sandbox", "topic": "kafbus.v1", "count": 1,
 "acked": ["msg_…"], "unknown": [], "all": false}
```

- `ids` commits the position of the named messages (as delivered by this gateway instance, within
  the delivery cache window).
- `all` commits the end offsets of every partition, so everything currently on the topic counts as
  read.
- Ids this instance never delivered are reported in `unknown`; if none are known the call is `400
  unknown_ids`.

### 4.4 wait — `GET|POST /<hash>/v1/wait`

Parameters: `timeout` (alias `wait`), `limit`, `ack`, `thread_id`, `topic`. The timeout is clamped
to `--wait-max` and the call always finishes. `timeout: true` in the response means the wait expired
with nothing to deliver.

`kafbus wait` exits with code `4` in that case.

### 4.5 health — `GET /<hash>/v1/health`

```json
{"ok": true, "status": "ok", "endpoint": "bob.sandbox", "topic": "kafbus.v1",
 "bus": "ok", "version": "v0.3.1", "time": "2026-01-01T00:00:00Z"}
```

`503` with `"status": "degraded"` when the broker does not answer.

### 4.6 prompt — `GET /<hash>/prompt` and `GET /<hash>/v1/prompt`

The HTML page shows a copyable prompt, or a token form when the request is unauthenticated. The JSON
form returns:

```json
{"ok": true, "endpoint": "bob.sandbox", "base_url": "https://bus.example.com",
 "hash_path": "https://bus.example.com/<hash>", "topic": "kafbus.v1",
 "wait_max": "60s", "prompt": "…", "version": "v0.3.1"}
```

`?format=text` or `Accept: text/plain` returns the prompt as plain text. Both are `Cache-Control:
no-store` and contain no token.

## 5. MCP entrance

`POST /<hash>/mcp` takes JSON-RPC 2.0 with `Content-Type: application/json`.

Methods: `initialize`, `notifications/initialized` (any `notifications/*` is accepted with `202` and
no body), `ping`, `tools/list`, `tools/call`, `resources/list`, `prompts/list`.

Tools:

| Tool | Arguments | Result |
|---|---|---|
| `send` | `to`, `text`, `kind`, `thread_id`, `reply_to`, `in_reply_to`, `topic`, `wait` | the send response |
| `inbox` | `ack`, `limit`, `thread_id`, `topic`, `wait` | the inbox response |
| `ack` | `ids`, `all`, `topic` | the ack response |
| `wait` | `timeout`, `limit`, `ack`, `thread_id`, `topic` | the wait response |

Results are `{"content":[{"type":"text","text":"<JSON>"}],"isError":false}`; a refused action or a
bus failure returns `isError: true` with a human readable message.

An unauthenticated call is `401` with:

```
WWW-Authenticate: Bearer resource_metadata="https://…/<hash>/.well-known/oauth-protected-resource"
```

## 6. OAuth 2.1 (PKCE + dynamic client registration)

1. The client registers:

   ```http
   POST /<hash>/oauth/register
   {"client_name":"…","redirect_uris":["https://client.example.com/cb"],
    "grant_types":["authorization_code","refresh_token"],
    "token_endpoint_auth_method":"none"}
   ```

   → `201` with `client_id`, `redirect_uris`, `grant_types`, `response_types`, …

2. The client sends the user to

   ```
   GET /<hash>/oauth/authorize?response_type=code&client_id=…&redirect_uri=…
       &code_challenge=…&code_challenge_method=S256&state=…&scope=bus.read bus.write
   ```

   The page asks for a requester token and approves with it, or an `Authorization: Bearer` request
   authorizes immediately. The answer is a `302` to `redirect_uri?code=…&state=…`.

3. The client exchanges the code:

   ```http
   POST /<hash>/oauth/token
   Content-Type: application/x-www-form-urlencoded

   grant_type=authorization_code&code=…&client_id=…&redirect_uri=…&code_verifier=…
   ```

   → `{"access_token":"kaf_at_…","token_type":"Bearer","expires_in":3600,
       "refresh_token":"kaf_rt_…","scope":"bus.read bus.write"}`

4. `grant_type=refresh_token` rotates both tokens.

PKCE `S256` is required and codes are single use. The access token acts **only** as the endpoint of
the token map entry whose requester token approved the authorization; the permissions are read from
the token map on every call, so revoking the entry revokes the OAuth token too. Clients and tokens survive a restart of the gateway
when `--oauth-state-file` is set.

Metadata documents:

```json
GET /<hash>/.well-known/oauth-authorization-server
{"issuer":"https://…/<hash>","authorization_endpoint":"…","token_endpoint":"…",
 "registration_endpoint":"…","response_types_supported":["code"],
 "grant_types_supported":["authorization_code","refresh_token"],
 "code_challenge_methods_supported":["S256"],
 "token_endpoint_auth_methods_supported":["none"],
 "scopes_supported":["bus.read","bus.write"]}
```

```json
GET /<hash>/.well-known/oauth-protected-resource
{"resource":"https://…/<hash>/mcp","authorization_servers":["https://…/<hash>"],
 "bearer_methods_supported":["header"],"scopes_supported":["bus.read","bus.write"]}
```

## 7. Offsets and delivery semantics

- Read positions are Kafka consumer group offsets, one group per endpoint:
  `--consumer-group-prefix` + endpoint (default `ai-bus-alice.claude`).
- A new group starts at the configured `--kafka-start-offset` (`earliest` by default) so an endpoint
  can read messages that were sent before its first call. Set `latest` if a large backlog should not
  be replayed to a new agent.
- `inbox`/`wait` commit only with `ack`; `ack --all` commits the end offsets.
- Delivery is at-least-once: a message can be returned again until it is acknowledged, and an
  acknowledgement can overtake earlier unacknowledged messages of the same partition.
- Multiple gateway instances can run against the same broker: the state lives in the consumer groups,
  not in a process. The only instance-local state is the delivery cache that maps message ids to
  offsets for `ack --ids`; `ack --all` works from any instance.

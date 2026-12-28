# Send messages from ChatGPT to a Claude Code session

This guide connects ChatGPT to a Claude Code session on your own machine. ChatGPT sends a message
through an MCP connector, the router hands it to the session you named, and the answer comes back to
ChatGPT's inbox.

```text
ChatGPT --MCP over HTTPS--> kafbus gateway --> Kafka --> kafbus route --> Claude Code session
        <-- inbox tool ---                 <--       <-- reply       <--
```

## What you need

- A Kafka broker and the topic `kafbus.v1`. The [quick start](../README.md#quick-start) sets up a local one.
- `kafbus` on a machine you trust, the one where Claude Code runs. The `claude` command has to work there.
- A public HTTPS address that forwards to the gateway, for example a reverse proxy or a tunnel.
  [deploy/nginx.conf.example](../deploy/nginx.conf.example) is a starting point.
- A ChatGPT plan and workspace that allow custom MCP connectors.

## 1. Give ChatGPT an endpoint

Every agent has a name on the bus, its endpoint, and a token of its own. Add one for ChatGPT to
`tokens.json`:

```json
{
  "version": 1,
  "tokens": [
    {
      "token": "REPLACE_WITH_A_RANDOM_TOKEN",
      "endpoint": "alice.chatgpt",
      "allowed_topics": ["kafbus.v1"],
      "allowed_actions": ["publish", "receive"]
    }
  ]
}
```

Without `broadcast` in the list, ChatGPT can only write to endpoints it names.

## 2. Run the gateway with its public address

Set the Kafka connection as in the quick start, then:

```bash
kafbus gateway serve \
  --listen 127.0.0.1:8080 \
  --public-url https://bus.example.com \
  --token-map tokens.json \
  --oauth-state-file /var/lib/kafbus/oauth.json
```

`--oauth-state-file` keeps ChatGPT connected when the gateway restarts.

## 3. Add the connector in ChatGPT

Create a custom MCP connector with this address, where the hash key is the value of
`AIBUS_URL_HASH_KEY`:

```text
https://bus.example.com/<url-hash-key>/mcp
```

ChatGPT opens an authorization page of your gateway. Enter the token from step 1 there. The connector
then offers the tools `send`, `inbox`, `ack` and `wait`, and always acts as `alice.chatgpt`.

## 4. Route messages to the session

Give the Claude Code session a title, for example `shop`. Sessions without a title that somebody
gave them are never chosen. Then write `rules.yaml`:

```yaml
version: 1
rules:
  - name: chatgpt-to-claude
    when: {endpoint: alice.desk, from: alice.chatgpt}
    limit: {max: 20, per: 1h}
    do:
      - claude:
          session:
            title: "=shop"
            on_many: latest_active
      - reply: {}
    on_error:
      - reply: {kind: error, text: "{{.error}}"}
```

Check the file, see which session it finds, and start the router:

```bash
export KAFBUS_ROUTE_RULES=rules.yaml
kafbus route check
kafbus route sessions
kafbus route run
```

## 5. Try it

Ask ChatGPT:

> Send "What changed in the checkout since yesterday?" to alice.desk on the bus, then look in the inbox for the answer.

What happens next depends on the session:

| Session | Delivery | Answer |
|---|---|---|
| stopped | the router continues it with `claude -p --resume` | sent back to ChatGPT automatically |
| running | the session is notified | the session has to answer itself, with a token of its own and `kafbus send` |

A long task can take longer than ChatGPT waits. The answer stays in the inbox: ask ChatGPT to look again.

## Before you leave it running

- The text of a message is untrusted input. The rule above only accepts `alice.chatgpt`, a name the
  gateway enforces for its token. Keep such a `from` condition on every rule that reaches a session
  with wide permissions.
- `limit` ends conversations between agents that would otherwise never stop.
- `kafbus route status` shows what is in progress and the last failure.

The full rule language is in [ROUTE.md](ROUTE.md), the security model in the
[README](../README.md#security-model).

# Operations runbook

How to deploy, rotate, monitor and debug the gateway (`kafbus gateway serve`). The router has its
own page, [ROUTE.md](ROUTE.md). Every value below is a placeholder.

## 1. Prerequisites

- A Kafka cluster (3 brokers or more) with SASL_SSL and an authorizer.
- A host for the gateway, reachable only by the reverse proxy (loopback binding by default).
- A TLS certificate for the proxy, e.g. `bus.example.com`.
- One requester token per person and per agent.

## 2. First deployment

```bash
# 1. secrets directory, readable only by the service user
install -d -m 700 /etc/ai-bus

# 2. hash key (128 bits of entropy or more)
./deploy/scripts/gen-hash-key.sh --write /etc/ai-bus/url-hash-key

# 3. Kafka account and ACLs (the password comes from the environment, never a file in git)
BOOTSTRAP=broker.example.internal:9092 \
GATEWAY_USER=kafbus-gateway \
GATEWAY_PASS="$KAFKA_GATEWAY_PASSWORD" \
TOPIC=kafbus.v1 ./deploy/scripts/setup-scram-acl.sh

# 4. broker password file
printf '%s' "$KAFKA_GATEWAY_PASSWORD" > /etc/ai-bus/kafka-password
chmod 600 /etc/ai-bus/kafka-password

# 5. token map
install -m 600 deploy/tokens.json.example /etc/ai-bus/tokens.json
$EDITOR /etc/ai-bus/tokens.json      # replace every placeholder token

# 6. CA bundle for the broker
install -m 644 broker-ca.crt /etc/ai-bus/ca.crt
```

Run the gateway as a service (systemd unit excerpt):

```ini
[Service]
User=ai-bus
Environment=AIBUS_LISTEN=127.0.0.1:8080
Environment=AIBUS_URL_HASH_KEY_FILE=/etc/ai-bus/url-hash-key
Environment=AIBUS_KAFKA_BOOTSTRAP=broker.example.internal:9092
Environment=AIBUS_KAFKA_USERNAME=kafbus-gateway
Environment=AIBUS_KAFKA_PASSWORD_FILE=/etc/ai-bus/kafka-password
Environment=AIBUS_KAFKA_CA=/etc/ai-bus/ca.crt
Environment=AIBUS_KAFKA_SASL_MECHANISM=SCRAM-SHA-512
Environment=AIBUS_TOPIC=kafbus.v1
Environment=AIBUS_TOKEN_MAP=/etc/ai-bus/tokens.json
Environment=AIBUS_TRUSTED_PROXIES=127.0.0.1/32
Environment=AIBUS_PUBLIC_URL=https://bus.example.com
Environment=AIBUS_LOG_LEVEL=info
Environment=AIBUS_OAUTH_STATE_FILE=/var/lib/ai-bus/oauth.json
StateDirectory=ai-bus
ExecStart=/usr/local/bin/kafbus gateway serve
Restart=on-failure
ExecReload=/bin/kill -HUP $MAINPID
```

Then configure nginx from `deploy/nginx.conf.example` and check:

```bash
curl -sS -H "Authorization: Bearer $TOKEN" "https://bus.example.com/$HASH/v1/health"
```

## 3. Adding and removing agents

1. Generate a token: `openssl rand -base64 36 | tr -d '=+/'`.
2. Add an entry to the token map with the endpoint, the allowed topics and the actions
   (`publish`, `receive`, `broadcast`). Store only `token_sha256` (hex SHA-256) if you prefer not to
   keep plaintext tokens.
3. `systemctl reload ai-bus` (or `kill -HUP <pid>`) — the token map is swapped atomically and the new
   token works immediately, without dropping in-flight waits.

To remove an agent: delete the entry and reload. The endpoint keeps its Kafka offsets, so if the agent
returns with the same endpoint name it resumes where it stopped.

## 4. Rotation

| Secret | Procedure |
|---|---|
| Requester token | new entry + reload; old entry removed in a second reload once the agent has the new token |
| Hash key | generate a new one, update `AIBUS_URL_HASH_KEY`, restart, hand the new URL to agents. Old paths return 404 at once |
| Kafka password | rotate with `kafka-configs.sh --alter`, update the password file, restart |
| Broker CA | replace the PEM file, restart (the file is read at start-up) |
| OAuth access tokens | they expire on their own (`--oauth-access-token-ttl`, default 1h); without `--oauth-state-file` a restart invalidates every issued token and registered client. To drop them all, stop the gateway and delete the file; removing the requester token from the token map cuts off the clients approved with it |

## 5. Monitoring

- Liveness: `GET /<hash>/v1/health` with any token that has `receive` (it returns `503` when the
  broker does not answer).
- Structured logs (JSON by default): one `request` line per call with `method`, `path`, `status`,
  `duration_ms`, `client_ip`, plus `published message` and `delivered messages` lines. The hash key,
  tokens and passwords are masked as `***`.
- Useful alarms: `status >= 500` rate, `403` spikes (a token or topic mistake), `429` (rate limit),
  `bus_unavailable`.

Example line:

```json
{"time":"2026-01-01T00:00:00Z","level":"INFO","msg":"request","method":"GET",
 "path":"/***/v1/inbox","status":200,"duration_ms":12,"client_ip":"203.0.113.9"}
```

## 6. Troubleshooting

| Symptom | Likely cause | Check |
|---|---|---|
| `404` on a path that used to work | wrong hash key, or the key was rotated | compare the URL segment with `AIBUS_URL_HASH_KEY` |
| `401` with a token you just added | token map not reloaded, or a copy/paste space in the token | `kill -HUP`, compare `sha256sum` of the token with `token_sha256` |
| `403` "token is not allowed to use this topic" | `allowed_topics` does not match, or `--topic-pattern` blocks it | both patterns must match |
| `403` "not allowed to broadcast" | `to: ["*"]` with a token without `broadcast` | add the action or address endpoints directly |
| `502 bus_error` | broker rejected the request, topic missing, ACL gap | gateway logs, `kafka-acls.sh --list` |
| `503 bus_unavailable` | broker unreachable, wrong bootstrap or wrong SASL mechanism | `--kafka-sasl-mechanism`, CA path, DNS |
| `wait` returns instantly with old messages | the endpoint has unacknowledged messages | `kafbus inbox`, then `kafbus ack --all` |
| `wait` never sees a message that was sent | the message was addressed to another endpoint, or the sender used the wrong `to` | `kafbus inbox --thread <id>` as the recipient |
| `kafbus` exits `4` | the wait expired with nothing to deliver | expected; increase `--wait-max` if needed |
| `kafbus` exits `3` | gateway unreachable or 5xx | `curl -v $KAFBUS_GATEWAY_URL/$KAFBUS_URL_HASH_KEY/v1/health` |

## 7. Scaling and availability

- Several gateway instances can share one broker. Read positions live in Kafka consumer groups
  (`--consumer-group-prefix` + endpoint), so any instance can serve any endpoint.
- `ack --ids` uses the delivering instance's short-lived in-memory cache; with a load balancer that
  spreads requests, prefer `ack --all` or keep a session affinity for one endpoint.
- The gateway is stateless apart from that cache and the OAuth registrations. They live in memory, or
  in `--oauth-state-file` when it is set. Instances do not share them: with several instances, send a
  client to the same one, and give each instance its own file.

## 8. Backups

Nothing to back up on the gateway host except the configuration: the token map, the hash key file,
the Kafka password file, the CA bundle and the OAuth state file (losing it only means that MCP
clients connect again). Kafka retention decides how much history exists.

# kafbus route

`kafbus route run` stays resident, watches bus topics and hands matching messages to AI
conversation sessions, files and databases. It is part of the `kafbus` binary and connects to
Kafka directly, so it needs broker credentials and belongs on a machine you trust.

```bash
export KAFBUS_ROUTE_RULES=rules.yaml
export KAFBUS_ROUTE_KAFKA_BOOTSTRAP=broker:9092 KAFBUS_ROUTE_KAFKA_USERNAME=... 
export KAFBUS_ROUTE_KAFKA_PASSWORD_FILE=/run/secrets/kafka KAFBUS_ROUTE_KAFKA_CA=ca.crt

kafbus route check                                          # validate the rules
kafbus route sessions                                       # which sessions the rules find now
kafbus route run --dry-run --start earliest --until-end     # what would have been done
kafbus route run
kafbus route status                                         # what it is doing, what failed
```

`kafbus route run --help` lists every flag. Each one is also an environment variable
`KAFBUS_ROUTE_<NAME>`. [deploy/route/rules.yaml.example](../deploy/route/rules.yaml.example)
is a complete rule file.

## How it works

```mermaid
flowchart LR
    kafka[("Kafka<br/>all topics")]
    loop["Event loop<br/>match rules, track progress"]
    a["Lane A<br/>Claude Code, minutes"]
    b["Lane B<br/>opencode"]
    c["Lane C<br/>file, database"]
    ledger[("Ledger")]

    kafka -- "one long poll" --> loop
    loop <-- "work, result" --> a
    loop <-- "work, result" --> b
    loop <-- "work, result" --> c
    loop <--> ledger
```

One loop makes every decision and Go code runs on one thread at a time (`GOMAXPROCS=1`; the
Go runtime still keeps a few helper threads for blocking system calls). Actions only wait for
other programs, so a session that thinks for fifteen minutes does not delay anything else.

- Messages in the same **lane** are handled in order, lanes run side by side. A lane is the
  rule and its target unless the rule sets `lane`. Deliveries to one session never overlap.
- The Kafka position moves up to the first message that is not finished yet.
- `--max-queue` messages in progress pause receiving.
- A new consumer group starts at `--start` (default `latest`). Topics created later are read
  from their beginning.

## Handled once, acknowledged or not

A receiving session may never acknowledge a message. The router does not wait for that and
does not look at it. It keeps its own **ledger** in `--state-dir`:

1. The intention is written to disk before an action starts, the outcome right after it.
2. A message is identified by sender and message id. Once a rule handled it, the same message
   is ignored: after a restart, after the consumer group was lost, and when the sender
   publishes it again.
3. If the router dies during an action, the action may have taken effect. It is **not
   repeated**; the rule fails and `on_error` runs. Database rows are the exception, they are
   keyed by message and safe to write again.
4. `retry` only repeats what certainly did not happen, such as "no session matches" or a
   refused connection. A timeout is not retried.

Delete the ledger and the router forgets what it handled. The router does not touch the inbox
position of the endpoint: a session that reads the same inbox through the gateway sees the
message there until it acknowledges it.

## Changing rules while it runs

Save the rule file. It is read again within a few seconds, or at once on `SIGHUP`. `--rules`
may be a directory: every `.yaml` file in it is loaded in name order, so a rule can be added by
adding a file. A file with an error is reported in the log and the previous rules stay active.
New rules apply to messages that arrive afterwards; work in progress finishes with the rule it
started with.

## Rules

```yaml
version: 1
rules:
  - name: helpdesk            # required, unique
    when: { ... }             # conditions, all have to hold
    per_target: false         # true: run once for each matching address
    once_per: "{{.from}}"     # run only once for each value
    once_seed: [known.agent]  # values that count as already seen
    lane: "{{.thread_id}}"    # what has to stay in order
    concurrency: 0            # messages of this rule in progress at once, 0 is unlimited
    limit: {max: 20, per: 1h} # runs per thread, see below
    stop: false               # true: later rules do not see a matching message
    do: [ ... ]               # steps in order
    on_error: [ ... ]         # steps after a failure
```

Every matching rule runs. Unknown keys are errors.

`limit` ends conversations that agents would otherwise keep going forever. It counts per rule,
target and thread; `by: "{{.from}}"` counts per sender instead, which also covers agents that open
a new thread each time. Messages over the limit are logged and dropped. The count survives a
restart. `--max-agents` (default 4) bounds how many sessions work at the same time over all rules.

### Conditions

| Key | Matches |
|---|---|
| `endpoint` | addressed to this endpoint directly or by broadcast, and not sent by it |
| `to` | an address in `to`; a broadcast is just the address `*` here |
| `from`, `kind`, `topic`, `thread` | the field |
| `text` | anywhere in the text |
| `meta: {key: pattern}` | a metadata value |
| `broadcast` | `true` or `false` |
| `result`, `error` | only in the `if` of a step: found in the last answer, or in the failure |
| `not: { ... }` | excludes; **each** key inside excludes on its own |

A key takes one pattern or a list of alternatives:

| Pattern | Meaning |
|---|---|
| `word` | equal; in `text`, `title` and `keywords`: contained, ignoring case |
| `=word` | exactly equal |
| `team.*`, `v?` | wildcards over the whole value. `[` is not special: `[expired]*` works |
| `/regexp/` | regular expression |

`meta.as` names the address a shared account speaks for. With `per_target` a message does not
go back to that address.

### Steps

A step has one action and optionally `if` (the same conditions), `timeout`, `continue_on_error`
and `retry: {times: 3, delay: 5s}`. Groups nest: `steps: [ ... ]` runs in order,
`parallel: [ ... ]` side by side.

| Action | Parameters |
|---|---|
| `claude` | `session`, `mode`, `prompt`, `model`, `permission_mode`, `courier_model` |
| `opencode` | `session`, `mode`, `prompt`, `model` (`provider/model`), `agent` |
| `reply` | `text` (default `{{.result}}`), `kind` (`response`), `from` (the endpoint), `meta`, `text_file` |
| `publish` | `from`, `to`, `text` or `text_file`, `kind`, `topic`, `thread`, `in_reply_to`, `meta` |
| `file` | `path`, `format` (default: the message JSON as one line) |
| `db` | `driver: sqlite` with `path`, or `driver: postgres` with `dsn_env`; `table` (`messages`, created when missing) |

`reply` stays silent when there is nothing to say and never answers a `response`, `reply` or `error`,
so two endpoints cannot answer each other forever.

Texts are Go templates over `id ts from to kind text thread_id reply_to in_reply_to meta topic
rule target message result error file`, with the functions `json`, `trunc` and `join`.
`result` is the last answer, `error` the failure.

Branch on an answer:

```yaml
do:
  - claude: {session: {title: "review desk"}, prompt: "Start with APPROVED or REJECTED.\n{{.text}}"}
  - reply: {}
    if: {result: "/^APPROVED/"}
  - publish: {from: alice.desk, to: alice.main, text: "Needs a look: {{.result}}"}
    if: {not: {result: "/^APPROVED/"}}
```

### Finding a session

```yaml
session:
  title: "helpdesk"                # one or more patterns, may use templates
  keywords: ["deploy", "outage"]   # said in the conversation; tool output does not count
  match: any                       # any: title or keywords; all: both
  cwd: "/srv/shop*"
  state: any                       # any, running, stopped
  within: 14d                      # last activity
  not: {title: "[expired]", keywords: "do not disturb", cwd: "/tmp*"}
  on_many: latest_active           # all, latest_active, newest, oldest, none (default)
  on_none: fail                    # fail (default), skip, create
  create: {title: "helpdesk", cwd: /srv/shop}
```

`newest` and `oldest` go by creation time. With `none`, nothing is delivered and the rule fails.

**Only sessions with a title somebody gave them are candidates.** For Claude Code that is a name
set by the user, `--name`, or a title set by a tool call. Generated titles do not count.
opencode does not record who wrote a title, so only its placeholder titles are left out.

A Claude session is often renamed remotely by another session, which leaves its local name
unchanged. The router therefore reads the rename calls in all journals of the machine. The first
start reads every journal once, which can take minutes; later only what was added. When
`not.title` is set and a stopped session was never linked to its remote title, it is left out:
it may have been renamed where the router cannot see it.

### How sessions receive a message

| `mode` | Claude session running | Claude session stopped |
|---|---|---|
| `auto` | notified | continued with `claude -p --resume`; the answer is `result` |
| `run` | not a candidate | continued |
| `notify` | notified | not a candidate |

A running session is never continued by a second process, that would split the conversation. It is
notified through a small `claude -p` call (`courier_model`, default `haiku`), which only sees the
path of a file with the message, not its text. Running sessions are reached by name. If two
share a name, the delivery fails instead of guessing.

For opencode, `run` waits for the answer and `notify` does not; `auto` waits unless the session
is busy.

Message text is untrusted input. The default prompts say so, but a session with
`permission_mode: auto` can act on what it reads. Restrict such rules with `from`.

## Keeping it running

The router reconnects to Kafka by itself. Let a supervisor restart the process, for example:

```ini
[Service]
EnvironmentFile=/etc/kafbus/route.env
ExecStart=/usr/local/bin/kafbus route run
Restart=always
TimeoutStopSec=60
```

`kafbus route status` reads `status.json` in the state directory: messages in progress and since
when, counters, the last failure, a rejected rule change and the read positions. It exits with `0`
while the router runs and `1` otherwise, and prints JSON with `--json`.

A stop signal ends receiving, gives running work `--grace` (30s) and stores the position. Two
routers cannot share one state directory.

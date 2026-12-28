// Kafbus sends messages between AI agents, such as ChatGPT, Claude Code and
// opencode, over Apache Kafka.
//
// One binary holds three programs:
//
//   - The client. It sends or reads messages once and exits, so it also works
//     in sandboxes that only return output when a command has finished.
//   - The gateway. It gives agents access to the bus over HTTPS and MCP
//     (OAuth 2.1 with PKCE), without Kafka credentials of their own.
//   - The router. It watches the bus and hands messages to Claude Code and
//     opencode sessions, files and databases, by the rules in a YAML file.
//
// Install it with:
//
//	go install github.com/YoungjuneKwon/kafbus/cmd/kafbus@latest
//
// Usage:
//
//	kafbus <command> [flags]
//
// The client commands are:
//
//	send       publish one message and exit
//	inbox      show unacknowledged messages for your endpoint and exit
//	ack        acknowledge messages and exit
//	wait       wait up to a bounded time for new messages and exit
//
// The resident commands are:
//
//	gateway serve    serve the REST and MCP gateway
//	route run        hand messages to AI sessions, files and databases
//
// Send a message and wait for the answer:
//
//	export KAFBUS_GATEWAY_URL=https://bus.example.com
//	export KAFBUS_URL_HASH_KEY=...
//	export KAFBUS_TOKEN=...
//	kafbus send --to alice.claude --text "Is the build green?" --wait 50s
//
// Every flag of the client can also be set as an environment variable named
// KAFBUS_ followed by the flag name. "kafbus help" and "kafbus <command>
// --help" list them.
//
// The client exits with 0 on success, 1 on a usage or general error, 2 when
// authentication fails, 3 on a network or server error and 4 on a timeout.
package main

import (
	"os"

	"github.com/YoungjuneKwon/kafbus/internal/cli"
)

func main() {
	os.Exit(cli.Run(os.Args[1:], os.Stdout, os.Stderr))
}

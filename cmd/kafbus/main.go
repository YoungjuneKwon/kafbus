// Command kafbus is the one-shot client of the Kafka AI message bus.
package main

import (
	"os"

	"github.com/YoungjuneKwon/kafbus/internal/cli"
)

func main() {
	os.Exit(cli.Run(os.Args[1:], os.Stdout, os.Stderr))
}

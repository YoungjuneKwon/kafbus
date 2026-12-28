// Command ai-bus-gateway is "kafbus gateway" under its former name, kept for
// existing deployments.
package main

import (
	"fmt"
	"os"

	"github.com/YoungjuneKwon/kafbus/internal/gateway"
)

func main() {
	if err := gateway.Run("ai-bus-gateway", os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "ai-bus-gateway:", err)
		os.Exit(1)
	}
}

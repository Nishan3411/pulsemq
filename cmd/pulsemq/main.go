// Command pulsemq runs a broker and manages a cluster.
package main

import (
	"os"

	"github.com/Nishan3411/pulsemq/internal/cli"
)

func main() { os.Exit(cli.Main(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }

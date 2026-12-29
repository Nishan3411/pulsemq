// Package cli implements the pulsemq command.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Nishan3411/pulsemq/client"
)

// Version is set at build time with -ldflags "-X .../internal/cli.Version=...".
var Version = "dev"

const usage = `PulseMQ - a distributed message queue

Servers
  pulsemq broker                 run one broker
  pulsemq cluster                run a local multi-broker cluster as child processes

Topics
  pulsemq topic create NAME      create a topic
  pulsemq topic list             list topics
  pulsemq topic describe NAME    show partitions, leaders and replicas
  pulsemq topic delete NAME      delete a topic and its data

Messages
  pulsemq produce TOPIC          send lines from standard input (or -m)
  pulsemq consume TOPIC          read as a member of a consumer group
  pulsemq tail TOPIC             read partitions directly, without a group

Consumer groups
  pulsemq group list             list groups with their lag
  pulsemq group describe NAME    show members and positions
  pulsemq group reset NAME       move a stopped group's position
  pulsemq group delete NAME      forget a stopped group

Dead letters
  pulsemq dlq list               list dead-letter queues
  pulsemq dlq show QUEUE         show unresolved messages
  pulsemq dlq redrive QUEUE      send them back to the group that failed
  pulsemq dlq discard QUEUE      drop them

Other
  pulsemq leaders balance        move leadership to the preferred replicas
  pulsemq bench                  measure throughput and latency
  pulsemq healthcheck            exit 0 if the broker answers /healthz
  pulsemq version

Run any command with -h for its flags. Client commands read PULSEMQ_BROKERS
(default 127.0.0.1:7150) and PULSEMQ_TOKEN; broker settings are listed in
.env.example.
`

type app struct {
	ctx context.Context
	in  io.Reader
	out io.Writer
	err io.Writer
}

type usageError struct{ error }

func usagef(f string, a ...any) error { return usageError{fmt.Errorf(f, a...)} }

// Main runs the command and returns its exit status.
func Main(args []string, in io.Reader, out, errw io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	a := &app{ctx, in, out, errw}
	err := a.run(args)
	var ue usageError
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		return 0
	case errors.As(err, &ue):
		fmt.Fprintf(errw, "%v\nRun \"pulsemq help\" for usage.\n", err)
		return 2
	}
	fmt.Fprintf(errw, "error: %v\n", err)
	return 1
}

func (a *app) run(args []string) error {
	if len(args) == 0 {
		fmt.Fprint(a.out, usage)
		return nil
	}
	cmd, rest := args[0], args[1:]
	sub := ""
	switch cmd {
	case "topic", "group", "dlq", "leaders":
		if len(rest) == 0 {
			return usagef("%s needs a subcommand", cmd)
		}
		sub, rest = rest[0], rest[1:]
	}
	handlers := map[string]func([]string) error{
		"broker ": a.broker, "cluster ": a.cluster, "bench ": a.bench, "healthcheck ": a.healthcheck,
		"topic create": a.topicCreate, "topic list": a.topicList, "topic describe": a.topicDescribe, "topic delete": a.topicDelete,
		"produce ": a.produce, "consume ": a.consume, "tail ": a.tail,
		"group list": a.groupList, "group describe": a.groupDescribe, "group reset": a.groupReset, "group delete": a.groupDelete,
		"dlq list": a.dlqList, "dlq show": a.dlqShow, "dlq redrive": a.dlqRedrive, "dlq discard": a.dlqDiscard,
		"leaders balance": a.leadersBalance,
	}
	switch cmd {
	case "help", "-h", "--help":
		fmt.Fprint(a.out, usage)
		return nil
	case "version":
		fmt.Fprintln(a.out, "pulsemq", Version)
		return nil
	}
	h := handlers[cmd+" "+sub]
	if h == nil {
		return usagef("unknown command %q", strings.TrimSpace(cmd+" "+sub))
	}
	return h(rest)
}

func (a *app) flags(name, args string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(a.err)
	fs.Usage = func() {
		fmt.Fprintf(a.err, "Usage: pulsemq %s [flags] %s\n", name, args)
		fs.PrintDefaults()
	}
	return fs
}

// parse accepts flags before and after positional arguments and checks how many
// of the latter there are.
func parse(fs *flag.FlagSet, args []string, want int) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, err
			}
			return nil, usageError{err}
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(pos) != want {
		fs.Usage()
		return nil, usagef("%s takes %d argument(s), got %d", fs.Name(), want, len(pos))
	}
	return pos, nil
}

// env returns the value of the environment variable, or of the file named by
// KEY_FILE, which is how container secrets are usually provided.
func env(key, def string) (string, error) {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v, nil
	}
	if path := os.Getenv(key + "_FILE"); path != "" {
		b, err := os.ReadFile(path)
		return strings.TrimSpace(string(b)), err
	}
	return def, nil
}

func (a *app) connect() (*client.Client, error) {
	brokers, err := env("PULSEMQ_BROKERS", "127.0.0.1:7150")
	if err != nil {
		return nil, err
	}
	token, err := env("PULSEMQ_TOKEN", "")
	if err != nil {
		return nil, err
	}
	return client.New(client.Config{Brokers: strings.Split(brokers, ","), Token: token, ClientID: "pulsemq-cli", RequestTimeout: 15 * time.Second})
}

// with runs fn with a connected client.
func (a *app) with(fn func(*client.Client) error) error {
	c, err := a.connect()
	if err != nil {
		return err
	}
	defer c.Close()
	return fn(c)
}

// size parses "512", "64KB", "1MB", "2GB"; -1 is unlimited.
func size(s string) (int64, error) {
	mult := int64(1)
	u := strings.ToUpper(strings.TrimSpace(s))
	for suffix, m := range map[string]int64{"KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30} {
		if v, ok := strings.CutSuffix(u, suffix); ok {
			u, mult = v, m
			break
		}
	}
	n, err := strconv.ParseInt(u, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a size like 512, 64KB or 1GB", s)
	}
	return n * mult, nil
}

func bytesText(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}

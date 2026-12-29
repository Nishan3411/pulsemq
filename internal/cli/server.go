package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Nishan3411/pulsemq/internal/broker"
	"github.com/Nishan3411/pulsemq/internal/replication"
)

// setting is a broker option that can come from a flag or the environment.
type setting struct {
	flag, env, def, help string
	set                  func(*broker.Config, string) error
}

func intTo[T int | int32 | int64](p func(*broker.Config) *T) func(*broker.Config, string) error {
	return func(c *broker.Config, s string) error {
		n, err := strconv.ParseInt(s, 10, 32)
		*p(c) = T(n)
		return err
	}
}

func sizeTo(set func(*broker.Config, int64)) func(*broker.Config, string) error {
	return func(c *broker.Config, s string) error { n, err := size(s); set(c, n); return err }
}

func durTo(set func(*broker.Config, time.Duration)) func(*broker.Config, string) error {
	return func(c *broker.Config, s string) error { d, err := time.ParseDuration(s); set(c, d); return err }
}

func str(p func(*broker.Config) *string) func(*broker.Config, string) error {
	return func(c *broker.Config, s string) error { *p(c) = s; return nil }
}

var settings = []setting{
	{"id", "PULSEMQ_ID", "1", "broker ID, unique in the cluster", intTo(func(c *broker.Config) *int32 { return &c.ID })},
	{"listen", "PULSEMQ_LISTEN", "127.0.0.1:7150", "address of the binary protocol", str(func(c *broker.Config) *string { return &c.Listen })},
	{"advertise", "PULSEMQ_ADVERTISE", "", "address shown to clients (default: the listen address)", str(func(c *broker.Config) *string { return &c.Advertise })},
	{"http", "PULSEMQ_HTTP", "127.0.0.1:7160", "address of the HTTP API, dashboard and metrics; \"off\" disables it", func(c *broker.Config, s string) error {
		if c.HTTP = s; s == "off" {
			c.HTTP = ""
		}
		return nil
	}},
	{"data", "PULSEMQ_DATA_DIR", "data", "data directory", str(func(c *broker.Config) *string { return &c.DataDir })},
	{"peers", "PULSEMQ_PEERS", "", "all brokers as id=host:port,... including this one (default: a single broker)", func(c *broker.Config, s string) (err error) {
		c.Peers, err = broker.ParsePeers(s)
		return err
	}},
	{"fsync", "PULSEMQ_FSYNC", "interval", "always, interval or never; see docs/ARCHITECTURE.md for what each survives", func(c *broker.Config, s string) error {
		c.Fsync = replication.FsyncPolicy(s)
		return nil
	}},
	{"fsync-every", "PULSEMQ_FSYNC_EVERY", "100ms", "flush period for -fsync interval", durTo(func(c *broker.Config, d time.Duration) { c.FsyncEvery = d })},
	{"election-timeout", "PULSEMQ_ELECTION_TIMEOUT", "1s", "how long followers wait for a silent leader", durTo(func(c *broker.Config, d time.Duration) { c.ElectionTimeout = d })},
	{"partitions", "PULSEMQ_DEFAULT_PARTITIONS", "3", "partitions of a topic that does not specify them", intTo(func(c *broker.Config) *int32 { return &c.DefaultPartitions })},
	{"replication-factor", "PULSEMQ_DEFAULT_REPLICATION_FACTOR", "0", "replicas of a topic that does not specify them (0: up to 3)", intTo(func(c *broker.Config) *int32 { return &c.DefaultRF })},
	{"retention", "PULSEMQ_RETENTION", "168h", "default age after which records are deleted; 0 keeps them", func(c *broker.Config, s string) error {
		d, err := time.ParseDuration(s)
		if c.RetentionMs = d.Milliseconds(); d == 0 {
			c.RetentionMs = -1
		}
		return err
	}},
	{"retention-bytes", "PULSEMQ_RETENTION_BYTES", "-1", "default size limit per partition; -1 is unlimited", sizeTo(func(c *broker.Config, n int64) { c.RetentionBytes = n })},
	{"segment-bytes", "PULSEMQ_SEGMENT_BYTES", "64MB", "default log segment size", sizeTo(func(c *broker.Config, n int64) { c.SegmentBytes = n })},
	{"max-message-bytes", "PULSEMQ_MAX_MESSAGE_BYTES", "1MB", "largest accepted record", sizeTo(func(c *broker.Config, n int64) { c.MaxMessageBytes = int(n) })},
	{"max-connections", "PULSEMQ_MAX_CONNECTIONS", "2000", "connection limit", intTo(func(c *broker.Config) *int { return &c.MaxConnections })},
}

func (a *app) broker(args []string) error {
	fs := a.flags("broker", "")
	values := make([]*string, len(settings))
	for i, s := range settings {
		def, err := env(s.env, s.def)
		if err != nil {
			return err
		}
		values[i] = fs.String(s.flag, def, s.help+" [$"+s.env+"]")
	}
	insecure := fs.Bool("allow-insecure", os.Getenv("PULSEMQ_ALLOW_INSECURE") == "true", "allow non-loopback addresses without tokens [$PULSEMQ_ALLOW_INSECURE]")
	level := fs.String("log-level", envDefault("PULSEMQ_LOG_LEVEL", "info"), "debug, info, warn or error [$PULSEMQ_LOG_LEVEL]")
	format := fs.String("log-format", envDefault("PULSEMQ_LOG_FORMAT", "text"), "text or json [$PULSEMQ_LOG_FORMAT]")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	cfg := broker.Config{AllowInsecure: *insecure}
	for i, s := range settings {
		if err := s.set(&cfg, *values[i]); err != nil {
			return usagef("-%s: %v", s.flag, err)
		}
	}
	// Tokens come only from the environment: flags are visible in the process list.
	for key, p := range map[string]*string{"PULSEMQ_ADMIN_TOKEN": &cfg.AdminToken, "PULSEMQ_CLIENT_TOKEN": &cfg.ClientToken, "PULSEMQ_CLUSTER_TOKEN": &cfg.ClusterToken} {
		v, err := env(key, "")
		if err != nil {
			return err
		}
		*p = v
	}
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(*level)); err != nil {
		return usagef("-log-level: %v", err)
	}
	opts := &slog.HandlerOptions{Level: lv}
	if *format == "json" {
		cfg.Logger = slog.New(slog.NewJSONHandler(a.err, opts))
	} else {
		cfg.Logger = slog.New(slog.NewTextHandler(a.err, opts))
	}
	b, err := broker.Start(cfg)
	if err != nil {
		return err
	}
	fmt.Fprintf(a.out, "PulseMQ broker %d ready: protocol %s", cfg.ID, b.Addr())
	if b.HTTPAddr() != "" {
		fmt.Fprintf(a.out, ", dashboard http://%s", b.HTTPAddr())
	}
	fmt.Fprintln(a.out)
	<-a.ctx.Done()
	cfg.Logger.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return b.Shutdown(ctx)
}

func envDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// cluster starts several brokers as child processes. They are real, separate
// processes, so one can be killed to watch the others take over.
func (a *app) cluster(args []string) error {
	fs := a.flags("cluster", "")
	n := fs.Int("brokers", 3, "number of brokers")
	port := fs.Int("port", 7150, "first protocol port; brokers use consecutive ports")
	httpPort := fs.Int("http-port", 7160, "first HTTP port")
	data := fs.String("data", envDefault("PULSEMQ_DATA_DIR", ".pulsemq"), "parent of the brokers' data directories")
	fsync := fs.String("fsync", envDefault("PULSEMQ_FSYNC", "interval"), "always, interval or never")
	level := fs.String("log-level", "warn", "log level of the brokers")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	if *n < 1 || *n > 9 {
		return usagef("-brokers must be between 1 and 9")
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	var peers []string
	for i := 0; i < *n; i++ {
		peers = append(peers, fmt.Sprintf("%d=127.0.0.1:%d", i+1, *port+i))
	}
	var wg sync.WaitGroup
	var cmds []*exec.Cmd
	stopAll := func() {
		for _, c := range cmds {
			_ = c.Process.Signal(syscall.SIGTERM)
		}
		wg.Wait()
	}
	fmt.Fprintf(a.out, "Starting %d brokers, data in %s\n", *n, *data)
	for i := 0; i < *n; i++ {
		c := exec.Command(exe, "broker", "-id", strconv.Itoa(i+1), "-listen", fmt.Sprintf("127.0.0.1:%d", *port+i),
			"-http", fmt.Sprintf("127.0.0.1:%d", *httpPort+i), "-data", filepath.Join(*data, fmt.Sprintf("broker-%d", i+1)),
			"-peers", strings.Join(peers, ","), "-fsync", *fsync, "-log-level", *level)
		c.Stdout, c.Stderr = a.err, a.err
		c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // Ctrl-C reaches only this supervisor, which stops them in order
		if err := c.Start(); err != nil {
			stopAll()
			return err
		}
		cmds = append(cmds, c)
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := c.Wait()
			if a.ctx.Err() == nil {
				fmt.Fprintf(a.out, "broker %d (pid %d) exited: %v\n", i+1, c.Process.Pid, err)
			}
		}()
		fmt.Fprintf(a.out, "  broker %d  pid %-6d  127.0.0.1:%d  http://127.0.0.1:%d\n", i+1, c.Process.Pid, *port+i, *httpPort+i)
	}
	fmt.Fprintf(a.out, "Dashboard: http://127.0.0.1:%d   Stop with Ctrl-C.\n", *httpPort)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-a.ctx.Done():
		stopAll()
		return nil
	case <-done:
		return errors.New("all brokers exited")
	}
}

// healthcheck lets a container without curl test its own broker.
func (a *app) healthcheck(args []string) error {
	fs := a.flags("healthcheck", "")
	addr := fs.String("http", envDefault("PULSEMQ_HTTP", "127.0.0.1:7160"), "HTTP address of the broker")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	host, port, err := net.SplitHostPort(*addr)
	if err != nil {
		return err
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get("http://" + net.JoinHostPort(host, port) + "/healthz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

var _ flag.Value = (*listFlag)(nil)

// listFlag collects a repeatable flag.
type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(s string) error { *l = append(*l, s); return nil }

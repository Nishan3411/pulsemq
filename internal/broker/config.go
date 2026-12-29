package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Nishan3411/pulsemq/internal/replication"
	"github.com/Nishan3411/pulsemq/internal/storage"
)

// Config configures a broker. cmd/pulsemq fills it from flags and environment.
type Config struct {
	ID        int32
	Listen    string           // binary protocol address
	Advertise string           // address other brokers and clients use; defaults to Listen
	HTTP      string           // HTTP API, dashboard and metrics; empty disables it
	DataDir   string           // created if missing
	Peers     map[int32]string // every broker in the cluster, including this one

	Fsync           replication.FsyncPolicy
	FsyncEvery      time.Duration
	ElectionTimeout time.Duration

	DefaultPartitions int32
	DefaultRF         int32
	RetentionMs       int64
	RetentionBytes    int64
	SegmentBytes      int64
	RetentionEvery    time.Duration
	MaxMessageBytes   int
	MaxRequestBytes   int
	MaxConnections    int
	SnapshotEvery     int64 // applied records between snapshots of internal topics

	// Tokens; when all are empty, authentication is off, which Validate allows
	// only on loopback addresses.
	AdminToken    string
	ClientToken   string
	ClusterToken  string
	AllowInsecure bool

	Logger *slog.Logger
}

func (c *Config) authEnabled() bool { return c.AdminToken != "" || c.ClientToken != "" }

// ParsePeers parses "1=host:port,2=host:port".
func ParsePeers(s string) (map[int32]string, error) {
	out := map[int32]string{}
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		n, err := strconv.ParseInt(id, 10, 32)
		if !ok || err != nil || n <= 0 {
			return nil, fmt.Errorf("peer %q is not of the form id=host:port", part)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("peer %q: %w", part, err)
		}
		if out[int32(n)] != "" {
			return nil, fmt.Errorf("broker ID %d is listed twice", n)
		}
		out[int32(n)] = addr
	}
	return out, nil
}

func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (c *Config) validate() error {
	if c.ID <= 0 {
		return errors.New("broker ID must be positive")
	}
	if c.Listen == "" || c.DataDir == "" {
		return errors.New("listen address and data directory are required")
	}
	if c.Advertise == "" {
		c.Advertise = c.Listen
	}
	if len(c.Peers) == 0 {
		c.Peers = map[int32]string{c.ID: c.Advertise}
	}
	if c.Peers[c.ID] == "" {
		return fmt.Errorf("the peer list does not contain this broker (ID %d)", c.ID)
	}
	switch c.Fsync {
	case "":
		c.Fsync = replication.FsyncInterval
	case replication.FsyncAlways, replication.FsyncInterval, replication.FsyncNever:
	default:
		return fmt.Errorf("unknown fsync policy %q", c.Fsync)
	}
	if !c.AllowInsecure {
		exposed := !loopback(c.Listen) || (c.HTTP != "" && !loopback(c.HTTP))
		if exposed && c.AdminToken == "" {
			return errors.New("refusing to listen on a non-loopback address without an admin token")
		}
		if exposed && len(c.Peers) > 1 && c.ClusterToken == "" {
			return errors.New("refusing to replicate over a non-loopback address without a cluster token")
		}
	}
	setDefault(&c.ElectionTimeout, time.Second)
	setDefault(&c.FsyncEvery, 100*time.Millisecond)
	setDefault(&c.DefaultPartitions, 3)
	setDefault(&c.DefaultRF, int32(min(3, len(c.Peers))))
	setDefault(&c.RetentionMs, (7 * 24 * time.Hour).Milliseconds())
	setDefault(&c.RetentionBytes, -1)
	setDefault(&c.SegmentBytes, 64<<20)
	setDefault(&c.RetentionEvery, 30*time.Second)
	setDefault(&c.MaxMessageBytes, 1<<20)
	setDefault(&c.MaxRequestBytes, 32<<20)
	setDefault(&c.MaxConnections, 2000)
	setDefault(&c.SnapshotEvery, 5000)
	if int(c.DefaultRF) > len(c.Peers) {
		return fmt.Errorf("replication factor %d needs more brokers than the cluster has (%d)", c.DefaultRF, len(c.Peers))
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return nil
}

func setDefault[T comparable](p *T, v T) {
	var zero T
	if *p == zero {
		*p = v
	}
}

type identity struct {
	Broker  int32   `json:"broker"`
	Cluster []int32 `json:"cluster"`
}

// checkIdentity binds the data directory to one broker ID and one set of
// brokers. Elections count votes against that set, so changing it on an
// existing cluster could elect two leaders.
func checkIdentity(dir string, id int32, peers map[int32]string) error {
	want := identity{Broker: id}
	for p := range peers {
		want.Cluster = append(want.Cluster, p)
	}
	slices.Sort(want.Cluster)
	path := filepath.Join(dir, "broker.json")
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		b, _ = json.Marshal(want)
		return storage.WriteFileAtomic(path, b)
	}
	if err != nil {
		return err
	}
	var have identity
	if err := json.Unmarshal(b, &have); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if have.Broker != want.Broker || !slices.Equal(have.Cluster, want.Cluster) {
		return fmt.Errorf("%s belongs to broker %d of cluster %v, not broker %d of %v; changing the broker set of an existing cluster is not supported",
			dir, have.Broker, have.Cluster, want.Broker, want.Cluster)
	}
	return nil
}

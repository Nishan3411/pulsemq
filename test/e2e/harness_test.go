// Package e2e tests real broker processes: they are started from the built
// binary, killed with SIGKILL, frozen with SIGSTOP and restarted.
package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Nishan3411/pulsemq/client"
	"github.com/Nishan3411/pulsemq/internal/broker"
)

var binary string

func TestMain(m *testing.M) {
	if os.Getenv("PULSEMQ_E2E_VICTIM") != "" {
		victim() // this process is a consumer that a test will kill
		return
	}
	dir, err := os.MkdirTemp("", "pulsemq-e2e")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "pulsemq")
	args := []string{"build", "-o", binary}
	if os.Getenv("PULSEMQ_E2E_RACE") != "" {
		args = append(args, "-race") // race-detect the broker processes as well
	}
	if out, err := exec.Command("go", append(args, "github.com/Nishan3411/pulsemq/cmd/pulsemq")...).CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build failed: %v\n%s", err, out)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

var portMu sync.Mutex
var nextPort = 7170

// port returns a free port from this project's range.
func port(t testing.TB) int {
	portMu.Lock()
	defer portMu.Unlock()
	for range 60 {
		p := nextPort
		if nextPort++; nextPort > 7199 {
			nextPort = 7170
		}
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		if err == nil {
			l.Close()
			return p
		}
	}
	t.Fatal("no free port in 7170-7199")
	return 0
}

type proc struct {
	id    int
	args  []string
	addr  string
	data  string
	cmd   *exec.Cmd
	log   *os.File
	ended chan struct{}
}

type cluster struct {
	t     testing.TB
	procs []*proc
}

func startCluster(t testing.TB, n int, extra ...string) *cluster {
	t.Helper()
	c := &cluster{t: t}
	dir := t.TempDir()
	var peers []string
	for i := 1; i <= n; i++ {
		p := &proc{id: i, addr: fmt.Sprintf("127.0.0.1:%d", port(t)), data: filepath.Join(dir, fmt.Sprint(i))}
		peers = append(peers, fmt.Sprintf("%d=%s", i, p.addr))
		c.procs = append(c.procs, p)
	}
	for _, p := range c.procs {
		p.args = append([]string{"broker", "-id", fmt.Sprint(p.id), "-listen", p.addr, "-http", "off", "-data", p.data, "-peers", strings.Join(peers, ","), "-election-timeout", "600ms"}, extra...)
		var err error
		if p.log, err = os.Create(filepath.Join(dir, fmt.Sprintf("broker-%d.log", p.id))); err != nil {
			t.Fatal(err)
		}
		c.start(p)
	}
	t.Cleanup(func() {
		for _, p := range c.procs {
			c.kill(p)
			if b, _ := os.ReadFile(p.log.Name()); strings.Contains(string(b), "DATA RACE") || strings.Contains(string(b), "panic:") || strings.Contains(string(b), ": stopped:") {
				t.Errorf("broker %d reported a serious fault:\n%s", p.id, b)
			} else if t.Failed() {
				t.Logf("broker %d log:\n%s", p.id, b)
			}
			p.log.Close()
		}
	})
	return c
}

func (c *cluster) start(p *proc) {
	c.t.Helper()
	p.cmd = exec.Command(binary, p.args...)
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	if err := p.cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	p.ended = make(chan struct{})
	go func(cmd *exec.Cmd, ended chan struct{}) { _ = cmd.Wait(); close(ended) }(p.cmd, p.ended)
}

// kill sends SIGKILL: no flushing, no goodbye.
func (c *cluster) kill(p *proc) {
	if p.cmd != nil {
		_ = p.cmd.Process.Kill()
		<-p.ended
		p.cmd = nil
	}
}

func (c *cluster) terminate(p *proc) {
	c.t.Helper()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.ended:
	case <-time.After(20 * time.Second):
		c.t.Fatalf("broker %d ignored SIGTERM", p.id)
	}
	if code := p.cmd.ProcessState.ExitCode(); code != 0 {
		c.t.Fatalf("broker %d exited with status %d after SIGTERM", p.id, code)
	}
	p.cmd = nil
}

func (c *cluster) signal(p *proc, s syscall.Signal) {
	if err := p.cmd.Process.Signal(s); err != nil {
		c.t.Fatal(err)
	}
}

// freeze stops a broker and returns once it no longer runs. SIGSTOP is delivered
// asynchronously, so without the wait the broker could still copy a record.
func (c *cluster) freeze(p *proc) {
	c.t.Helper()
	c.signal(p, syscall.SIGSTOP)
	eventually(c.t, 5*time.Second, "a broker to freeze", func() bool {
		state, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(p.cmd.Process.Pid)).Output()
		return err == nil && strings.HasPrefix(strings.TrimSpace(string(state)), "T")
	})
}

func (c *cluster) addrs() (out []string) {
	for _, p := range c.procs {
		out = append(out, p.addr)
	}
	return out
}

func (c *cluster) client() *client.Client {
	c.t.Helper()
	cl, err := client.New(client.Config{Brokers: c.addrs(), RequestTimeout: 40 * time.Second})
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(cl.Close)
	return cl
}

func ctxT(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func ok(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t testing.TB, d time.Duration, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func view(cl *client.Client) (*broker.ClusterView, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var v broker.ClusterView
	return &v, cl.Admin(ctx, "cluster", struct{}{}, &v)
}

func topicView(cl *client.Client, name string) *broker.TopicView {
	v, err := view(cl)
	if err != nil {
		return nil
	}
	for i := range v.Topics {
		if v.Topics[i].Name == name {
			return &v.Topics[i]
		}
	}
	return nil
}

func group(cl *client.Client, name string) *broker.GroupView {
	v, err := view(cl)
	if err != nil {
		return nil
	}
	for i := range v.Groups {
		if v.Groups[i].Name == name {
			return &v.Groups[i]
		}
	}
	return nil
}

func (c *cluster) proc(id int32) *proc { return c.procs[id-1] }

// stored reads a whole topic and returns the values per partition in order.
func stored(t testing.TB, cl *client.Client, topic string) [][]string {
	t.Helper()
	ctx := ctxT(t, time.Minute)
	md, err := cl.Metadata(ctx, topic)
	ok(t, err)
	out := make([][]string, len(md.Topics[0].Partitions))
	for p := range out {
		for off := int64(0); ; {
			f, err := cl.Fetch(ctx, topic, int32(p), off, 4<<20, 0)
			ok(t, err)
			for _, r := range f.Records {
				out[p] = append(out[p], string(r.Value))
			}
			if f.Next == off {
				if f.HW > off {
					t.Fatalf("partition %d: read stopped at %d before %d", p, off, f.HW)
				}
				break
			}
			off = f.Next
		}
	}
	return out
}

// segments concatenates the log files of a partition as they are on disk.
func (p *proc) segments(t testing.TB, topic string, partition int) []byte {
	t.Helper()
	dirs, _ := filepath.Glob(filepath.Join(p.data, "partitions", fmt.Sprintf("*-%s-%d", topic, partition)))
	if len(dirs) != 1 {
		t.Fatalf("broker %d has %d directories for %s/%d", p.id, len(dirs), topic, partition)
	}
	files, _ := filepath.Glob(filepath.Join(dirs[0], "*.log"))
	var out []byte
	for _, f := range files { // Glob sorts, and names are zero-padded offsets
		b, err := os.ReadFile(f)
		ok(t, err)
		out = append(out, b...)
	}
	return out
}

type producerRun struct {
	mu    sync.Mutex
	acked map[string]bool
	errs  int
	err   error // the first one
	done  chan struct{}
	stop  chan struct{}
}

// publish sends numbered records with the given number of keys until stopped.
func publish(cl *client.Client, topic string, keys int, every time.Duration) *producerRun {
	r := &producerRun{acked: map[string]bool{}, done: make(chan struct{}), stop: make(chan struct{})}
	p := cl.NewProducer(client.ProducerConfig{BatchRecords: 50})
	go func() {
		defer close(r.done)
		defer p.Close()
		for i := 0; ; i++ {
			select {
			case <-r.stop:
				return
			default:
			}
			v := fmt.Sprintf("%d:%d", i%keys, i/keys)
			_ = p.Send(topic, client.Record{Key: []byte(fmt.Sprint(i % keys)), Value: []byte(v)}, func(_ client.Placement, err error) {
				r.mu.Lock()
				defer r.mu.Unlock()
				if err != nil {
					if r.errs++; r.err == nil {
						r.err = err
					}
				} else {
					r.acked[v] = true
				}
			})
			if every > 0 {
				time.Sleep(every)
			}
		}
	}()
	return r
}

func (r *producerRun) finish() (acked map[string]bool, errs int) {
	close(r.stop)
	<-r.done
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.acked, r.errs
}

func (r *producerRun) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.acked)
}

// checkStored verifies that every acknowledged record is stored exactly once
// and that each key's records are in the order they were sent.
func checkStored(t testing.TB, parts [][]string, acked map[string]bool) {
	t.Helper()
	count := map[string]int{}
	last := map[string]int{}
	for p, values := range parts {
		for _, v := range values {
			count[v]++
			var key, n int
			fmt.Sscanf(v, "%d:%d", &key, &n)
			k := fmt.Sprint(key)
			if prev, seen := last[k]; seen && n <= prev {
				t.Errorf("partition %d: key %s has %d after %d", p, k, n, prev)
			}
			last[k] = n
		}
	}
	missing, repeated := 0, 0
	for v := range acked {
		if count[v] == 0 {
			missing++
		}
	}
	for _, n := range count {
		if n > 1 {
			repeated++
		}
	}
	if missing > 0 || repeated > 0 {
		t.Errorf("%d acknowledged records are missing and %d are stored more than once", missing, repeated)
	}
}

// victim joins a group, takes messages without settling them and waits to be
// killed.
func victim() {
	cl, err := client.New(client.Config{Brokers: strings.Split(os.Getenv("PULSEMQ_E2E_VICTIM"), ","), ClientID: "victim"})
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	s, err := cl.NewConsumer(ctx, client.ConsumerConfig{Group: "g", Topics: []string{"t"}, SessionTimeout: time.Second, BackoffInitial: 10 * time.Millisecond})
	if err != nil {
		panic(err)
	}
	for {
		msgs, err := s.Poll(ctx, 100, time.Second)
		if err != nil {
			panic(err)
		}
		if len(msgs) > 0 {
			var values []string
			for _, m := range msgs {
				values = append(values, string(m.Value))
			}
			b, _ := json.Marshal(values)
			fmt.Println(string(b))
			select {}
		}
	}
}

var errStale = client.ErrStale

func ignoreStale(err error) error {
	if errors.Is(err, errStale) {
		return nil
	}
	return err
}

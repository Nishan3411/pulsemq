// Command ecommerce shows an order service publishing to four independent
// services: payment, inventory, notification and shipping. Each runs as its own
// process. The demo kills one, lets it catch up, and follows a message that
// cannot be processed into the dead-letter queue and back.
//
// Start it with examples/ecommerce/run.sh. It checks its own results and exits
// with an error if any service missed or repeated an order.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/Nishan3411/pulsemq/client"
)

func main() {
	service := flag.String("service", "", "run one service (used by the demo itself)")
	ledgerPath := flag.String("ledger", "", "file in which the service records handled orders")
	brokers := flag.String("brokers", "", "use a running cluster instead of starting one")
	binary := flag.String("pulsemq", "bin/pulsemq", "the pulsemq program, to start a cluster")
	port := flag.Int("port", 7150, "first broker port of the started cluster")
	httpPort := flag.Int("http-port", 7160, "first dashboard port of the started cluster")
	exit := flag.Bool("exit", false, "stop at the end instead of keeping the cluster for the dashboard")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	if *service != "" {
		err = serve(ctx, *service, *ledgerPath, client.Config{Brokers: strings.Split(*brokers, ","), ClientID: *service, Token: os.Getenv("PULSEMQ_TOKEN")})
	} else {
		err = demo(ctx, *brokers, *binary, *port, *httpPort, *exit)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "ecommerce:", err)
		os.Exit(1)
	}
}

type shop struct {
	ctx      context.Context
	c        *client.Client
	orders   *client.Producer
	brokers  string
	dir      string
	procs    map[string]*exec.Cmd
	started  time.Time
	nextID   int
	expected []string
}

func demo(ctx context.Context, brokers, binary string, port, httpPort int, exit bool) error {
	dir, err := os.MkdirTemp("", "pulsemq-shop-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if brokers == "" {
		cluster := exec.Command(binary, "cluster", "-data", filepath.Join(dir, "data"), "-port", fmt.Sprint(port), "-http-port", fmt.Sprint(httpPort), "-log-level", "error")
		cluster.Stderr = os.Stderr
		cluster.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // Ctrl-C reaches the demo, which stops the cluster last
		if err := cluster.Start(); err != nil {
			return fmt.Errorf("cannot start a cluster: %w", err)
		}
		defer func() {
			_ = cluster.Process.Signal(syscall.SIGTERM)
			_ = cluster.Wait()
		}()
		brokers = fmt.Sprintf("127.0.0.1:%d,127.0.0.1:%d,127.0.0.1:%d", port, port+1, port+2)
	}
	c, err := client.New(client.Config{Brokers: strings.Split(brokers, ","), ClientID: "order-service", Token: os.Getenv("PULSEMQ_TOKEN")})
	if err != nil {
		return err
	}
	defer c.Close()
	s := &shop{ctx: ctx, c: c, brokers: brokers, dir: dir, procs: map[string]*exec.Cmd{}, started: time.Now()}
	defer s.stopAll()
	if err := c.EnsureTopic(ctx, client.TopicConfig{Name: topic, Partitions: 3}); err != nil {
		return err
	}
	s.orders = c.NewProducer(client.ProducerConfig{})
	defer s.orders.Close()
	if err := s.play(); err != nil {
		return err
	}
	if exit {
		return nil
	}
	fmt.Printf("\nThe services keep running and an order arrives every 100 ms.\nDashboard: http://127.0.0.1:%d   Stop with Ctrl-C.\n", httpPort)
	for ctx.Err() == nil {
		if err := s.publish(1, "SW1A 1AA"); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

func (s *shop) say(format string, args ...any) {
	fmt.Printf("%6.2fs  %s\n", time.Since(s.started).Seconds(), fmt.Sprintf(format, args...))
}

func (s *shop) play() error {
	names := []string{"payment", "inventory", "notification", "shipping"}
	fmt.Println("1. Four services subscribe to the topic \"orders\"")
	for _, n := range names {
		if err := s.start(n); err != nil {
			return err
		}
	}
	if err := s.wait("the services to join", func(v *view) bool { return len(v.active()) == len(names) }); err != nil {
		return err
	}
	if err := s.publish(200, "SW1A 1AA"); err != nil {
		return err
	}
	if err := s.wait("everyone to finish", func(v *view) bool { return v.lag(names...) == 0 }); err != nil {
		return err
	}
	s.say("200 orders published, each processed by all four services")

	fmt.Println("\n2. The notification service crashes (SIGKILL) while orders keep coming")
	s.kill("notification")
	if err := s.publish(300, "SW1A 1AA"); err != nil {
		return err
	}
	if err := s.wait("the other services", func(v *view) bool { return v.lag("payment", "inventory", "shipping") == 0 }); err != nil {
		return err
	}
	v, err := s.view()
	if err != nil {
		return err
	}
	s.say("300 more orders: payment, inventory and shipping are done, notification is %d behind", v.lag("notification"))

	fmt.Println("\n3. It comes back")
	back := time.Now()
	if err := s.start("notification"); err != nil {
		return err
	}
	if err := s.wait("notification to catch up", func(v *view) bool { return v.lag("notification") == 0 }); err != nil {
		return err
	}
	s.say("notification caught up in %.1f s", time.Since(back).Seconds())

	fmt.Println("\n4. An order without a postcode arrives, which shipping cannot handle")
	if err := s.publish(1, ""); err != nil {
		return err
	}
	poison := s.expected[len(s.expected)-1]
	if err := s.publish(50, "SW1A 1AA"); err != nil {
		return err
	}
	if err := s.wait("the dead letter", func(v *view) bool { return v.lag("shipping") == 0 && v.dead("shipping") == 1 }); err != nil {
		return err
	}
	var letters struct {
		Letters []struct {
			Reason   string `json:"reason"`
			Attempts int    `json:"attempts"`
		} `json:"letters"`
	}
	if err := s.c.Admin(s.ctx, "dlq.list", map[string]string{"topic": topic + ".shipping.dlq"}, &letters); err != nil {
		return err
	}
	if len(letters.Letters) != 1 {
		return fmt.Errorf("the dead-letter queue has %d messages, want 1", len(letters.Letters))
	}
	s.say("shipping tried %d times, then set it aside: %q", letters.Letters[0].Attempts, letters.Letters[0].Reason)
	s.say("the 50 orders behind it were shipped; the other services handled all 51")

	fmt.Println("\n5. A fixed shipping service is deployed and the message is sent back")
	s.stop("shipping")
	if err := s.start("shipping", "SHIPPING_VERSION=2"); err != nil {
		return err
	}
	if err := s.c.Admin(s.ctx, "dlq.redrive", map[string]any{"topic": topic + ".shipping.dlq", "all": true}, nil); err != nil {
		return err
	}
	if err := s.wait("the order to ship", func(v *view) bool {
		return v.lag(names...) == 0 && v.dead("shipping") == 0 && slices.Contains(s.handled("shipping"), poison)
	}); err != nil {
		return err
	}
	s.say("%s was shipped; only shipping received it again", poison)

	fmt.Println("\nCheck: orders handled by each service, from its own ledger")
	for _, n := range names {
		got := s.handled(n)
		slices.Sort(got)
		if !slices.Equal(got, s.expected) {
			return fmt.Errorf("%s handled %d orders, want each of the %d exactly once", n, len(got), len(s.expected))
		}
		fmt.Printf("         %-13s %d of %d, none twice\n", n, len(got), len(s.expected))
	}
	return nil
}

// publish sends orders and returns when all are committed.
func (s *shop) publish(n int, postcode string) error {
	errs := make(chan error, n)
	for range n {
		s.nextID++
		o := Order{ID: fmt.Sprintf("order-%06d", s.nextID), Customer: fmt.Sprintf("customer-%d", s.nextID%17), SKU: fmt.Sprintf("sku-%d", s.nextID%5), Quantity: 1 + s.nextID%3, Cents: 1999, Postcode: postcode}
		value, err := json.Marshal(o)
		if err != nil {
			return err
		}
		s.expected = append(s.expected, o.ID)
		// The customer is the key: one customer's orders stay in order.
		if err := s.orders.Send(topic, client.Record{Key: []byte(o.Customer), Value: value}, func(_ client.Placement, err error) { errs <- err }); err != nil {
			return err
		}
	}
	for range n {
		if err := <-errs; err != nil {
			return err
		}
	}
	return nil
}

func (s *shop) ledger(name string) string { return filepath.Join(s.dir, name+".ledger") }

func (s *shop) handled(name string) []string {
	b, _ := os.ReadFile(s.ledger(name))
	return strings.Fields(string(b))
}

func (s *shop) start(name string, env ...string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(self, "-service", name, "-ledger", s.ledger(name), "-brokers", s.brokers)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	s.procs[name] = cmd
	return nil
}

func (s *shop) signal(name string, sig os.Signal) {
	if cmd := s.procs[name]; cmd != nil {
		_ = cmd.Process.Signal(sig)
		_ = cmd.Wait()
		delete(s.procs, name)
	}
}

func (s *shop) kill(name string) { s.signal(name, syscall.SIGKILL) }
func (s *shop) stop(name string) { s.signal(name, syscall.SIGTERM) }

func (s *shop) stopAll() {
	for name := range s.procs {
		s.stop(name)
	}
}

// view is the part of the cluster state the demo looks at.
type view struct {
	At     int64 `json:"at"`
	Topics []struct {
		DLQ *struct {
			Group   string `json:"group"`
			Pending int    `json:"pending"`
		} `json:"dlq"`
	} `json:"topics"`
	Groups []struct {
		Name    string     `json:"name"`
		Lag     int64      `json:"lag"`
		Members []struct{} `json:"members"`
	} `json:"groups"`
}

// view returns a state that is not older than the call. Brokers cache the view
// for a fraction of a second.
func (s *shop) view() (*view, error) {
	now := time.Now().UnixMilli()
	for {
		var v view
		if err := s.c.Admin(s.ctx, "cluster", struct{}{}, &v); err != nil || v.At >= now {
			return &v, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (v *view) active() (names []string) {
	for _, g := range v.Groups {
		if len(g.Members) > 0 {
			names = append(names, g.Name)
		}
	}
	return names
}

func (v *view) lag(names ...string) (n int64) {
	for _, g := range v.Groups {
		if slices.Contains(names, g.Name) {
			n += g.Lag
		}
	}
	return n
}

func (v *view) dead(group string) (n int) {
	for _, t := range v.Topics {
		if t.DLQ != nil && t.DLQ.Group == group {
			n += t.DLQ.Pending
		}
	}
	return n
}

func (s *shop) wait(what string, ok func(*view) bool) error {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		v, err := s.view()
		if err != nil {
			return err
		}
		if ok(v) {
			return nil
		}
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out waiting for %s", what)
}

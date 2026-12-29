package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/client"
)

// Order is the event the order service publishes.
type Order struct {
	ID       string `json:"id"`
	Customer string `json:"customer"`
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
	Cents    int    `json:"cents"`
	Postcode string `json:"postcode"`
}

const topic = "orders"

// Each service is its own consumer group, so each one sees every order at its
// own pace.
var services = map[string]func(*Order) error{
	"payment": func(o *Order) error {
		if o.Cents <= 0 {
			return client.Permanent(errors.New("the amount must be positive")) // trying again cannot help
		}
		return nil
	},
	"inventory": func(o *Order) error {
		if o.Quantity <= 0 {
			return client.Permanent(errors.New("the quantity must be positive"))
		}
		return nil
	},
	"notification": func(*Order) error { return nil },
	"shipping": func(o *Order) error {
		// Version 1 cannot handle a missing postcode. Version 2 can.
		if o.Postcode == "" && os.Getenv("SHIPPING_VERSION") != "2" {
			return fmt.Errorf("order %s has no postcode", o.ID)
		}
		return nil
	},
}

// ledger is a service's own durable record of the orders it has handled. Delivery
// is at-least-once, so a service has to notice repeats; this is how.
type ledger struct {
	f    *os.File
	mu   sync.Mutex // orders of different partitions are handled concurrently
	seen map[string]bool
}

func openLedger(path string) (*ledger, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	l := &ledger{f: f, seen: map[string]bool{}}
	for s := bufio.NewScanner(f); s.Scan(); {
		id, _, _ := strings.Cut(s.Text(), " ")
		l.seen[id] = true
	}
	return l, nil
}

func (l *ledger) has(id string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seen[id]
}

func (l *ledger) add(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := fmt.Fprintln(l.f, id); err != nil {
		return err
	}
	l.seen[id] = true
	return nil
}

// serve runs one service until ctx ends.
func serve(ctx context.Context, name, ledgerPath string, cfg client.Config) error {
	work, ok := services[name]
	if !ok {
		return fmt.Errorf("there is no service %q", name)
	}
	done, err := openLedger(ledgerPath)
	if err != nil {
		return err
	}
	defer done.f.Close()
	c, err := client.New(cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	consumer, err := c.NewConsumer(ctx, client.ConsumerConfig{
		Group: name, Topics: []string{topic}, SessionTimeout: 3 * time.Second,
		MaxAttempts: 3, BackoffInitial: 200 * time.Millisecond, BackoffMax: 2 * time.Second,
	})
	if err != nil {
		return err
	}
	defer consumer.Close()
	return consumer.Run(ctx, func(_ context.Context, m *client.Message) error {
		var o Order
		if err := json.Unmarshal(m.Value, &o); err != nil {
			return client.Permanent(fmt.Errorf("not an order: %w", err))
		}
		if done.has(o.ID) {
			return nil // handled before a crash or a lost acknowledgement
		}
		time.Sleep(2 * time.Millisecond) // the work: a card charge, a stock update, an e-mail, a label
		if err := work(&o); err != nil {
			return err
		}
		return done.add(o.ID)
	})
}

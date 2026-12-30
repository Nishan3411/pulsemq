package broker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/delivery"
	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

func fixed(id int32) func() int32 { return func() int32 { return id } }

// adminCall runs an admin operation on the given broker, this one included.
func (b *Broker) adminCall(ctx context.Context, broker func() int32, op string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	raw, err := b.route(ctx, broker, false, wire.APIAdmin, (&proto.Admin{Op: op, Body: body}).Encode, func() ([]byte, error) {
		return b.admin(ctx, rolePeer, op, body, true)
	})
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

// ResetRequest moves a group's position.
type ResetRequest struct {
	Group     string `json:"group"`
	Topic     string `json:"topic"`
	Partition *int32 `json:"partition,omitempty"` // nil: all partitions
	To        string `json:"to"`                  // earliest, latest, offset or time
	Value     int64  `json:"value,omitempty"`     // the offset, or unix milliseconds
}

// ResetResult is the new position of one partition.
type ResetResult struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

// DLQRequest selects dead letters.
type DLQRequest struct {
	Topic   string  `json:"topic"`
	Offsets []int64 `json:"offsets,omitempty"`
	All     bool    `json:"all,omitempty"`
	From    int64   `json:"from,omitempty"`
	Limit   int     `json:"limit,omitempty"`
}

type DLQList struct {
	Pending int          `json:"pending"`
	Letters []DeadLetter `json:"letters"`
}

type offsetRequest struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	At        string `json:"at"`
	Value     int64  `json:"value"`
	TopicID   uint64 `json:"topicId,omitempty"` // which topic of that name is meant
}

func call[Q, R any](body []byte, fn func(*Q) (R, error)) ([]byte, error) {
	var q Q
	if len(body) > 0 {
		if err := json.Unmarshal(body, &q); err != nil {
			return nil, badRequest("malformed request: %v", err)
		}
	}
	res, err := fn(&q)
	if err != nil {
		return nil, err
	}
	return json.Marshal(res)
}

// admin executes a low-frequency operation. The TCP and HTTP interfaces share it.
func (b *Broker) admin(ctx context.Context, who role, op string, body []byte, fwd bool) ([]byte, error) {
	reroute := func() []byte { return (&proto.Admin{Op: op, Body: body}).Encode() }
	onGroup := func(group string, fn func(c *coordinator) ([]byte, error)) ([]byte, error) {
		return b.onCoordinator(ctx, group, fwd, wire.APIAdmin, reroute, fn)
	}
	required := roleAdmin
	switch op {
	case "cluster", "dlq.list", "group.window":
		required = roleClient
	case "offset", "leader", "topic.exists", "topic.known", "dlq.ensure", "leaders.balance.local", "broker.detail", "partition.replica":
		required = rolePeer
	}
	if err := need(who, required); err != nil {
		return nil, err
	}
	switch op {
	case "cluster":
		v, err := b.view(ctx)
		if err != nil {
			return nil, err
		}
		return json.Marshal(v)

	case "broker.detail":
		return json.Marshal(b.detail())

	case "partition.replica":
		return call(body, func(q *offsetRequest) (*ReplicaDetail, error) { return b.replicaDetail(q) })

	case "group.window":
		return call(body, func(q *windowRequest) (json.RawMessage, error) {
			if err := checkName("group", q.Group); err != nil {
				return nil, err
			}
			return onGroup(q.Group, func(c *coordinator) ([]byte, error) {
				v, err := c.window(ctx, q)
				return rawJSON(v, err)
			})
		})

	case "group.reset":
		return call(body, func(q *ResetRequest) (json.RawMessage, error) {
			if err := checkName("group", q.Group); err != nil {
				return nil, err
			}
			return onGroup(q.Group, func(c *coordinator) ([]byte, error) {
				res, err := c.reset(ctx, q)
				if err != nil {
					return nil, err
				}
				return json.Marshal(res)
			})
		})

	case "group.delete":
		return call(body, func(q *struct {
			Group string `json:"group"`
		}) (json.RawMessage, error) {
			if err := checkName("group", q.Group); err != nil {
				return nil, err
			}
			return onGroup(q.Group, func(c *coordinator) ([]byte, error) { return []byte("{}"), c.deleteGroup(ctx, q.Group) })
		})

	case "dlq.list", "dlq.redrive", "dlq.discard":
		return call(body, func(q *DLQRequest) (json.RawMessage, error) {
			return onGroup(dlqGroupPrefix+q.Topic, func(c *coordinator) ([]byte, error) {
				d, err := c.dlq(q.Topic)
				if err != nil {
					return nil, err
				}
				if op == "dlq.list" {
					if q.Limit <= 0 || q.Limit > 500 {
						q.Limit = 100
					}
					letters, pending, err := d.list(ctx, q.From, q.Limit)
					if err != nil {
						return nil, err
					}
					return json.Marshal(DLQList{pending, letters})
				}
				if q.All == (len(q.Offsets) > 0) {
					return nil, badRequest("give either offsets or all")
				}
				n, err := d.resolve(ctx, q.Offsets, q.All, op == "dlq.redrive")
				if err != nil {
					return nil, err
				}
				b.log.Info("dead letters resolved", "op", op, "topic", q.Topic, "count", n)
				return json.Marshal(map[string]int{"resolved": n})
			})
		})

	case "leaders.balance":
		moved := 0
		var errs []error
		for _, id := range b.brokerIDs {
			var res map[string]int
			if err := b.adminCall(ctx, fixed(id), "leaders.balance.local", struct{}{}, &res); err != nil {
				errs = append(errs, err)
			}
			moved += res["moved"]
		}
		if moved == 0 && len(errs) > 0 {
			return nil, errors.Join(errs...)
		}
		return json.Marshal(map[string]int{"moved": moved})

	case "leaders.balance.local":
		return json.Marshal(map[string]int{"moved": b.balanceLocal(ctx)})

	case "dlq.ensure":
		return call(body, func(q *DLQInfo) (string, error) { return b.ensureDLQ(ctx, q.Topic, q.Group) })

	case "topic.exists":
		return call(body, func(name *string) (bool, error) {
			if _, err := b.metaFSM.waitLeading(ctx); err != nil {
				return false, err
			}
			return b.meta.topic(*name) != nil, nil
		})

	case "topic.known":
		return call(body, func(q *offsetRequest) (bool, error) {
			// A newer topic of that name will do as well: it was deleted meanwhile.
			t := b.meta.topic(q.Topic)
			return t != nil && t.ID >= q.TopicID, nil
		})

	case "leader":
		return call(body, func(q *offsetRequest) (int32, error) {
			t, err := b.topicByID(q.Topic, q.TopicID)
			if err != nil {
				return 0, err
			}
			if r := b.replica(t, q.Partition); r != nil {
				return r.LeaderID(), nil
			}
			return 0, nil
		})

	case "offset":
		return call(body, func(q *offsetRequest) (int64, error) {
			t, err := b.topicByID(q.Topic, q.TopicID)
			if err != nil {
				return 0, err
			}
			if err := t.check(q.Partition); err != nil {
				return 0, err
			}
			r := b.replica(t, q.Partition)
			if r == nil {
				return 0, errNotLeader()
			}
			lead, _, start := r.LeaderTerm()
			hw := r.HW()
			if !lead {
				return 0, errNotLeader()
			}
			if hw <= start { // a new leader does not know yet what is committed
				return 0, errNotReady("the partition leader is still starting")
			}
			lo := r.Log().Start()
			switch q.At {
			case "earliest":
				return lo, nil
			case "latest":
				return hw, nil
			case "offset":
				return min(max(q.Value, lo), hw), nil
			case "time":
				off, err := r.Log().OffsetForTime(q.Value)
				return min(off, hw), wireErr(err)
			}
			return 0, badRequest("position must be earliest, latest, offset or time")
		})
	}
	return nil, badRequest("unknown admin operation %q", op)
}

// resolveOffset turns a symbolic position into an offset on the partition leader.
func (b *Broker) resolveOffset(ctx context.Context, t *Topic, p int32, at string, value int64) (int64, error) {
	if err := t.check(p); err != nil {
		return 0, err
	}
	var off int64
	err := b.adminCall(ctx, b.leaderOf(ctx, t, p), "offset", offsetRequest{Topic: t.Name, Partition: p, At: at, Value: value, TopicID: t.ID}, &off)
	return off, err
}

// idle checks that a group has durable state and no members.
func (c *coordinator) idle(ctx context.Context, name string) error {
	if c.lookup(name) != nil {
		return wire.Errf(wire.CodeConflict, "group %q has active members; stop its consumers first", name)
	}
	if err := c.s.f.barrier(ctx); err != nil {
		return err
	}
	if _, ok := c.s.sm.get(name); !ok {
		return badRequest("group %q does not exist", name)
	}
	return nil
}

func (c *coordinator) reset(ctx context.Context, q *ResetRequest) ([]ResetResult, error) {
	if err := c.idle(ctx, q.Group); err != nil {
		return nil, err
	}
	t, err := c.b.topicOrErr(q.Topic)
	if err != nil {
		return nil, err
	}
	var parts []int32
	if q.Partition != nil {
		if err := t.check(*q.Partition); err != nil {
			return nil, err
		}
		parts = []int32{*q.Partition}
	} else {
		for p := int32(0); p < t.partitions(); p++ {
			parts = append(parts, p)
		}
	}
	res := []ResetResult{}
	var cmds []any
	for _, p := range parts {
		off, err := c.b.resolveOffset(ctx, t, p, q.To, q.Value)
		if err != nil {
			return nil, err
		}
		res = append(res, ResetResult{p, off})
		cmds = append(cmds, groupCmd{Op: "position", Group: q.Group, Pos: &savedPosition{t.Name, t.ID, p, delivery.Position{Committed: off}}})
	}
	if err := c.commitIdle(ctx, q.Group, cmds...); err != nil {
		return nil, err
	}
	c.b.log.Info("group position reset", "group", q.Group, "topic", q.Topic, "to", q.To)
	return res, nil
}

func (c *coordinator) deleteGroup(ctx context.Context, name string) error {
	if err := c.idle(ctx, name); err != nil {
		return err
	}
	return c.commitIdle(ctx, name, groupCmd{Op: "delete", Group: name})
}

// commitIdle writes commands for a group while making sure nobody joins it.
func (c *coordinator) commitIdle(ctx context.Context, name string, cmds ...any) error {
	c.mu.Lock()
	if c.groups[name] != nil {
		c.mu.Unlock()
		return wire.Errf(wire.CodeConflict, "group %q has active members; stop its consumers first", name)
	}
	wait, err := c.s.f.append(c.term, cmds...)
	c.closes++ // a join that already read the old state must read it again
	c.mu.Unlock()
	if err != nil {
		return err
	}
	return wait(ctx)
}

// balanceLocal hands every partition led here to its preferred replica, the
// first in its assignment, if that replica is in sync.
func (b *Broker) balanceLocal(ctx context.Context) int {
	topics, _ := b.meta.all()
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	moved := 0
	for _, t := range topics {
		for p, voters := range t.Assignments {
			r := b.replica(t, int32(p))
			if r == nil || voters[0] == b.cfg.ID {
				continue
			}
			st := r.Status()
			i := slices.IndexFunc(st.Peers, func(s replicaPeer) bool { return s.ID == voters[0] && s.InSync })
			if st.Role != "leader" || i < 0 {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := r.Transfer(ctx, voters[0]); err != nil {
					b.log.Warn("leadership transfer failed", "topic", t.Name, "partition", p, "err", err)
					return
				}
				mu.Lock()
				moved++
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
	return moved
}

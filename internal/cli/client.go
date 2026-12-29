package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/Nishan3411/pulsemq/client"
	"github.com/Nishan3411/pulsemq/internal/bench"
	"github.com/Nishan3411/pulsemq/internal/broker"
)

func (a *app) table(header string) *tabwriter.Writer {
	w := tabwriter.NewWriter(a.out, 2, 4, 2, ' ', 0)
	fmt.Fprintln(w, header)
	return w
}

func (a *app) view(c *client.Client) (*broker.ClusterView, error) {
	var v broker.ClusterView
	return &v, c.Admin(a.ctx, "cluster", struct{}{}, &v)
}

func (a *app) topicCreate(args []string) error {
	fs := a.flags("topic create", "NAME")
	parts := fs.Int("partitions", 0, "number of partitions (0: broker default)")
	rf := fs.Int("replication-factor", 0, "number of replicas (0: broker default)")
	ret := fs.Duration("retention", 0, "delete records older than this (0: broker default, negative: never)")
	retBytes := fs.String("retention-bytes", "0", "size limit per partition, e.g. 1GB (0: broker default, -1: unlimited)")
	seg := fs.String("segment-bytes", "0", "segment size (0: broker default)")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	cfg := client.TopicConfig{Name: pos[0], Partitions: int32(*parts), ReplicationFactor: int32(*rf), RetentionMs: ret.Milliseconds()}
	if *ret < 0 {
		cfg.RetentionMs = -1
	}
	if cfg.RetentionBytes, err = size(*retBytes); err != nil {
		return err
	}
	if cfg.SegmentBytes, err = size(*seg); err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		if err := c.CreateTopic(a.ctx, cfg); err != nil {
			return err
		}
		fmt.Fprintf(a.out, "created topic %s\n", pos[0])
		return nil
	})
}

func (a *app) topicList(args []string) error {
	if _, err := parse(a.flags("topic list", ""), args, 0); err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		v, err := a.view(c)
		if err != nil {
			return err
		}
		w := a.table("TOPIC\tPARTITIONS\tREPLICAS\tSIZE\tIN/s\tHEALTH")
		for _, t := range v.Topics {
			health := "ok"
			if t.Offline > 0 {
				health = fmt.Sprintf("%d offline", t.Offline)
			} else if t.UnderReplicated > 0 {
				health = fmt.Sprintf("%d under-replicated", t.UnderReplicated)
			}
			fmt.Fprintf(w, "%s\t%d\t%d\t%s\t%.0f\t%s\n", t.Name, len(t.Partitions), len(t.Partitions[0].Replicas), bytesText(t.Bytes), t.InRate.Messages, health)
		}
		return w.Flush()
	})
}

func (a *app) topicDescribe(args []string) error {
	pos, err := parse(a.flags("topic describe", "NAME"), args, 1)
	if err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		v, err := a.view(c)
		if err != nil {
			return err
		}
		for _, t := range v.Topics {
			if t.Name != pos[0] {
				continue
			}
			w := a.table("PARTITION\tLEADER\tEPOCH\tSTART\tCOMMITTED\tEND\tSEGMENTS\tREPLICAS (broker:lag)")
			for _, p := range t.Partitions {
				var rs []string
				for _, r := range p.Replicas {
					s := fmt.Sprintf("%d:%d", r.Broker, r.Lag)
					if !r.InSync {
						s += "(" + map[bool]string{true: "offline", false: "behind"}[r.Role == "offline"] + ")"
					}
					rs = append(rs, s)
				}
				fmt.Fprintf(w, "%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", p.Partition, p.Leader, p.Epoch, p.Start, p.HW, p.End, p.Segments, strings.Join(rs, " "))
			}
			return w.Flush()
		}
		return fmt.Errorf("topic %q does not exist", pos[0])
	})
}

func (a *app) topicDelete(args []string) error {
	fs := a.flags("topic delete", "NAME")
	yes := fs.Bool("yes", false, "confirm that the data may be deleted")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	if !*yes {
		return usagef("this deletes all messages of %q; repeat the command with -yes", pos[0])
	}
	return a.with(func(c *client.Client) error {
		if err := c.DeleteTopic(a.ctx, pos[0]); err != nil {
			return err
		}
		fmt.Fprintf(a.out, "deleted topic %s\n", pos[0])
		return nil
	})
}

func acksFlag(s string) (uint8, error) {
	switch s {
	case "quorum":
		return client.AcksQuorum, nil
	case "leader":
		return client.AcksLeader, nil
	}
	return 0, usagef("-acks must be quorum or leader")
}

func (a *app) produce(args []string) error {
	fs := a.flags("produce", "TOPIC")
	msg := fs.String("m", "", "send this message instead of reading standard input")
	key := fs.String("key", "", "key for every message")
	sep := fs.String("key-separator", "", "split each line into key and value at this string")
	acks := fs.String("acks", "quorum", "quorum or leader")
	var headers listFlag
	fs.Var(&headers, "H", "header as name=value (repeatable)")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	level, err := acksFlag(*acks)
	if err != nil {
		return err
	}
	var hs []client.Header
	for _, h := range headers {
		k, v, ok := strings.Cut(h, "=")
		if !ok {
			return usagef("header %q is not of the form name=value", h)
		}
		hs = append(hs, client.Header{Key: k, Value: []byte(v)})
	}
	return a.with(func(c *client.Client) error {
		if err := c.Ping(a.ctx); err != nil {
			return err
		}
		p := c.NewProducer(client.ProducerConfig{Acks: level, Linger: 5 * time.Millisecond})
		var mu sync.Mutex
		var firstErr error
		sent := 0
		send := func(line string) error {
			r := client.Record{Value: []byte(line), Headers: hs}
			if *key != "" {
				r.Key = []byte(*key)
			}
			if *sep != "" {
				if k, v, ok := strings.Cut(line, *sep); ok {
					r.Key, r.Value = []byte(k), []byte(v)
				}
			}
			return p.Send(pos[0], r, func(at client.Placement, err error) {
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					if firstErr == nil {
						firstErr = err
					}
					return
				}
				sent++
				if *msg != "" {
					fmt.Fprintf(a.out, "stored in partition %d at offset %d\n", at.Partition, at.Offset)
				}
			})
		}
		if *msg != "" {
			err = send(*msg)
		} else {
			sc := bufio.NewScanner(a.in)
			sc.Buffer(nil, 16<<20)
			for sc.Scan() && err == nil && a.ctx.Err() == nil {
				err = send(sc.Text())
			}
			err = errors.Join(err, sc.Err())
		}
		p.Close()
		mu.Lock()
		defer mu.Unlock()
		if *msg == "" {
			fmt.Fprintf(a.err, "%d messages acknowledged\n", sent)
		}
		return errors.Join(err, firstErr)
	})
}

func (a *app) printMessage(asJSON bool, topic string, partition int32, attempt int, r *client.Record) {
	if asJSON {
		m := map[string]any{"topic": topic, "partition": partition, "offset": r.Offset, "timestamp": r.Timestamp, "value": string(r.Value)}
		if r.Key != nil {
			m["key"] = string(r.Key)
		}
		if attempt > 0 {
			m["attempt"] = attempt
		}
		if len(r.Headers) > 0 {
			hs := map[string]string{}
			for _, h := range r.Headers {
				hs[h.Key] = string(h.Value)
			}
			m["headers"] = hs
		}
		b, _ := json.Marshal(m)
		fmt.Fprintln(a.out, string(b))
		return
	}
	key := "-"
	if r.Key != nil {
		key = string(r.Key)
	}
	fmt.Fprintf(a.out, "%s/%d@%d\t%s\t%s\n", topic, partition, r.Offset, key, r.Value)
}

func (a *app) consume(args []string) error {
	fs := a.flags("consume", "TOPIC")
	group := fs.String("group", "", "consumer group (required)")
	mode := fs.String("mode", "", "ordered or shared (default: the group's mode, or ordered)")
	from := fs.String("start", "", "earliest or latest, for a new group")
	limit := fs.Int("n", 0, "stop after this many messages")
	idle := fs.Duration("idle", 0, "stop after this long without a message")
	asJSON := fs.Bool("json", false, "print JSON lines")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	if *group == "" {
		return usagef("-group is required; use \"pulsemq tail\" to read without one")
	}
	return a.with(func(c *client.Client) error {
		s, err := c.NewConsumer(a.ctx, client.ConsumerConfig{Group: *group, Topics: []string{pos[0]}, Mode: *mode, Start: *from})
		if err != nil {
			return err
		}
		defer s.Close()
		n, last := 0, time.Now()
		for a.ctx.Err() == nil && (*limit == 0 || n < *limit) {
			max, wait := 500, 2*time.Second
			if *limit > 0 {
				max = min(max, *limit-n)
			}
			if *idle > 0 {
				wait = min(wait, *idle)
			}
			msgs, err := s.Poll(a.ctx, max, wait)
			if a.ctx.Err() != nil {
				break
			}
			if err != nil {
				return err
			}
			for _, m := range msgs {
				a.printMessage(*asJSON, m.Topic, m.Partition, m.Attempt, &m.Record)
			}
			if len(msgs) > 0 {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(a.ctx), 10*time.Second)
				err := s.Ack(ctx, msgs...)
				cancel()
				if err != nil && !errors.Is(err, client.ErrStale) {
					return err
				}
				n, last = n+len(msgs), time.Now()
			} else if *idle > 0 && time.Since(last) >= *idle {
				break
			}
		}
		fmt.Fprintf(a.err, "%d messages consumed\n", n)
		return nil
	})
}

func (a *app) tail(args []string) error {
	fs := a.flags("tail", "TOPIC")
	from := fs.String("from", "latest", "earliest or latest")
	follow := fs.Bool("f", true, "wait for new messages")
	asJSON := fs.Bool("json", false, "print JSON lines")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	if *from != "earliest" && *from != "latest" {
		return usagef("-from must be earliest or latest")
	}
	return a.with(func(c *client.Client) error {
		md, err := c.Metadata(a.ctx, pos[0])
		if err != nil {
			return err
		}
		var mu sync.Mutex
		var wg sync.WaitGroup
		errs := make([]error, len(md.Topics[0].Partitions))
		for p := range md.Topics[0].Partitions {
			wg.Add(1)
			go func() {
				defer wg.Done()
				off := int64(0)
				if *from == "latest" {
					f, err := c.Fetch(a.ctx, pos[0], int32(p), 0, 1, 0)
					if err != nil {
						errs[p] = err
						return
					}
					off = f.HW
				}
				for a.ctx.Err() == nil {
					wait := time.Duration(0)
					if *follow {
						wait = 5 * time.Second
					}
					f, err := c.Fetch(a.ctx, pos[0], int32(p), off, 1<<20, wait)
					if err != nil {
						if a.ctx.Err() == nil {
							errs[p] = err
						}
						return
					}
					mu.Lock()
					for i := range f.Records {
						a.printMessage(*asJSON, pos[0], int32(p), 0, &f.Records[i])
					}
					mu.Unlock()
					if f.Next == off && !*follow {
						return
					}
					off = f.Next
				}
			}()
		}
		wg.Wait()
		return errors.Join(errs...)
	})
}

func (a *app) groupList(args []string) error {
	if _, err := parse(a.flags("group list", ""), args, 0); err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		v, err := a.view(c)
		if err != nil {
			return err
		}
		w := a.table("GROUP\tSTATE\tMODE\tMEMBERS\tLAG\tIN FLIGHT\tRETRYING")
		for _, g := range v.Groups {
			fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%d\t%d\n", g.Name, g.State, g.Config.Mode, len(g.Members), g.Lag, g.InFlight, g.Retrying)
		}
		return w.Flush()
	})
}

func (a *app) groupDescribe(args []string) error {
	pos, err := parse(a.flags("group describe", "NAME"), args, 1)
	if err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		v, err := a.view(c)
		if err != nil {
			return err
		}
		for _, g := range v.Groups {
			if g.Name != pos[0] {
				continue
			}
			attempts := strconv.Itoa(g.Config.MaxAttempts)
			if g.Config.MaxAttempts == 0 {
				attempts = "unlimited"
			}
			fmt.Fprintf(a.out, "%s: %s, %s mode, generation %d\npolicy: %s attempts, ack timeout %v, backoff %v x%g up to %v\n\n", g.Name, g.State, g.Config.Mode, g.Generation, attempts,
				time.Duration(g.Config.AckTimeoutMs)*time.Millisecond, time.Duration(g.Config.BackoffInitialMs)*time.Millisecond, g.Config.BackoffFactor, time.Duration(g.Config.BackoffMaxMs)*time.Millisecond)
			w := a.table("TOPIC\tPARTITION\tCOMMITTED\tEND\tLAG\tIN FLIGHT\tRETRYING\tOWNER")
			for _, p := range g.Partitions {
				owner := p.Owner
				if owner == "" {
					owner = "-"
				}
				fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n", p.Topic, p.Partition, p.Committed, p.HW, p.Lag, p.InFlight, p.Retrying, owner)
			}
			return w.Flush()
		}
		return fmt.Errorf("group %q does not exist", pos[0])
	})
}

func (a *app) groupReset(args []string) error {
	fs := a.flags("group reset", "NAME")
	topic := fs.String("topic", "", "topic (required)")
	part := fs.Int("partition", -1, "only this partition")
	to := fs.String("to", "", "earliest, latest, an offset, or an RFC 3339 time (required)")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	q := broker.ResetRequest{Group: pos[0], Topic: *topic, To: *to}
	if *topic == "" || *to == "" {
		return usagef("-topic and -to are required")
	}
	if *part >= 0 && *part <= math.MaxInt32 {
		p := int32(*part)
		q.Partition = &p
	}
	if n, err := strconv.ParseInt(*to, 10, 64); err == nil {
		q.To, q.Value = "offset", n
	} else if t, err := time.Parse(time.RFC3339, *to); err == nil {
		q.To, q.Value = "time", t.UnixMilli()
	}
	return a.with(func(c *client.Client) error {
		var res []broker.ResetResult
		if err := c.Admin(a.ctx, "group.reset", q, &res); err != nil {
			return err
		}
		w := a.table("PARTITION\tNEW POSITION")
		for _, r := range res {
			fmt.Fprintf(w, "%d\t%d\n", r.Partition, r.Offset)
		}
		return w.Flush()
	})
}

func (a *app) groupDelete(args []string) error {
	pos, err := parse(a.flags("group delete", "NAME"), args, 1)
	if err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		if err := c.Admin(a.ctx, "group.delete", map[string]string{"group": pos[0]}, nil); err != nil {
			return err
		}
		fmt.Fprintf(a.out, "deleted group %s\n", pos[0])
		return nil
	})
}

func (a *app) dlqList(args []string) error {
	if _, err := parse(a.flags("dlq list", ""), args, 0); err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		v, err := a.view(c)
		if err != nil {
			return err
		}
		w := a.table("QUEUE\tSOURCE TOPIC\tGROUP\tUNRESOLVED")
		for _, t := range v.Topics {
			if t.DLQ != nil {
				fmt.Fprintf(w, "%s\t%s\t%s\t%d\n", t.Name, t.DLQ.Topic, t.DLQ.Group, t.DLQ.Pending)
			}
		}
		return w.Flush()
	})
}

func (a *app) dlqShow(args []string) error {
	fs := a.flags("dlq show", "QUEUE")
	limit := fs.Int("n", 20, "messages to show")
	asJSON := fs.Bool("json", false, "print JSON")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		var res broker.DLQList
		if err := c.Admin(a.ctx, "dlq.list", broker.DLQRequest{Topic: pos[0], Limit: *limit}, &res); err != nil {
			return err
		}
		if *asJSON {
			b, err := json.MarshalIndent(res, "", "  ")
			fmt.Fprintln(a.out, string(b))
			return err
		}
		w := a.table("OFFSET\tSOURCE\tATTEMPTS\tREDRIVEN\tFAILED AT\tREASON\tKEY\tVALUE")
		for _, d := range res.Letters {
			key := "-"
			if d.Message.Key != nil {
				key = *d.Message.Key
			}
			fmt.Fprintf(w, "%d\t%d@%d\t%d\t%d\t%s\t%s\t%s\t%.80s\n", d.Offset, d.SourcePartition, d.SourceOffset, d.Attempts, d.Redriven,
				time.UnixMilli(d.FailedAt).Format(time.DateTime), d.Reason, key, d.Message.Value)
		}
		_ = w.Flush()
		fmt.Fprintf(a.out, "%d unresolved\n", res.Pending)
		return nil
	})
}

func (a *app) dlqResolve(op string, args []string) error {
	fs := a.flags("dlq "+op, "QUEUE")
	all := fs.Bool("all", false, "every unresolved message")
	offs := fs.String("offsets", "", "comma-separated offsets as shown by \"dlq show\"")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	q := broker.DLQRequest{Topic: pos[0], All: *all}
	for _, s := range strings.FieldsFunc(*offs, func(r rune) bool { return r == ',' }) {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return usagef("%q is not an offset", s)
		}
		q.Offsets = append(q.Offsets, n)
	}
	if q.All == (len(q.Offsets) > 0) {
		return usagef("give either -all or -offsets")
	}
	return a.with(func(c *client.Client) error {
		var res map[string]int
		if err := c.Admin(a.ctx, "dlq."+op, q, &res); err != nil {
			return err
		}
		fmt.Fprintf(a.out, "%d messages %s\n", res["resolved"], map[string]string{"redrive": "redriven", "discard": "discarded"}[op])
		return nil
	})
}

func (a *app) dlqRedrive(args []string) error { return a.dlqResolve("redrive", args) }
func (a *app) dlqDiscard(args []string) error { return a.dlqResolve("discard", args) }

func (a *app) leadersBalance(args []string) error {
	if _, err := parse(a.flags("leaders balance", ""), args, 0); err != nil {
		return err
	}
	return a.with(func(c *client.Client) error {
		var res map[string]int
		if err := c.Admin(a.ctx, "leaders.balance", struct{}{}, &res); err != nil {
			return err
		}
		fmt.Fprintf(a.out, "%d partitions moved to their preferred leader\n", res["moved"])
		return nil
	})
}

func (a *app) bench(args []string) error {
	fs := a.flags("bench", "")
	o := bench.Options{}
	fs.IntVar(&o.Records, "records", 500000, "records to produce")
	fs.IntVar(&o.Size, "size", 100, "value size in bytes")
	fs.IntVar(&o.Producers, "producers", 4, "concurrent producers")
	fs.IntVar(&o.Consumers, "consumers", 3, "consumers in the group")
	fs.IntVar(&o.Partitions, "partitions", 6, "partitions of the benchmark topic")
	fs.IntVar(&o.ReplicationFactor, "replication-factor", 0, "replicas (0: broker default)")
	fs.IntVar(&o.BatchRecords, "batch", 1000, "records per producer batch")
	fs.IntVar(&o.Rate, "rate", 2000, "records per second in the latency phase")
	fs.DurationVar(&o.LatencyFor, "latency-for", 10*time.Second, "length of the latency phase")
	acks := fs.String("acks", "quorum", "quorum or leader")
	keep := fs.Bool("keep", false, "keep the benchmark topic")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	level, err := acksFlag(*acks)
	if err != nil {
		return err
	}
	o.Acks, o.Keep = level, *keep
	return bench.Run(a.ctx, a.connect, o, a.out)
}

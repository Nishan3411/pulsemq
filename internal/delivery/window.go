// Package delivery tracks the state of messages handed to a consumer group: a
// sliding window over one partition that knows which records are in flight,
// waiting to be retried, acknowledged or ready for the dead-letter queue.
//
// The window is pure bookkeeping. It performs no I/O and takes the current time
// as an argument, so its rules can be tested exhaustively.
package delivery

import (
	"math"
	"sort"
	"time"

	"github.com/Nishan3411/pulsemq/internal/record"
)

// Mode selects the delivery guarantee of a group.
type Mode string

const (
	// Ordered gives each partition to one member and preserves order: when a
	// record fails, later records of the partition wait until it is acknowledged
	// or dead-lettered.
	Ordered Mode = "ordered"
	// Shared is a work queue: any number of members take records from every
	// partition, and a failing record does not hold up the others.
	Shared Mode = "shared"
)

// Config is a group's delivery policy.
type Config struct {
	Mode             Mode    `json:"mode"`
	Start            string  `json:"start"`       // "earliest" or "latest", for a group without a position
	MaxAttempts      int     `json:"maxAttempts"` // deliveries before dead-lettering; 0 retries forever
	AckTimeoutMs     int64   `json:"ackTimeoutMs"`
	BackoffInitialMs int64   `json:"backoffInitialMs"`
	BackoffMaxMs     int64   `json:"backoffMaxMs"`
	BackoffFactor    float64 `json:"backoffFactor"`
}

// DefaultConfig is used for fields the client leaves at zero.
func DefaultConfig() Config {
	return Config{Mode: Ordered, Start: "earliest", MaxAttempts: 5, AckTimeoutMs: 30000, BackoffInitialMs: 500, BackoffMaxMs: 60000, BackoffFactor: 2}
}

func (c Config) ackTimeout() time.Duration { return time.Duration(c.AckTimeoutMs) * time.Millisecond }

// Backoff is the wait after the given number of failures (1 or more).
func (c Config) Backoff(failures int) time.Duration {
	ms := float64(c.BackoffInitialMs) * math.Pow(c.BackoffFactor, float64(failures-1))
	return time.Duration(math.Min(ms, float64(c.BackoffMaxMs))) * time.Millisecond
}

type state uint8

const (
	ready state = iota
	inFlight
	delayed // failed, waiting for its backoff
	dead    // out of attempts, waiting to be written to the dead-letter queue
	done
)

type entry struct {
	rec       record.Record
	state     state
	handing   bool // a dead-letter write is in progress
	failures  int
	tag       uint64
	member    string
	deadline  time.Time
	notBefore time.Time
	reason    string
}

// Failure is the persisted history of a record that failed at least once.
type Failure struct {
	Count     int    `json:"n"`
	NotBefore int64  `json:"at,omitempty"` // unix ms
	Reason    string `json:"why,omitempty"`
}

// Position is the durable part of a window.
type Position struct {
	Committed int64             `json:"committed"`
	Done      [][2]int64        `json:"done,omitempty"` // [from, to) ranges above Committed
	Failures  map[int64]Failure `json:"failures,omitempty"`
}

// Delivery is a record handed to a member. Tag identifies this handover: once
// the record is taken back, the tag is worthless.
type Delivery struct {
	Record  record.Record
	Tag     uint64
	Attempt int
}

// Dead is a record that must be moved to the dead-letter queue.
type Dead struct {
	Record   record.Record
	Attempts int
	Reason   string
}

// Window tracks the records from the committed offset to the furthest fetched
// offset. entries[i] holds offset base+i.
type Window struct {
	cfg     Config
	base    int64 // committed: every record below it is finished
	entries []entry
	bytes   int
	restore Position
	nextTag func() uint64
}

// NewWindow resumes from a persisted position. nextTag must never repeat.
func NewWindow(cfg Config, pos Position, nextTag func() uint64) *Window {
	return &Window{cfg: cfg, base: pos.Committed, restore: pos, nextTag: nextTag}
}

func (w *Window) SetConfig(c Config) { w.cfg = c }

// Committed is the group's committed offset.
func (w *Window) Committed() int64 { return w.base }

// Next is the offset to fetch next.
func (w *Window) Next() int64 { return w.base + int64(len(w.entries)) }

// Len and Bytes measure the window for flow control.
func (w *Window) Len() int   { return len(w.entries) }
func (w *Window) Bytes() int { return w.bytes }

// Add appends the record at offset Next(). skip marks records the group must
// not see, such as control records.
func (w *Window) Add(r record.Record, skip bool) {
	e := entry{rec: r}
	if f, ok := w.restore.Failures[r.Offset]; ok {
		e.failures, e.reason = f.Count, f.Reason
		e.state, e.notBefore = delayed, time.UnixMilli(f.NotBefore)
		if w.exhausted(e.failures) {
			e.state = dead
		}
	}
	if skip || w.wasDone(r.Offset) {
		e.state = done
		e.rec = record.Record{}
	} else {
		w.bytes += r.Size()
	}
	w.entries = append(w.entries, e)
	w.pop(time.Time{})
}

func (w *Window) wasDone(off int64) bool {
	d := w.restore.Done
	i := sort.Search(len(d), func(i int) bool { return d[i][1] > off })
	return i < len(d) && d[i][0] <= off
}

// Jump moves an empty window forward, when retention deleted unread records.
func (w *Window) Jump(to int64) (skipped int64, ok bool) {
	if len(w.entries) > 0 || to < w.base {
		return 0, false
	}
	skipped = to - w.base
	w.base = to
	return skipped, true
}

func (w *Window) exhausted(failures int) bool {
	return w.cfg.MaxAttempts > 0 && failures >= w.cfg.MaxAttempts
}

func (w *Window) at(off int64, tag uint64) *entry {
	i := off - w.base
	if i < 0 || i >= int64(len(w.entries)) || w.entries[i].state != inFlight || w.entries[i].tag != tag {
		return nil
	}
	return &w.entries[i]
}

// pop advances the committed offset over finished records.
func (w *Window) pop(now time.Time) {
	i := 0
	for i < len(w.entries) && w.entries[i].state == done {
		i++
	}
	if i == 0 {
		return
	}
	w.base += int64(i)
	w.entries = w.entries[i:]
	if len(w.entries) == 0 {
		w.entries = nil // release the backing array
	}
	if w.cfg.Mode == Ordered && !now.IsZero() {
		// In ordered mode a consumer works through its batch one by one, so a
		// record's clock starts when it becomes the oldest unfinished one.
		if len(w.entries) > 0 && w.entries[0].state == inFlight {
			w.entries[0].deadline = maxTime(w.entries[0].deadline, now.Add(w.cfg.ackTimeout()))
		}
	}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (w *Window) finish(e *entry, now time.Time) {
	w.bytes -= e.rec.Size()
	*e = entry{state: done}
	w.pop(now)
}

// Promote makes records whose backoff has elapsed deliverable again and reports
// whether there were any.
func (w *Window) Promote(now time.Time) bool {
	any := false
	for i := range w.entries {
		if e := &w.entries[i]; e.state == delayed && !now.Before(e.notBefore) {
			e.state = ready
			any = true
		}
	}
	return any
}

// Take hands up to max records to member. It returns at least one record if any
// is deliverable, then stops at maxBytes.
func (w *Window) Take(member string, max, maxBytes int, now time.Time) []Delivery {
	w.Promote(now)
	var out []Delivery
	size := 0
	for i := range w.entries {
		e := &w.entries[i]
		if len(out) >= max {
			break
		}
		if e.state != ready {
			if w.cfg.Mode == Ordered && (e.state == delayed || e.state == dead) {
				break // nothing may overtake it
			}
			continue
		}
		if size += e.rec.Size(); size > maxBytes && len(out) > 0 {
			break
		}
		e.state, e.member, e.tag = inFlight, member, w.nextTag()
		e.deadline = now.Add(w.cfg.ackTimeout())
		out = append(out, Delivery{e.rec, e.tag, e.failures + 1})
	}
	return out
}

// Ack finishes a delivery. It returns false if the delivery is no longer valid:
// it timed out, was revoked, or was already settled.
func (w *Window) Ack(off int64, tag uint64, now time.Time) bool {
	e := w.at(off, tag)
	if e == nil {
		return false
	}
	w.finish(e, now)
	return true
}

// Nack reports a failed delivery. The record is retried after its backoff (or
// after delay, if that is not negative) or dead-lettered.
func (w *Window) Nack(off int64, tag uint64, delay time.Duration, reason string, now time.Time) bool {
	e := w.at(off, tag)
	if e == nil {
		return false
	}
	w.failAt(int(off-w.base), delay, reason, now)
	return true
}

// Reject sends a record to the dead-letter queue without further attempts.
func (w *Window) Reject(off int64, tag uint64, reason string) bool {
	e := w.at(off, tag)
	if e == nil {
		return false
	}
	e.failures++
	e.state, e.reason, e.tag, e.member = dead, reason, 0, ""
	w.revokeAfter(int(off - w.base))
	return true
}

// Extend restarts the acknowledgement timeout of a delivery.
func (w *Window) Extend(off int64, tag uint64, by time.Duration, now time.Time) bool {
	e := w.at(off, tag)
	if e == nil {
		return false
	}
	e.deadline = maxTime(e.deadline, now.Add(by))
	return true
}

func (w *Window) failAt(i int, delay time.Duration, reason string, now time.Time) {
	e := &w.entries[i]
	e.failures++
	e.reason, e.tag, e.member = reason, 0, ""
	if w.exhausted(e.failures) {
		e.state = dead
	} else {
		if delay < 0 {
			delay = w.cfg.Backoff(e.failures)
		}
		e.state, e.notBefore = delayed, now.Add(delay)
	}
	w.revokeAfter(i)
}

// revokeAfter takes back everything delivered after a failed record in ordered
// mode, so it is seen again after the failed record. Those records did not fail
// and keep their attempt count.
func (w *Window) revokeAfter(i int) {
	if w.cfg.Mode != Ordered {
		return
	}
	for j := i + 1; j < len(w.entries); j++ {
		if e := &w.entries[j]; e.state == inFlight {
			e.state, e.tag, e.member = ready, 0, ""
		}
	}
}

// Expire fails deliveries that were not settled in time and returns how many.
func (w *Window) Expire(now time.Time) int {
	n := 0
	for i := range w.entries {
		e := &w.entries[i]
		if e.state != inFlight {
			continue
		}
		if now.After(e.deadline) {
			w.failAt(i, -1, "acknowledgement timeout", now)
			n++
		}
		if w.cfg.Mode == Ordered {
			break // only the oldest delivery is on the clock
		}
	}
	return n
}

// Release takes back everything held by member. After a crash the records that
// may have caused it count as failed: all of them in shared mode, only the
// oldest in ordered mode, where the rest had not been started.
func (w *Window) Release(member string, crashed bool, now time.Time) int {
	n := 0
	for i := range w.entries {
		e := &w.entries[i]
		if e.state != inFlight || e.member != member {
			continue
		}
		n++
		if crashed && (w.cfg.Mode == Shared || n == 1) {
			w.failAt(i, -1, "consumer lost", now)
			continue
		}
		e.state, e.tag, e.member = ready, 0, ""
	}
	return n
}

// TakeDead returns records to dead-letter. Each is returned once until
// DeadDone reports the outcome.
func (w *Window) TakeDead() []Dead {
	var out []Dead
	for i := range w.entries {
		if e := &w.entries[i]; e.state == dead && !e.handing {
			e.handing = true
			out = append(out, Dead{e.rec, e.failures, e.reason})
		}
	}
	return out
}

// DeadDone finishes a record once its dead-letter copy is committed, or makes
// it available to TakeDead again if the copy failed.
func (w *Window) DeadDone(off int64, ok bool, now time.Time) {
	i := off - w.base
	if i < 0 || i >= int64(len(w.entries)) || w.entries[i].state != dead {
		return
	}
	if ok {
		w.finish(&w.entries[i], now)
	} else {
		w.entries[i].handing = false
	}
}

// InFlight counts unsettled deliveries.
func (w *Window) InFlight() int {
	n := 0
	for i := range w.entries {
		if w.entries[i].state == inFlight {
			n++
		}
	}
	return n
}

// Retrying counts records waiting for a retry or for the dead-letter queue.
func (w *Window) Retrying() int {
	n := 0
	for i := range w.entries {
		if s := w.entries[i].state; s == delayed || s == dead {
			n++
		}
	}
	return n
}

// Position returns the state to persist. Restoring it never loses a record; it
// may repeat deliveries that were in flight.
func (w *Window) Position() Position {
	p := Position{Committed: w.base}
	for i := range w.entries {
		e, off := &w.entries[i], w.base+int64(i)
		if e.state == done {
			if n := len(p.Done); n > 0 && p.Done[n-1][1] == off {
				p.Done[n-1][1]++
			} else {
				p.Done = append(p.Done, [2]int64{off, off + 1})
			}
		} else if e.failures > 0 {
			if p.Failures == nil {
				p.Failures = map[int64]Failure{}
			}
			f := Failure{Count: e.failures, Reason: e.reason}
			if !e.notBefore.IsZero() {
				f.NotBefore = e.notBefore.UnixMilli()
			}
			p.Failures[off] = f
		}
	}
	// Restored facts about records that were not fetched again yet still hold.
	next := w.Next()
	for _, d := range w.restore.Done {
		if d[1] > next {
			p.Done = append(p.Done, [2]int64{max(d[0], next), d[1]})
		}
	}
	for off, f := range w.restore.Failures {
		if off >= next {
			if p.Failures == nil {
				p.Failures = map[int64]Failure{}
			}
			p.Failures[off] = f
		}
	}
	return p
}

// Item is one record of a window, as shown to an operator.
type Item struct {
	Offset   int64  `json:"offset"`
	State    string `json:"state"` // ready, in-flight, retrying, dead or done
	Failures int    `json:"failures,omitempty"`
	Member   string `json:"member,omitempty"`
	Until    int64  `json:"until,omitempty"` // unix ms: the acknowledgement deadline, or the time of the retry
	Reason   string `json:"reason,omitempty"`
	Key      []byte `json:"-"`
	Size     int    `json:"size,omitempty"`
}

var stateNames = [...]string{ready: "ready", inFlight: "in-flight", delayed: "retrying", dead: "dead", done: "done"}

// Items describes the first limit records of the window. It changes nothing.
func (w *Window) Items(limit int) []Item {
	out := make([]Item, 0, min(limit, len(w.entries)))
	for i := range w.entries[:min(limit, len(w.entries))] {
		e := &w.entries[i]
		it := Item{Offset: w.base + int64(i), State: stateNames[e.state], Failures: e.failures, Member: e.member, Reason: e.reason, Key: e.rec.Key}
		switch e.state {
		case inFlight:
			it.Until = e.deadline.UnixMilli()
		case delayed:
			it.Until = e.notBefore.UnixMilli()
		}
		if e.state != done {
			it.Size = e.rec.Size()
		}
		out = append(out, it)
	}
	return out
}

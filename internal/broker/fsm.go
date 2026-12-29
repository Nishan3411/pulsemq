package broker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/replication"
	"github.com/Nishan3411/pulsemq/internal/storage"
)

// stateMachine is a deterministic consumer of an internal topic.
type stateMachine interface {
	Apply(offset int64, cmd []byte) any
	Snapshot() ([]byte, error)
	Restore([]byte) error
}

// fsm applies the committed records of an internal partition to a state machine
// and replaces the log prefix with snapshots.
type fsm struct {
	b     *Broker
	name  string
	path  string
	every int64
	r     *replication.Replica

	mu      sync.Mutex // guards sm, applied, snap
	sm      stateMachine
	applied int64 // next offset to apply
	snap    replication.Snapshot

	// wmu is held across Replica.Append, so it must never be taken while mu is
	// held: Install runs with the replica locked and takes mu.
	wmu     sync.Mutex
	waiting map[int64]chan any

	kmu  sync.Mutex
	wake chan struct{} // closed and replaced whenever applied moves
}

type snapshotFile struct {
	LastOffset int64           `json:"lastOffset"`
	LastEpoch  uint32          `json:"lastEpoch"`
	State      json.RawMessage `json:"state"`
}

func newFSM(b *Broker, name, dir string, sm stateMachine) (*fsm, error) {
	f := &fsm{b: b, name: name, path: filepath.Join(dir, "snapshot.json"), every: b.cfg.SnapshotEvery, sm: sm,
		waiting: map[int64]chan any{}, wake: make(chan struct{})}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return f, nil
	}
	if err != nil {
		return nil, err
	}
	var s snapshotFile
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	if err := sm.Restore(s.State); err != nil {
		return nil, err
	}
	f.snap = replication.Snapshot{LastOffset: s.LastOffset, LastEpoch: s.LastEpoch, Data: s.State}
	f.applied = s.LastOffset + 1
	return f, nil
}

// Latest implements replication.Snapshotter.
func (f *fsm) Latest() (replication.Snapshot, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snap, f.snap.Data != nil
}

// Install implements replication.Snapshotter. It is called with the replica
// locked, so nothing here may call back into the replica while holding mu.
func (f *fsm) Install(s replication.Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.save(s); err != nil {
		return err
	}
	if err := f.sm.Restore(s.Data); err != nil {
		return err
	}
	f.snap = s
	f.moved(s.LastOffset + 1)
	return nil
}

func (f *fsm) save(s replication.Snapshot) error {
	b, err := json.Marshal(snapshotFile{s.LastOffset, s.LastEpoch, s.Data})
	if err != nil {
		return err
	}
	return storage.WriteFileAtomic(f.path, b)
}

func (f *fsm) moved(to int64) {
	f.applied = to
	f.kmu.Lock()
	close(f.wake)
	f.wake = make(chan struct{})
	f.kmu.Unlock()
}

// run applies committed records until ctx ends.
func (f *fsm) run(ctx context.Context) {
	ch := make(chan struct{}, 1)
	f.r.Subscribe(ch)
	defer f.r.Unsubscribe(ch)
	for {
		progressed, err := f.applyNext()
		if err != nil && !errors.Is(err, storage.ErrClosed) {
			f.b.log.Error("applying internal topic failed", "topic", f.name, "err", err)
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return
			}
		}
		if progressed {
			continue
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

func (f *fsm) applyNext() (bool, error) {
	f.mu.Lock()
	from := f.applied
	f.mu.Unlock()
	raw, err := f.r.ReadApplied(from, 1<<20)
	if errors.Is(err, storage.ErrOffsetRange) {
		return false, nil // a snapshot is about to be installed
	}
	if err != nil || len(raw) == 0 {
		return false, err
	}
	batches, err := record.ParseAll(raw)
	if err != nil {
		return false, err
	}
	results := map[int64]any{}
	defer func() {
		f.wmu.Lock()
		defer f.wmu.Unlock()
		for off, res := range results {
			if ch := f.waiting[off]; ch != nil {
				ch <- res
				delete(f.waiting, off)
			}
		}
	}()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.applied != from {
		return true, nil // a snapshot was installed meanwhile
	}
	var last replication.Snapshot
	next := from
	for i := range batches {
		bt := &batches[i]
		if !bt.Control() {
			recs, err := bt.Records()
			if err != nil {
				return false, err
			}
			for _, r := range recs {
				if r.Offset < from {
					continue
				}
				results[r.Offset] = f.sm.Apply(r.Offset, r.Value)
			}
		}
		next = bt.NextOffset()
		last.LastOffset, last.LastEpoch = next-1, bt.Epoch
	}
	f.moved(next)
	if next-1-f.snap.LastOffset >= f.every {
		if last.Data, err = f.sm.Snapshot(); err != nil {
			return true, err
		}
		if err := f.save(last); err != nil {
			return true, err
		}
		f.snap = last
		if _, err := f.r.Log().DeletePrefix(last.LastOffset + 1); err != nil {
			return true, err
		}
	}
	return true, nil
}

// leading reports whether this broker leads the internal partition and has
// applied everything committed before its leadership began.
func (f *fsm) leading() (term uint32, ok bool) {
	lead, term, start := f.r.LeaderTerm()
	if !lead {
		return 0, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return term, f.applied > start
}

// waitLeading waits briefly for a new leader to finish catching up.
func (f *fsm) waitLeading(ctx context.Context) (uint32, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for {
		f.kmu.Lock()
		wake := f.wake
		f.kmu.Unlock()
		if term, ok := f.leading(); ok {
			return term, nil
		}
		if lead, _, _ := f.r.LeaderTerm(); !lead {
			return 0, errNotLeader()
		}
		select {
		case <-wake:
		case <-ctx.Done():
			return 0, errNotReady("%s is still catching up", f.name)
		}
	}
}

// barrier waits until every record appended so far has been applied.
func (f *fsm) barrier(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, produceTimeout)
	defer cancel()
	end := f.r.Log().End()
	for {
		f.kmu.Lock()
		wake := f.wake
		f.kmu.Unlock()
		f.mu.Lock()
		done := f.applied >= end
		f.mu.Unlock()
		if done {
			return nil
		}
		if lead, _, _ := f.r.LeaderTerm(); !lead {
			return errNotLeader()
		}
		select {
		case <-wake:
		case <-time.After(200 * time.Millisecond): // re-check leadership
		case <-ctx.Done():
			return errNotReady("%s is still catching up", f.name)
		}
	}
}

func encodeCmds(cmds []any) ([]byte, error) {
	now := time.Now().UnixMilli()
	recs := make([]record.Record, len(cmds))
	for i, c := range cmds {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		recs[i] = record.Record{Timestamp: now, Value: b}
	}
	return record.NewBatch(recs, 0, 0, 0, now), nil
}

// append writes commands under the given leadership term without waiting. The
// returned function waits until they are committed.
func (f *fsm) append(term uint32, cmds ...any) (func(context.Context) error, error) {
	raw, err := encodeCmds(cmds)
	if err != nil {
		return nil, err
	}
	a, err := f.r.AppendInTerm(raw, term)
	if err != nil {
		return nil, wireErr(err)
	}
	return func(ctx context.Context) error { return unknownOutcome(f.r.Wait(ctx, a, true)) }, nil
}

// propose writes one command, waits until it is committed and applied, and
// returns the state machine's answer.
func (f *fsm) propose(ctx context.Context, cmd any) (any, error) {
	raw, err := encodeCmds([]any{cmd})
	if err != nil {
		return nil, err
	}
	ch := make(chan any, 1)
	f.wmu.Lock() // held so the record cannot be applied before ch is registered
	a, err := f.r.Append(raw)
	if err == nil {
		f.waiting[a.Base] = ch
	}
	f.wmu.Unlock()
	if err != nil {
		return nil, wireErr(err)
	}
	if err := f.r.Wait(ctx, a, true); err != nil {
		f.wmu.Lock()
		delete(f.waiting, a.Base)
		f.wmu.Unlock()
		return nil, unknownOutcome(err)
	}
	select {
	case res := <-ch:
		return res, nil
	case <-ctx.Done():
		return nil, unknownOutcome(ctx.Err())
	}
}

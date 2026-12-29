package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/storage"
)

var (
	// ErrNotLeader means this replica does not lead the partition, or lost
	// leadership while the caller waited. In the second case the outcome of an
	// append is unknown and the producer must retry with the same sequence.
	ErrNotLeader = errors.New("not the partition leader")
	ErrRemoved   = errors.New("replica was removed")
)

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// Snapshotter is implemented by the state machines of internal topics, whose
// log prefix is replaced by a snapshot instead of expiring.
type Snapshotter interface {
	Latest() (Snapshot, bool)
	Install(Snapshot) error
}

// progress is what a leader knows about one follower.
type progress struct {
	match       int64 // the follower durably holds every record below match
	lastContact time.Time
	lastCaught  time.Time // last time match reached the log end
}

type waiter struct {
	offset int64
	local  bool // wait for local durability instead of commitment
	ch     chan error
}

// Replica is one broker's copy of a partition.
type Replica struct {
	ID     GroupID
	Voters []int32
	node   *Node
	log    *storage.Log
	dir    string
	snap   Snapshotter

	mu          sync.Mutex
	epoch       uint32 // persisted before it is used in any reply
	votedFor    int32  // persisted with epoch; 0 is nobody
	role        Role
	leader      int32
	hw          int64 // every record below hw is committed
	durable     int64 // own log end counted towards the quorum
	termStart   int64 // first offset written by the current leadership
	peers       map[int32]*progress
	deadline    time.Time // when to stand for election
	lastContact time.Time // last valid message from the leader
	frozenUntil time.Time // appends are paused during a leadership transfer
	electing    bool
	removed     bool
	dirty       bool // has data that was not fsynced
	failed      error
	waiters     []waiter
	subs        map[chan struct{}]struct{}
	syncCh      chan struct{}
	syncDone    chan struct{}
}

type voteState struct {
	Epoch    uint32 `json:"epoch"`
	VotedFor int32  `json:"votedFor"`
}

func (r *Replica) votePath() string { return filepath.Join(r.dir, "vote.json") }

func (r *Replica) loadVote() error {
	b, err := os.ReadFile(r.votePath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var v voteState
	if err := json.Unmarshal(b, &v); err != nil {
		return fmt.Errorf("%s: %w", r.votePath(), err)
	}
	r.epoch, r.votedFor = v.Epoch, v.VotedFor
	return nil
}

// setEpoch durably adopts an epoch and vote. If the disk fails the replica stops
// taking part: answering with unpersisted state could elect two leaders.
func (r *Replica) setEpoch(epoch uint32, vote int32) error {
	b, _ := json.Marshal(voteState{epoch, vote})
	if err := storage.WriteFileAtomic(r.votePath(), b); err != nil {
		r.fail(fmt.Errorf("persist vote: %w", err))
		return r.failed
	}
	r.epoch, r.votedFor = epoch, vote
	return nil
}

func (r *Replica) fail(err error) {
	if r.failed == nil {
		r.failed = err
		r.node.cfg.Logf("partition %s: stopped: %v", r.ID, err)
	}
	r.becomeFollower(0)
}

func (r *Replica) quorum() int { return len(r.Voters)/2 + 1 }

func (r *Replica) resetDeadline(now time.Time) {
	t := r.node.cfg.ElectionTimeout
	r.deadline = now.Add(t + time.Duration(rand.Int63n(int64(t))))
}

func (r *Replica) notify() {
	for ch := range r.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Subscribe registers ch for a non-blocking signal whenever the log end, high
// watermark or role changes. ch should have capacity 1.
func (r *Replica) Subscribe(ch chan struct{}) {
	r.mu.Lock()
	r.subs[ch] = struct{}{}
	r.mu.Unlock()
}

func (r *Replica) Unsubscribe(ch chan struct{}) {
	r.mu.Lock()
	delete(r.subs, ch)
	r.mu.Unlock()
}

// becomeFollower drops leadership. Waiting producers learn that the outcome is
// unknown.
func (r *Replica) becomeFollower(leader int32) {
	was := r.role
	r.role = Follower
	if r.leader != leader {
		r.leader = leader
		if leader != 0 {
			r.node.kickFetcher(leader)
		}
	}
	if was == Leader {
		for _, w := range r.waiters {
			w.ch <- ErrNotLeader
		}
		r.waiters = nil
		r.resetDeadline(time.Now())
		r.node.cfg.Logf("partition %s: broker %d stepped down at epoch %d", r.ID, r.node.cfg.Self, r.epoch)
	}
	r.notify()
}

func (r *Replica) becomeLeader() {
	now := time.Now()
	r.role, r.leader = Leader, r.node.cfg.Self
	r.frozenUntil = time.Time{}
	r.peers = map[int32]*progress{}
	for _, v := range r.Voters {
		if v != r.node.cfg.Self {
			r.peers[v] = &progress{lastContact: now}
		}
	}
	// Raft commits entries of earlier epochs only together with one of its own,
	// so a new leader appends a control record immediately.
	raw := record.NewBatch([]record.Record{{Timestamp: now.UnixMilli()}}, record.AttrControl, 0, 0, now.UnixMilli())
	res, err := r.log.Append(raw, r.epoch)
	if err != nil {
		r.fail(fmt.Errorf("append epoch start: %w", err))
		return
	}
	r.termStart = res.Base
	r.node.cfg.Logf("partition %s: broker %d leads epoch %d from offset %d", r.ID, r.node.cfg.Self, r.epoch, res.Base)
	r.afterLocalAppend()
	r.node.kickHeartbeats()
}

// afterLocalAppend runs with mu held after the leader's log grew.
func (r *Replica) afterLocalAppend() {
	if r.node.cfg.Fsync == FsyncAlways {
		select {
		case r.syncCh <- struct{}{}:
		default:
		}
	} else {
		r.dirty = true
		r.durable = r.log.End()
		r.advance()
	}
	r.notify()
}

// syncLoop implements group commit for FsyncAlways: one fsync covers every
// append that arrived while the previous one was running.
func (r *Replica) syncLoop() {
	defer close(r.syncDone)
	for range r.syncCh {
		end, err := r.log.Sync(true)
		r.mu.Lock()
		if err != nil && !r.removed {
			r.fail(fmt.Errorf("fsync: %w", err))
		} else if r.role == Leader && end > r.durable {
			r.durable = end
			r.advance()
		}
		r.mu.Unlock()
	}
}

// advance recomputes the high watermark on the leader: the highest offset held
// by a majority, provided the record before it belongs to the current epoch.
func (r *Replica) advance() {
	if r.role != Leader {
		return
	}
	match := []int64{r.durable}
	for _, p := range r.peers {
		match = append(match, p.match)
	}
	sort.Slice(match, func(i, j int) bool { return match[i] > match[j] })
	if c := match[r.quorum()-1]; c > r.hw && c > r.termStart {
		r.hw = c
		r.notify()
	}
	keep := r.waiters[:0]
	for _, w := range r.waiters {
		if (w.local && r.durable > w.offset) || (!w.local && r.hw > w.offset) {
			w.ch <- nil
		} else {
			keep = append(keep, w)
		}
	}
	r.waiters = keep
}

// Appended identifies a leader append so the caller can wait for it.
type Appended struct {
	storage.AppendResult
	term uint32
}

// Append writes an encoded batch if this replica leads the partition.
func (r *Replica) Append(raw []byte) (Appended, error) { return r.AppendInTerm(raw, 0) }

// AppendInTerm is Append, restricted to one leadership epoch unless term is 0.
// A coordinator uses it so that state it built up under an earlier leadership
// can never overwrite what a successor wrote in between.
func (r *Replica) AppendInTerm(raw []byte, term uint32) (Appended, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.removed:
		return Appended{}, ErrRemoved
	case r.failed != nil:
		return Appended{}, r.failed
	case r.role != Leader || (term != 0 && term != r.epoch) || time.Now().Before(r.frozenUntil):
		return Appended{}, ErrNotLeader
	}
	res, err := r.log.Append(raw, r.epoch)
	if err != nil {
		return Appended{}, err
	}
	if !res.Duplicate {
		r.afterLocalAppend()
	}
	return Appended{res, r.epoch}, nil
}

// Wait blocks until the append is durable on the leader (committed=false) or on
// a majority of replicas (committed=true).
func (r *Replica) Wait(ctx context.Context, a Appended, committed bool) error {
	r.mu.Lock()
	if r.role != Leader || r.epoch != a.term {
		r.mu.Unlock()
		return ErrNotLeader
	}
	if (committed && r.hw > a.Last) || (!committed && r.durable > a.Last) {
		r.mu.Unlock()
		return nil
	}
	w := waiter{offset: a.Last, local: !committed, ch: make(chan error, 1)}
	r.waiters = append(r.waiters, w)
	r.mu.Unlock()
	select {
	case err := <-w.ch:
		return err
	case <-ctx.Done():
		r.mu.Lock()
		for i := range r.waiters {
			if r.waiters[i].ch == w.ch {
				r.waiters = append(r.waiters[:i], r.waiters[i+1:]...)
				break
			}
		}
		r.mu.Unlock()
		return ctx.Err()
	}
}

// ReadCommitted returns raw committed batches from off. Only the leader serves
// reads. The high watermark is returned with the data.
func (r *Replica) ReadCommitted(off int64, maxBytes int) (raw []byte, hw int64, err error) {
	r.mu.Lock()
	hw, role := r.hw, r.role
	r.mu.Unlock()
	if role != Leader {
		return nil, hw, ErrNotLeader
	}
	raw, err = r.log.Read(off, maxBytes, hw)
	return raw, hw, err
}

// ReadApplied reads committed batches regardless of role, for state machines.
func (r *Replica) ReadApplied(off int64, maxBytes int) ([]byte, error) {
	return r.log.Read(off, maxBytes, r.HW())
}

func (r *Replica) HW() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hw
}

// LeaderTerm reports whether this replica leads, its epoch, and the first
// offset of that leadership. A state machine that applied termStart has seen
// every record committed by earlier leaders.
func (r *Replica) LeaderTerm() (leading bool, epoch uint32, termStart int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.role == Leader, r.epoch, r.termStart
}

// LeaderID returns the known leader, or 0.
func (r *Replica) LeaderID() int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leader
}

func (r *Replica) Log() *storage.Log { return r.log }

// PeerStatus describes a follower as seen by the leader.
type PeerStatus struct {
	ID     int32 `json:"id"`
	Match  int64 `json:"match"`
	Lag    int64 `json:"lag"`
	InSync bool  `json:"inSync"`
}

// Status is a point-in-time view of a replica.
type Status struct {
	Role     string       `json:"role"`
	Leader   int32        `json:"leader"`
	Epoch    uint32       `json:"epoch"`
	Start    int64        `json:"start"`
	End      int64        `json:"end"`
	HW       int64        `json:"hw"`
	DataEnd  int64        `json:"dataEnd"`
	Records  int64        `json:"records"` // committed and retained, without control records
	Bytes    int64        `json:"bytes"`
	Segments int          `json:"segments"`
	Peers    []PeerStatus `json:"peers,omitempty"`
	Error    string       `json:"error,omitempty"`
}

func (r *Replica) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Status{Role: r.role.String(), Leader: r.leader, Epoch: r.epoch, HW: r.hw,
		Start: r.log.Start(), End: r.log.End(), DataEnd: r.log.DataEnd(), Bytes: r.log.Size(), Segments: r.log.Segments()}
	s.Records = max(0, s.HW-s.Start-r.log.EpochStarts(s.Start, s.HW))
	if r.failed != nil {
		s.Error = r.failed.Error()
	}
	if r.role == Leader {
		now := time.Now()
		for _, v := range r.Voters {
			if p := r.peers[v]; p != nil {
				s.Peers = append(s.Peers, PeerStatus{v, p.match, s.End - p.match,
					now.Sub(p.lastContact) < 2*r.node.cfg.ElectionTimeout && (p.match >= s.End || now.Sub(p.lastCaught) < 5*time.Second)})
			}
		}
	}
	return s
}

// tick runs periodically and decides whether to stand for election or, on a
// leader, whether contact with a majority has been lost.
func (r *Replica) tick(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed || r.failed != nil {
		return
	}
	if r.role == Leader {
		reachable := 1
		for _, p := range r.peers {
			if now.Sub(p.lastContact) < 2*r.node.cfg.ElectionTimeout {
				reachable++
			}
		}
		if reachable < r.quorum() {
			r.node.cfg.Logf("partition %s: broker %d lost contact with a majority", r.ID, r.node.cfg.Self)
			r.becomeFollower(0)
		}
		return
	}
	if r.electing || now.Before(r.deadline) {
		return
	}
	r.electing = true
	r.node.goRun(func() { r.stand(false) })
}

// stand runs an election. Unless forced by a leadership transfer it begins with
// a pre-vote, so a broker that was cut off cannot depose a healthy leader by
// returning with a higher epoch.
func (r *Replica) stand(force bool) {
	defer func() {
		r.mu.Lock()
		r.electing = false
		if r.role != Leader {
			r.resetDeadline(time.Now())
		}
		r.mu.Unlock()
	}()
	r.mu.Lock()
	from := r.epoch
	r.mu.Unlock()
	if !force && len(r.Voters) > 1 {
		if won, _ := r.collectVotes(from+1, true); !won {
			return
		}
	}
	r.mu.Lock()
	if r.removed || r.failed != nil || r.epoch != from || r.role == Leader {
		r.mu.Unlock()
		return
	}
	if r.setEpoch(from+1, r.node.cfg.Self) != nil {
		r.mu.Unlock()
		return
	}
	r.role, r.leader = Candidate, 0
	r.mu.Unlock()
	won, newer := r.collectVotes(from+1, false)
	r.mu.Lock()
	defer r.mu.Unlock()
	if newer > r.epoch {
		if r.setEpoch(newer, 0) == nil {
			r.becomeFollower(0)
		}
		return
	}
	if won && r.role == Candidate && r.epoch == from+1 && !r.removed {
		r.becomeLeader()
	}
}

func (r *Replica) collectVotes(epoch uint32, pre bool) (won bool, newer uint32) {
	end, last := r.log.Tail()
	req := &VoteRequest{Group: r.ID, Epoch: epoch, Candidate: r.node.cfg.Self, LastEpoch: last, End: end, Pre: pre}
	ctx, cancel := context.WithTimeout(r.node.ctx, r.node.cfg.ElectionTimeout)
	defer cancel()
	votes, pending := 1, 0
	ch := make(chan *VoteResponse, len(r.Voters))
	for _, v := range r.Voters {
		if v == r.node.cfg.Self {
			continue
		}
		pending++
		go func() {
			resp, err := r.node.transport.Vote(ctx, v, req)
			if err != nil {
				resp = &VoteResponse{}
			}
			ch <- resp
		}()
	}
	for votes < r.quorum() && pending > 0 {
		resp := <-ch
		pending--
		if resp.Granted {
			votes++
		}
		newer = max(newer, resp.Epoch)
	}
	if pre {
		newer = 0
	}
	return votes >= r.quorum(), newer
}

func (r *Replica) handleVote(req *VoteRequest) (*VoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed || r.failed != nil {
		return nil, ErrRemoved
	}
	now := time.Now()
	end, last := r.log.Tail()
	upToDate := req.LastEpoch > last || (req.LastEpoch == last && req.End >= end)
	if req.Pre {
		healthy := r.role == Leader || (r.leader != 0 && now.Sub(r.lastContact) < r.node.cfg.ElectionTimeout)
		return &VoteResponse{r.epoch, req.Epoch > r.epoch && upToDate && !healthy}, nil
	}
	if req.Epoch < r.epoch {
		return &VoteResponse{r.epoch, false}, nil
	}
	if req.Epoch > r.epoch {
		if err := r.setEpoch(req.Epoch, 0); err != nil {
			return nil, err
		}
		r.becomeFollower(0)
	}
	if !upToDate || (r.votedFor != 0 && r.votedFor != req.Candidate) || r.role == Leader {
		return &VoteResponse{r.epoch, false}, nil
	}
	if r.votedFor == 0 {
		if err := r.setEpoch(r.epoch, req.Candidate); err != nil {
			return nil, err
		}
	}
	r.resetDeadline(now)
	return &VoteResponse{r.epoch, true}, nil
}

// observeLeader handles a claim of leadership and returns our epoch.
func (r *Replica) observeLeader(from int32, epoch uint32) uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed || r.failed != nil {
		return 0
	}
	if epoch < r.epoch {
		return r.epoch
	}
	if epoch > r.epoch {
		if r.setEpoch(epoch, 0) != nil {
			return 0
		}
		r.becomeFollower(from)
	}
	if r.role == Leader {
		r.fail(fmt.Errorf("brokers %d and %d both claim epoch %d", from, r.node.cfg.Self, epoch))
		return 0
	}
	now := time.Now()
	r.lastContact = now
	r.resetDeadline(now)
	if r.role != Follower || r.leader != from {
		r.becomeFollower(from)
	}
	return r.epoch
}

// higherEpoch reacts to a reply that carries a newer epoch.
func (r *Replica) higherEpoch(epoch uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if epoch > r.epoch && r.failed == nil && !r.removed && r.setEpoch(epoch, 0) == nil {
		r.becomeFollower(0)
	}
}

// serveFetch evaluates one fetch item on the leader. ready=false means there is
// nothing to tell the follower yet.
func (r *Replica) serveFetch(from int32, it *FetchItem, maxBytes int) (res FetchResult, ready bool) {
	res = FetchResult{Group: r.ID}
	r.mu.Lock()
	defer r.mu.Unlock()
	res.Epoch = r.epoch
	if r.removed {
		res.Status = FetchUnknown
		return res, true
	}
	p := r.peers[from]
	if r.role != Leader || it.Epoch != r.epoch || p == nil {
		res.Status = FetchNotLeader
		return res, true
	}
	now := time.Now()
	p.lastContact = now
	res.HW = r.hw
	start, end := r.log.Start(), r.log.End()
	res.LogStart, res.PrevEpoch = start, r.log.EpochAt(start-1)
	outOfRange := it.Offset < start
	if it.Offset > 0 && !outOfRange {
		e, epochEnd, ok := r.log.EndOffsetForEpoch(it.LastEpoch)
		switch {
		case !ok && start == 0: // nothing in common, not even the first record
			res.Status = FetchDiverged
			return res, true
		case !ok:
			outOfRange = true
		case e != it.LastEpoch || epochEnd < it.Offset:
			res.Status, res.DivergeEpoch, res.DivergeEnd = FetchDiverged, e, epochEnd
			return res, true
		}
	}
	if outOfRange {
		res.Status = FetchOutOfRange
		if r.snap != nil {
			res.Status = FetchNeedSnapshot
		}
		return res, true
	}
	// The follower's log is a verified prefix of ours up to it.Offset.
	p.match = it.Offset
	if p.match >= end {
		p.lastCaught = now
	}
	r.advance()
	res.HW = r.hw
	if it.Offset < end {
		data, err := r.log.Read(it.Offset, maxBytes, end)
		if err != nil {
			r.fail(fmt.Errorf("read for replication: %w", err))
			res.Status = FetchNotLeader
			return res, true
		}
		res.Data = data
	}
	return res, len(res.Data) > 0 || r.hw > it.HW
}

// fetchItem builds the follower's next fetch, or ok=false if it does not follow leader.
func (r *Replica) fetchItem(leader int32) (FetchItem, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed || r.failed != nil || r.role != Follower || r.leader != leader {
		return FetchItem{}, false
	}
	end, last := r.log.Tail()
	return FetchItem{r.ID, r.epoch, end, last, r.hw}, true
}

// applyFetch applies a leader's answer. needSnapshot asks the caller to fetch
// and install a snapshot.
func (r *Replica) applyFetch(leader int32, sent FetchItem, res *FetchResult) (needSnapshot bool) {
	if res.Status == FetchNotLeader {
		r.higherEpoch(res.Epoch)
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed || r.failed != nil || r.role != Follower || r.leader != leader || r.epoch != sent.Epoch || res.Epoch != sent.Epoch || r.log.End() != sent.Offset {
		return false // the world changed while the request was in flight
	}
	now := time.Now()
	switch res.Status {
	case FetchOK:
		if len(res.Data) > 0 {
			err := r.log.AppendReplicated(res.Data)
			if err == nil && r.node.cfg.Fsync == FsyncAlways {
				// The next fetch reports this data as durable.
				_, err = r.log.Sync(true)
			}
			if err != nil {
				r.fail(fmt.Errorf("append replicated data: %w", err))
				return false
			}
			r.dirty = true
		}
		if hw := min(res.HW, r.log.End()); hw > r.hw {
			r.hw = hw
		}
		r.lastContact = now
		r.resetDeadline(now)
		r.notify()
	case FetchDiverged:
		to := res.DivergeEnd
		if _, end, ok := r.log.EndOffsetForEpoch(res.DivergeEpoch); ok {
			to = min(to, end)
		} else {
			to = r.log.Start()
		}
		if to < r.hw {
			r.fail(fmt.Errorf("refusing to truncate committed records: to %d, high watermark %d", to, r.hw))
			return false
		}
		r.node.cfg.Logf("partition %s: broker %d truncates diverged log from %d to %d", r.ID, r.node.cfg.Self, sent.Offset, to)
		if err := r.log.TruncateTo(to); err != nil {
			r.fail(fmt.Errorf("truncate: %w", err))
			return false
		}
		r.node.truncations.Add(1)
		r.notify()
	case FetchOutOfRange:
		r.node.cfg.Logf("partition %s: broker %d restarts its log at %d", r.ID, r.node.cfg.Self, res.LogStart)
		if err := r.log.ResetTo(res.LogStart, res.PrevEpoch); err != nil {
			r.fail(fmt.Errorf("reset: %w", err))
			return false
		}
		r.hw = max(r.hw, res.LogStart)
		r.notify()
	case FetchNeedSnapshot:
		return true
	}
	return false
}

func (r *Replica) installSnapshot(leader int32, epoch uint32, s *Snapshot) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.removed || r.role != Follower || r.leader != leader || r.epoch != epoch || s.LastOffset < r.hw {
		return nil
	}
	// The snapshot is durable before the log it replaces disappears.
	if err := r.snap.Install(*s); err != nil {
		return err
	}
	if err := r.log.ResetTo(s.LastOffset+1, s.LastEpoch); err != nil {
		r.fail(fmt.Errorf("reset for snapshot: %w", err))
		return r.failed
	}
	r.hw = s.LastOffset + 1
	r.node.cfg.Logf("partition %s: broker %d installed a snapshot through offset %d", r.ID, r.node.cfg.Self, s.LastOffset)
	r.notify()
	return nil
}

// Transfer hands leadership to target once it is caught up. Appends are refused
// for a moment so that it can be.
func (r *Replica) Transfer(ctx context.Context, target int32) error {
	r.mu.Lock()
	p := r.peers[target]
	if r.role != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}
	if p == nil {
		r.mu.Unlock()
		return fmt.Errorf("broker %d does not replicate this partition", target)
	}
	pause := r.node.cfg.ElectionTimeout
	r.frozenUntil = time.Now().Add(pause)
	epoch := r.epoch
	r.mu.Unlock()
	defer func() { r.mu.Lock(); r.frozenUntil = time.Time{}; r.mu.Unlock() }()
	ctx, cancel := context.WithTimeout(ctx, pause)
	defer cancel()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		r.mu.Lock()
		caught := p.match >= r.log.End()
		r.mu.Unlock()
		if caught {
			return r.node.transport.TimeoutNow(ctx, target, r.ID, epoch)
		}
		select {
		case <-poll.C:
		case <-ctx.Done():
			return fmt.Errorf("broker %d did not catch up in time", target)
		}
	}
}

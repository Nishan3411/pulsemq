// Package replication keeps every partition's log identical on a fixed set of
// brokers. Each partition is an independent consensus group: Raft's election and
// commit rules, with followers pulling batches from the leader (as in Kafka's
// KRaft) instead of the leader pushing them.
//
// The package does no networking. A Transport carries the requests below, which
// lets the tests run the protocol over a simulated, failing network.
package replication

import (
	"context"
	"fmt"

	"github.com/Nishan3411/pulsemq/internal/wire"
)

// GroupID names a replicated partition. Topic is a cluster-unique topic ID, so
// a topic that is deleted and created again never shares state with its past.
type GroupID struct {
	Topic     uint64
	Partition int32
}

func (g GroupID) String() string { return fmt.Sprintf("%d/%d", g.Topic, g.Partition) }

type VoteRequest struct {
	Group     GroupID
	Epoch     uint32 // epoch the candidate wants to lead
	Candidate int32
	LastEpoch uint32 // epoch of the candidate's last record
	End       int64  // the candidate's log end
	Pre       bool   // a dry run that changes no state
}

type VoteResponse struct {
	Epoch   uint32
	Granted bool
}

type HeartbeatItem struct {
	Group GroupID
	Epoch uint32
}

type HeartbeatRequest struct {
	From  int32
	Items []HeartbeatItem
}

// HeartbeatResponse holds the receiver's epoch per item; 0 means it does not
// host the group yet.
type HeartbeatResponse struct{ Epochs []uint32 }

type FetchItem struct {
	Group     GroupID
	Epoch     uint32
	Offset    int64  // the follower's log end: everything before it is durable there
	LastEpoch uint32 // epoch of the record at Offset-1
	HW        int64  // high watermark known to the follower
}

type FetchRequest struct {
	From      int32
	MaxWaitMs uint32
	Items     []FetchItem
}

// Fetch outcomes.
const (
	FetchOK           uint8 = iota
	FetchNotLeader          // Epoch holds the receiver's epoch
	FetchDiverged           // truncate: DivergeEpoch ends at DivergeEnd on the leader
	FetchOutOfRange         // the leader no longer has Offset: restart at LogStart
	FetchUnknown            // the receiver does not host the group
	FetchNeedSnapshot       // like FetchOutOfRange for groups with a state machine
)

type FetchResult struct {
	Group        GroupID
	Status       uint8
	Epoch        uint32
	HW           int64
	DivergeEpoch uint32
	DivergeEnd   int64
	LogStart     int64
	PrevEpoch    uint32 // epoch of the record before LogStart
	Data         []byte
}

type FetchResponse struct{ Items []FetchResult }

type Snapshot struct {
	LastOffset int64
	LastEpoch  uint32
	Data       []byte
}

// Transport sends requests to peer brokers.
type Transport interface {
	Vote(ctx context.Context, peer int32, r *VoteRequest) (*VoteResponse, error)
	Heartbeat(ctx context.Context, peer int32, r *HeartbeatRequest) (*HeartbeatResponse, error)
	Fetch(ctx context.Context, peer int32, r *FetchRequest) (*FetchResponse, error)
	Snapshot(ctx context.Context, peer int32, g GroupID) (*Snapshot, error)
	TimeoutNow(ctx context.Context, peer int32, g GroupID, epoch uint32) error
}

func (g GroupID) encode(w *wire.Writer) { w.U64(g.Topic); w.I32(g.Partition) }

// EncodeGroup and DecodeGroup are used by requests that carry only a group.
func EncodeGroup(w *wire.Writer, g GroupID) { g.encode(w) }
func DecodeGroup(r *wire.Reader) GroupID    { return GroupID{r.U64(), r.I32()} }

func (m *VoteRequest) Encode() []byte {
	var w wire.Writer
	m.Group.encode(&w)
	w.U32(m.Epoch)
	w.I32(m.Candidate)
	w.U32(m.LastEpoch)
	w.I64(m.End)
	w.Bool(m.Pre)
	return w.B
}

func DecodeVoteRequest(b []byte) (*VoteRequest, error) {
	r := wire.NewReader(b)
	m := &VoteRequest{Group: DecodeGroup(r), Epoch: r.U32(), Candidate: r.I32(), LastEpoch: r.U32(), End: r.I64(), Pre: r.Bool()}
	return m, r.Err()
}

func (m *VoteResponse) Encode() []byte {
	var w wire.Writer
	w.U32(m.Epoch)
	w.Bool(m.Granted)
	return w.B
}

func DecodeVoteResponse(b []byte) (*VoteResponse, error) {
	r := wire.NewReader(b)
	m := &VoteResponse{r.U32(), r.Bool()}
	return m, r.Err()
}

func (m *HeartbeatRequest) Encode() []byte {
	var w wire.Writer
	w.I32(m.From)
	w.U32(uint32(len(m.Items)))
	for _, it := range m.Items {
		it.Group.encode(&w)
		w.U32(it.Epoch)
	}
	return w.B
}

func DecodeHeartbeatRequest(b []byte) (*HeartbeatRequest, error) {
	r := wire.NewReader(b)
	m := &HeartbeatRequest{From: r.I32()}
	m.Items = make([]HeartbeatItem, r.Count(16))
	for i := range m.Items {
		m.Items[i] = HeartbeatItem{DecodeGroup(r), r.U32()}
	}
	return m, r.Err()
}

func (m *HeartbeatResponse) Encode() []byte {
	var w wire.Writer
	w.U32(uint32(len(m.Epochs)))
	for _, e := range m.Epochs {
		w.U32(e)
	}
	return w.B
}

func DecodeHeartbeatResponse(b []byte) (*HeartbeatResponse, error) {
	r := wire.NewReader(b)
	m := &HeartbeatResponse{Epochs: make([]uint32, r.Count(4))}
	for i := range m.Epochs {
		m.Epochs[i] = r.U32()
	}
	return m, r.Err()
}

func (m *FetchRequest) Encode() []byte {
	var w wire.Writer
	w.I32(m.From)
	w.U32(m.MaxWaitMs)
	w.U32(uint32(len(m.Items)))
	for _, it := range m.Items {
		it.Group.encode(&w)
		w.U32(it.Epoch)
		w.I64(it.Offset)
		w.U32(it.LastEpoch)
		w.I64(it.HW)
	}
	return w.B
}

func DecodeFetchRequest(b []byte) (*FetchRequest, error) {
	r := wire.NewReader(b)
	m := &FetchRequest{From: r.I32(), MaxWaitMs: r.U32()}
	m.Items = make([]FetchItem, r.Count(36))
	for i := range m.Items {
		m.Items[i] = FetchItem{DecodeGroup(r), r.U32(), r.I64(), r.U32(), r.I64()}
	}
	return m, r.Err()
}

func (m *FetchResponse) Encode() []byte {
	size := 4
	for i := range m.Items {
		size += 61 + len(m.Items[i].Data)
	}
	w := wire.Writer{B: make([]byte, 0, size)}
	w.U32(uint32(len(m.Items)))
	for _, it := range m.Items {
		it.Group.encode(&w)
		w.U8(it.Status)
		w.U32(it.Epoch)
		w.I64(it.HW)
		w.U32(it.DivergeEpoch)
		w.I64(it.DivergeEnd)
		w.I64(it.LogStart)
		w.U32(it.PrevEpoch)
		w.Bytes(it.Data)
	}
	return w.B
}

func DecodeFetchResponse(b []byte) (*FetchResponse, error) {
	r := wire.NewReader(b)
	m := &FetchResponse{Items: make([]FetchResult, r.Count(53))}
	for i := range m.Items {
		m.Items[i] = FetchResult{DecodeGroup(r), r.U8(), r.U32(), r.I64(), r.U32(), r.I64(), r.I64(), r.U32(), r.Bytes()}
	}
	return m, r.Err()
}

func (m *Snapshot) Encode() []byte {
	var w wire.Writer
	w.I64(m.LastOffset)
	w.U32(m.LastEpoch)
	w.Bytes(m.Data)
	return w.B
}

func DecodeSnapshot(b []byte) (*Snapshot, error) {
	r := wire.NewReader(b)
	m := &Snapshot{r.I64(), r.U32(), r.Bytes()}
	return m, r.Err()
}

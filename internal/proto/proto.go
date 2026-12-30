// Package proto defines the client-facing requests and responses of the binary
// protocol. docs/PROTOCOL.md specifies the same layouts for other languages.
package proto

import (
	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// Hello must be the first request on a connection.
type Hello struct {
	Version  uint16
	ClientID string
	Token    string
	Peer     int32 // broker ID when the caller is another broker, else 0
}

func (m *Hello) Encode() []byte {
	var w wire.Writer
	w.U16(m.Version)
	w.Str(m.ClientID)
	w.Str(m.Token)
	w.I32(m.Peer)
	return w.B
}

func DecodeHello(b []byte) (*Hello, error) {
	r := wire.NewReader(b)
	m := &Hello{r.U16(), r.Str(), r.Str(), r.I32()}
	return m, r.Err()
}

type HelloReply struct {
	Broker int32
	Role   string
}

func (m *HelloReply) Encode() []byte {
	var w wire.Writer
	w.I32(m.Broker)
	w.Str(m.Role)
	return w.B
}

func DecodeHelloReply(b []byte) (*HelloReply, error) {
	r := wire.NewReader(b)
	m := &HelloReply{r.I32(), r.Str()}
	return m, r.Err()
}

type BrokerInfo struct {
	ID   int32
	Addr string
}

type PartitionInfo struct {
	Leader   int32
	Replicas []int32
}

type TopicInfo struct {
	Name       string
	ID         uint64
	Partitions []PartitionInfo
}

// Metadata answers APIMetadata, whose request is a list of topic names (empty
// for all topics).
type Metadata struct {
	Controller int32
	Brokers    []BrokerInfo
	Topics     []TopicInfo
}

func (m *Metadata) Encode() []byte {
	var w wire.Writer
	w.I32(m.Controller)
	w.U32(uint32(len(m.Brokers)))
	for _, b := range m.Brokers {
		w.I32(b.ID)
		w.Str(b.Addr)
	}
	w.U32(uint32(len(m.Topics)))
	for _, t := range m.Topics {
		w.Str(t.Name)
		w.U64(t.ID)
		w.U32(uint32(len(t.Partitions)))
		for _, p := range t.Partitions {
			w.I32(p.Leader)
			w.I32s(p.Replicas)
		}
	}
	return w.B
}

func DecodeMetadata(b []byte) (*Metadata, error) {
	r := wire.NewReader(b)
	m := &Metadata{Controller: r.I32()}
	for n := r.Count(6); n > 0; n-- {
		m.Brokers = append(m.Brokers, BrokerInfo{r.I32(), r.Str()})
	}
	for n := r.Count(14); n > 0; n-- {
		t := TopicInfo{Name: r.Str(), ID: r.U64()}
		for k := r.Count(8); k > 0; k-- {
			t.Partitions = append(t.Partitions, PartitionInfo{r.I32(), r.I32s()})
		}
		m.Topics = append(m.Topics, t)
	}
	return m, r.Err()
}

// CreateTopic fields left at zero use the broker's defaults. A retention of -1
// means unlimited.
type CreateTopic struct {
	Name              string
	Partitions        int32
	ReplicationFactor int32
	RetentionMs       int64
	RetentionBytes    int64
	SegmentBytes      int64
}

func (m *CreateTopic) Encode() []byte {
	var w wire.Writer
	w.Str(m.Name)
	w.I32(m.Partitions)
	w.I32(m.ReplicationFactor)
	w.I64(m.RetentionMs)
	w.I64(m.RetentionBytes)
	w.I64(m.SegmentBytes)
	return w.B
}

func DecodeCreateTopic(b []byte) (*CreateTopic, error) {
	r := wire.NewReader(b)
	m := &CreateTopic{r.Str(), r.I32(), r.I32(), r.I64(), r.I64(), r.I64()}
	return m, r.Err()
}

// Acknowledgement levels.
const (
	AcksLeader uint8 = 1 // the partition leader has written the records
	AcksQuorum uint8 = 2 // a majority of the replicas has them: the record is committed
)

// AnyPartition lets the broker choose: by key hash, or round-robin per batch.
const AnyPartition int32 = -1

type Produce struct {
	Topic      string
	Partition  int32
	Acks       uint8
	ProducerID uint64 // 0 disables deduplication
	Sequence   uint64 // increases by one per batch; reused when a batch is retried
	Records    []record.Record
	TopicID    uint64 // which topic of that name is meant; 0 is the present one
}

func (m *Produce) Encode() []byte {
	n := 48 + len(m.Topic)
	for i := range m.Records {
		n += m.Records[i].Size()
	}
	w := wire.Writer{B: make([]byte, 0, n)}
	w.Str(m.Topic)
	w.I32(m.Partition)
	w.U8(m.Acks)
	w.U64(m.ProducerID)
	w.U64(m.Sequence)
	w.U32(uint32(len(m.Records)))
	for i := range m.Records {
		m.Records[i].Encode(&w)
	}
	encodeTopicID(&w, m.TopicID)
	return w.B
}

// A topic ID ends a request, so that requests without one stay valid.
func encodeTopicID(w *wire.Writer, id uint64) {
	if id != 0 {
		w.U64(id)
	}
}

func decodeTopicID(r *wire.Reader) uint64 {
	if r.Err() != nil || r.Remaining() == 0 {
		return 0
	}
	return r.U64()
}

func DecodeProduce(b []byte) (*Produce, error) {
	r := wire.NewReader(b)
	m := &Produce{Topic: r.Str(), Partition: r.I32(), Acks: r.U8(), ProducerID: r.U64(), Sequence: r.U64()}
	m.Records = make([]record.Record, r.Count(record.MinRecordSize))
	for i := range m.Records {
		m.Records[i] = record.Decode(r)
	}
	m.TopicID = decodeTopicID(r)
	return m, r.Err()
}

// Placement is where one record was stored.
type Placement struct {
	Partition int32
	Offset    int64
}

func EncodePlacements(ps []Placement) []byte {
	w := wire.Writer{B: make([]byte, 0, 4+12*len(ps))}
	w.U32(uint32(len(ps)))
	for _, p := range ps {
		w.I32(p.Partition)
		w.I64(p.Offset)
	}
	return w.B
}

func DecodePlacements(b []byte) ([]Placement, error) {
	r := wire.NewReader(b)
	out := make([]Placement, r.Count(12))
	for i := range out {
		out[i] = Placement{r.I32(), r.I64()}
	}
	return out, r.Err()
}

// Fetch reads committed records without a consumer group.
type Fetch struct {
	Topic     string
	Partition int32
	Offset    int64
	MaxBytes  int32
	WaitMs    uint32
	TopicID   uint64 // which topic of that name is meant; 0 is the present one
}

func (m *Fetch) Encode() []byte {
	var w wire.Writer
	w.Str(m.Topic)
	w.I32(m.Partition)
	w.I64(m.Offset)
	w.I32(m.MaxBytes)
	w.U32(m.WaitMs)
	encodeTopicID(&w, m.TopicID)
	return w.B
}

func DecodeFetch(b []byte) (*Fetch, error) {
	r := wire.NewReader(b)
	m := &Fetch{r.Str(), r.I32(), r.I64(), r.I32(), r.U32(), 0}
	m.TopicID = decodeTopicID(r)
	return m, r.Err()
}

type Fetched struct {
	Start   int64 // first retained offset
	HW      int64 // end of committed data
	Next    int64 // offset to ask for next; control records are skipped
	Records []record.Record
	// Control lists the offsets of skipped control records in [Offset, Next).
	Control []int64
}

func encodeRecords(w *wire.Writer, rs []record.Record) {
	w.U32(uint32(len(rs)))
	for i := range rs {
		w.I64(rs[i].Offset)
		rs[i].Encode(w)
	}
}

func decodeRecords(r *wire.Reader) []record.Record {
	out := make([]record.Record, r.Count(8+record.MinRecordSize))
	for i := range out {
		off := r.I64()
		out[i] = record.Decode(r)
		out[i].Offset = off
	}
	return out
}

func (m *Fetched) Encode() []byte {
	n := 40 + 8*len(m.Control)
	for i := range m.Records {
		n += 8 + m.Records[i].Size()
	}
	w := wire.Writer{B: make([]byte, 0, n)}
	w.I64(m.Start)
	w.I64(m.HW)
	w.I64(m.Next)
	encodeRecords(&w, m.Records)
	w.U32(uint32(len(m.Control)))
	for _, c := range m.Control {
		w.I64(c)
	}
	return w.B
}

func DecodeFetched(b []byte) (*Fetched, error) {
	r := wire.NewReader(b)
	m := &Fetched{Start: r.I64(), HW: r.I64(), Next: r.I64(), Records: decodeRecords(r)}
	m.Control = make([]int64, r.Count(8))
	for i := range m.Control {
		m.Control[i] = r.I64()
	}
	return m, r.Err()
}

// Join adds a member to a group. Policy fields left at zero keep the group's
// current value, or the default for a new group.
type Join struct {
	Group            string
	ClientID         string
	Topics           []string
	SessionTimeoutMs uint32
	Mode             string // "ordered" or "shared"
	Start            string // "earliest" or "latest"
	MaxAttempts      int32  // -1 retries forever
	AckTimeoutMs     int64
	BackoffInitialMs int64
	BackoffMaxMs     int64
	BackoffPermille  uint32 // growth factor times 1000
}

func (m *Join) Encode() []byte {
	var w wire.Writer
	w.Str(m.Group)
	w.Str(m.ClientID)
	w.Strs(m.Topics)
	w.U32(m.SessionTimeoutMs)
	w.Str(m.Mode)
	w.Str(m.Start)
	w.I32(m.MaxAttempts)
	w.I64(m.AckTimeoutMs)
	w.I64(m.BackoffInitialMs)
	w.I64(m.BackoffMaxMs)
	w.U32(m.BackoffPermille)
	return w.B
}

func DecodeJoin(b []byte) (*Join, error) {
	r := wire.NewReader(b)
	m := &Join{r.Str(), r.Str(), r.Strs(), r.U32(), r.Str(), r.Str(), r.I32(), r.I64(), r.I64(), r.I64(), r.U32()}
	return m, r.Err()
}

type TopicPartition struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
}

// Membership answers Join and Heartbeat.
type Membership struct {
	Member           string           `json:"member"`
	Generation       uint32           `json:"generation"`
	SessionTimeoutMs uint32           `json:"sessionTimeoutMs"`
	Assigned         []TopicPartition `json:"assigned"`
}

func (m *Membership) Encode() []byte {
	var w wire.Writer
	w.Str(m.Member)
	w.U32(m.Generation)
	w.U32(m.SessionTimeoutMs)
	w.U32(uint32(len(m.Assigned)))
	for _, a := range m.Assigned {
		w.Str(a.Topic)
		w.I32(a.Partition)
	}
	return w.B
}

func DecodeMembership(b []byte) (*Membership, error) {
	r := wire.NewReader(b)
	m := &Membership{Member: r.Str(), Generation: r.U32(), SessionTimeoutMs: r.U32()}
	m.Assigned = make([]TopicPartition, r.Count(6))
	for i := range m.Assigned {
		m.Assigned[i] = TopicPartition{r.Str(), r.I32()}
	}
	return m, r.Err()
}

// MemberRef is the request body of Heartbeat and Leave.
type MemberRef struct{ Group, Member string }

func (m *MemberRef) Encode() []byte {
	var w wire.Writer
	w.Str(m.Group)
	w.Str(m.Member)
	return w.B
}

func DecodeMemberRef(b []byte) (*MemberRef, error) {
	r := wire.NewReader(b)
	m := &MemberRef{r.Str(), r.Str()}
	return m, r.Err()
}

type Poll struct {
	Group, Member string
	Max           int32
	MaxBytes      int32
	WaitMs        uint32
}

func (m *Poll) Encode() []byte {
	var w wire.Writer
	w.Str(m.Group)
	w.Str(m.Member)
	w.I32(m.Max)
	w.I32(m.MaxBytes)
	w.U32(m.WaitMs)
	return w.B
}

func DecodePoll(b []byte) (*Poll, error) {
	r := wire.NewReader(b)
	m := &Poll{r.Str(), r.Str(), r.I32(), r.I32(), r.U32()}
	return m, r.Err()
}

// Delivery is one record handed to a consumer.
type Delivery struct {
	Topic     string
	Partition int32
	Tag       uint64
	Attempt   uint32
	Record    record.Record
}

type Polled struct {
	Generation uint32
	Deliveries []Delivery
}

func (m *Polled) Encode() []byte {
	n := 16
	for i := range m.Deliveries {
		n += 40 + len(m.Deliveries[i].Topic) + m.Deliveries[i].Record.Size()
	}
	w := wire.Writer{B: make([]byte, 0, n)}
	w.U32(m.Generation)
	w.U32(uint32(len(m.Deliveries)))
	for i := range m.Deliveries {
		d := &m.Deliveries[i]
		w.Str(d.Topic)
		w.I32(d.Partition)
		w.I64(d.Record.Offset)
		w.U64(d.Tag)
		w.U32(d.Attempt)
		d.Record.Encode(&w)
	}
	return w.B
}

func DecodePolled(b []byte) (*Polled, error) {
	r := wire.NewReader(b)
	m := &Polled{Generation: r.U32()}
	m.Deliveries = make([]Delivery, r.Count(26+record.MinRecordSize))
	for i := range m.Deliveries {
		d := &m.Deliveries[i]
		d.Topic, d.Partition = r.Str(), r.I32()
		off := r.I64()
		d.Tag, d.Attempt = r.U64(), r.U32()
		d.Record = record.Decode(r)
		d.Record.Offset = off
	}
	return m, r.Err()
}

// Settlement actions.
const (
	ActionAck    uint8 = 1
	ActionNack   uint8 = 2 // retry after DelayMs, or after the group's backoff if DelayMs is -1
	ActionReject uint8 = 3 // dead-letter now
	ActionExtend uint8 = 4 // allow DelayMs more before the delivery times out
)

type Settlement struct {
	Topic     string
	Partition int32
	Offset    int64
	Tag       uint64
	Action    uint8
	DelayMs   int64
	Reason    string
}

type Settle struct {
	Group, Member string
	Items         []Settlement
}

func (m *Settle) Encode() []byte {
	var w wire.Writer
	w.Str(m.Group)
	w.Str(m.Member)
	w.U32(uint32(len(m.Items)))
	for _, it := range m.Items {
		w.Str(it.Topic)
		w.I32(it.Partition)
		w.I64(it.Offset)
		w.U64(it.Tag)
		w.U8(it.Action)
		w.I64(it.DelayMs)
		w.Str(it.Reason)
	}
	return w.B
}

func DecodeSettle(b []byte) (*Settle, error) {
	r := wire.NewReader(b)
	m := &Settle{Group: r.Str(), Member: r.Str()}
	m.Items = make([]Settlement, r.Count(33))
	for i := range m.Items {
		m.Items[i] = Settlement{r.Str(), r.I32(), r.I64(), r.U64(), r.U8(), r.I64(), r.Str()}
	}
	return m, r.Err()
}

// Settled reports per item whether the delivery was still valid. An item that
// was not (false) will be, or already was, delivered again.
type Settled struct{ OK []bool }

func (m *Settled) Encode() []byte {
	var w wire.Writer
	w.U32(uint32(len(m.OK)))
	for _, ok := range m.OK {
		w.Bool(ok)
	}
	return w.B
}

func DecodeSettled(b []byte) (*Settled, error) {
	r := wire.NewReader(b)
	m := &Settled{OK: make([]bool, r.Count(1))}
	for i := range m.OK {
		m.OK[i] = r.Bool()
	}
	return m, r.Err()
}

// Admin carries low-frequency operations as JSON. The HTTP API calls the same
// handlers.
type Admin struct {
	Op   string
	Body []byte
}

func (m *Admin) Encode() []byte {
	var w wire.Writer
	w.Str(m.Op)
	w.Bytes(m.Body)
	return w.B
}

func DecodeAdmin(b []byte) (*Admin, error) {
	r := wire.NewReader(b)
	m := &Admin{r.Str(), r.Bytes()}
	return m, r.Err()
}

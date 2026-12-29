package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// ProtocolVersion is exchanged in Hello and must match exactly.
const ProtocolVersion = 1

// MaxFrame bounds a single frame in either direction.
const MaxFrame = 64 << 20

// API identifies a request type.
type API uint8

const (
	APIHello       API = 1
	APIMetadata    API = 2
	APICreateTopic API = 3
	APIDeleteTopic API = 4
	APIProduce     API = 5
	APIFetch       API = 6
	APIJoin        API = 7
	APIHeartbeat   API = 8
	APILeave       API = 9
	APIPoll        API = 10
	APISettle      API = 11
	APIAdmin       API = 12

	// Broker-to-broker APIs, accepted only on connections that presented the
	// cluster token.
	APIVote            API = 40
	APILeaderHeartbeat API = 41
	APIReplicaFetch    API = 42
	APISnapshot        API = 43
	APIPeerStats       API = 44
	APITimeoutNow      API = 45
)

var apiNames = map[API]string{
	APIHello: "hello", APIMetadata: "metadata", APICreateTopic: "create_topic", APIDeleteTopic: "delete_topic",
	APIProduce: "produce", APIFetch: "fetch", APIJoin: "join", APIHeartbeat: "heartbeat", APILeave: "leave",
	APIPoll: "poll", APISettle: "settle", APIAdmin: "admin", APIVote: "vote", APILeaderHeartbeat: "leader_heartbeat",
	APIReplicaFetch: "replica_fetch", APISnapshot: "snapshot", APIPeerStats: "peer_stats", APITimeoutNow: "timeout_now",
}

func (a API) String() string {
	if s, ok := apiNames[a]; ok {
		return s
	}
	return fmt.Sprintf("api_%d", uint8(a))
}

// FlagForwarded marks a request relayed by another broker. It is never relayed
// again, so stale leadership information cannot create a forwarding loop.
const FlagForwarded uint8 = 1

// Code is a protocol error code.
type Code uint16

const (
	OK                Code = 0
	CodeInternal      Code = 1
	CodeNotLeader     Code = 2 // retriable: leadership moved
	CodeUnknownTopic  Code = 3
	CodeUnknownMember Code = 4 // rejoin the group
	CodeUnauthorized  Code = 5
	CodeBadRequest    Code = 6
	CodeTopicExists   Code = 7
	CodeTooLarge      Code = 8
	CodeTimeout       Code = 9  // retriable: outcome unknown
	CodeNotReady      Code = 10 // retriable: no quorum or still starting
	CodeOffsetRange   Code = 11
	CodeCorrupt       Code = 12
	CodeForbidden     Code = 13
	CodeConflict      Code = 14
)

// Error is an error that crosses the wire.
type Error struct {
	Code Code
	Msg  string
}

func (e *Error) Error() string { return e.Msg }

// Retriable reports whether the same request may succeed if sent again.
func (e *Error) Retriable() bool {
	return e.Code == CodeNotLeader || e.Code == CodeTimeout || e.Code == CodeNotReady
}

// Errf builds a wire error.
func Errf(c Code, format string, a ...any) *Error { return &Error{c, fmt.Sprintf(format, a...)} }

// CodeOf extracts the code from err, defaulting to CodeInternal.
func CodeOf(err error) Code {
	if err == nil {
		return OK
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return CodeInternal
}

// Request is a decoded request frame.
type Request struct {
	API     API
	Flags   uint8
	Corr    uint32
	Payload []byte
}

// AppendRequest frames a request: u32 length, u8 api, u8 flags, u32 correlation, payload.
func AppendRequest(dst []byte, api API, flags uint8, corr uint32, payload []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(6+len(payload)))
	dst = append(dst, byte(api), flags)
	dst = binary.BigEndian.AppendUint32(dst, corr)
	return append(dst, payload...)
}

// AppendResponse frames a response: u32 length, u32 correlation, u16 code, payload.
func AppendResponse(dst []byte, corr uint32, code Code, payload []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(6+len(payload)))
	dst = binary.BigEndian.AppendUint32(dst, corr)
	dst = binary.BigEndian.AppendUint16(dst, uint16(code))
	return append(dst, payload...)
}

func readFrame(r io.Reader, max int) ([]byte, error) {
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(h[:])
	if n < 6 || int64(n) > int64(max) {
		return nil, fmt.Errorf("invalid frame length %d (limit %d)", n, max)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return b, nil
}

// ReadRequest reads one request frame of at most max bytes.
func ReadRequest(r io.Reader, max int) (Request, error) {
	b, err := readFrame(r, max)
	if err != nil {
		return Request{}, err
	}
	return Request{API(b[0]), b[1], binary.BigEndian.Uint32(b[2:6]), b[6:]}, nil
}

// ReadResponse reads one response frame.
func ReadResponse(r io.Reader) (corr uint32, code Code, payload []byte, err error) {
	b, err := readFrame(r, MaxFrame)
	if err != nil {
		return 0, 0, nil, err
	}
	return binary.BigEndian.Uint32(b[:4]), Code(binary.BigEndian.Uint16(b[4:6])), b[6:], nil
}

// SetFrameLength adjusts the length of a header built with an empty payload so
// the payload can be written separately, without copying it.
func SetFrameLength(hdr []byte, payload int) {
	binary.BigEndian.PutUint32(hdr, uint32(6+payload))
}

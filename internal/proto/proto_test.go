package proto

import (
	"reflect"
	"testing"

	"github.com/Nishan3411/pulsemq/internal/record"
)

func roundTrip[T any](t *testing.T, name string, in *T, enc []byte, dec func([]byte) (*T, error)) {
	t.Helper()
	out, err := dec(enc)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("%s:\n in %+v\nout %+v", name, in, out)
	}
	for n := 0; n < len(enc); n++ { // every strict prefix must be rejected, never panic
		if _, err := dec(enc[:n]); err == nil {
			t.Fatalf("%s: accepted a %d-byte prefix of %d bytes", name, n, len(enc))
		}
	}
}

func TestRoundTrips(t *testing.T) {
	rec := record.Record{Timestamp: 5, Key: []byte("k"), Value: []byte("v"), Headers: []record.Header{{Key: "h", Value: []byte("x")}}}
	at := rec
	at.Offset = 9
	hello := &Hello{1, "c", "t", 2}
	roundTrip(t, "hello", hello, hello.Encode(), DecodeHello)
	md := &Metadata{1, []BrokerInfo{{1, "a:1"}}, []TopicInfo{{"t", 7, []PartitionInfo{{1, []int32{1, 2}}}}}}
	roundTrip(t, "metadata", md, md.Encode(), DecodeMetadata)
	ct := &CreateTopic{"t", 3, 1, -1, 5, 6}
	roundTrip(t, "create", ct, ct.Encode(), DecodeCreateTopic)
	pr := &Produce{"t", -1, AcksQuorum, 1, 2, []record.Record{rec, {Value: []byte{}}}}
	roundTrip(t, "produce", pr, pr.Encode(), DecodeProduce)
	fe := &Fetch{"t", 1, 2, 3, 4}
	roundTrip(t, "fetch", fe, fe.Encode(), DecodeFetch)
	fd := &Fetched{1, 2, 3, []record.Record{at}, []int64{8}}
	roundTrip(t, "fetched", fd, fd.Encode(), DecodeFetched)
	jo := &Join{"g", "c", []string{"a", "b"}, 1, "shared", "latest", 3, 4, 5, 6, 2000}
	roundTrip(t, "join", jo, jo.Encode(), DecodeJoin)
	me := &Membership{"m", 3, 100, []TopicPartition{{"t", 1}}}
	roundTrip(t, "membership", me, me.Encode(), DecodeMembership)
	po := &Poll{"g", "m", 1, 2, 3}
	roundTrip(t, "poll", po, po.Encode(), DecodePoll)
	pd := &Polled{1, []Delivery{{"t", 1, 2, 3, at}}}
	roundTrip(t, "polled", pd, pd.Encode(), DecodePolled)
	se := &Settle{"g", "m", []Settlement{{"t", 1, 2, 3, ActionNack, -1, "why"}}}
	roundTrip(t, "settle", se, se.Encode(), DecodeSettle)
}

func FuzzDecoders(f *testing.F) {
	f.Add([]byte{0, 1, 'x', 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = DecodeHello(b)
		_, _ = DecodeMetadata(b)
		_, _ = DecodeProduce(b)
		_, _ = DecodeFetched(b)
		_, _ = DecodeJoin(b)
		_, _ = DecodePolled(b)
		_, _ = DecodeSettle(b)
		_, _ = DecodeSettled(b)
		_, _ = DecodeAdmin(b)
	})
}

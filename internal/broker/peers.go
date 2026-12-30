package broker

import (
	"context"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/replication"
	"github.com/Nishan3411/pulsemq/internal/rpc"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// peer keeps two connections to another broker: a large replication or produce
// frame on the data connection must not delay votes and heartbeats.
type peer struct {
	id      int32
	control link
	data    link
}

type link struct {
	b       *Broker
	addr    string
	mu      sync.Mutex
	conn    *rpc.Conn
	dialing chan struct{}
	failed  time.Time
}

// get returns a live connection, dialing at most once at a time and at most
// every 100 ms after a failure.
func (l *link) get(ctx context.Context) (*rpc.Conn, error) {
	for {
		l.mu.Lock()
		if l.conn != nil && l.conn.Err() == nil {
			defer l.mu.Unlock()
			return l.conn, nil
		}
		if wait := l.dialing; wait != nil {
			l.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if time.Since(l.failed) < 100*time.Millisecond {
			l.mu.Unlock()
			return nil, errNotReady("broker at %s is unreachable", l.addr)
		}
		done := make(chan struct{})
		l.dialing = done
		l.mu.Unlock()
		dctx, cancel := context.WithTimeout(l.b.ctx, l.b.cfg.ElectionTimeout)
		c, err := rpc.Dial(dctx, l.addr, proto.Hello{ClientID: "broker", Token: l.b.cfg.ClusterToken, Peer: l.b.cfg.ID})
		cancel()
		l.mu.Lock()
		l.dialing = nil
		if err != nil {
			l.failed = time.Now()
		} else {
			l.conn = c
		}
		l.mu.Unlock()
		close(done)
		if err != nil {
			return nil, errNotReady("broker at %s is unreachable: %v", l.addr, err)
		}
		return c, nil
	}
}

func (l *link) call(ctx context.Context, api wire.API, flags uint8, payload []byte) ([]byte, error) {
	c, err := l.get(ctx)
	if err != nil {
		return nil, err
	}
	return c.Call(ctx, api, flags, payload)
}

func (l *link) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn != nil {
		l.conn.Close()
	}
}

// transport implements replication.Transport over TCP.
type transport struct{ b *Broker }

func (t transport) link(id int32, data bool) (*link, error) {
	p := t.b.peers[id]
	if p == nil {
		return nil, badRequest("broker %d is not part of this cluster", id)
	}
	if data {
		return &p.data, nil
	}
	return &p.control, nil
}

func exchange[T any](ctx context.Context, t transport, id int32, data bool, api wire.API, payload []byte, dec func([]byte) (*T, error)) (*T, error) {
	l, err := t.link(id, data)
	if err != nil {
		return nil, err
	}
	b, err := l.call(ctx, api, 0, payload)
	if err != nil {
		return nil, err
	}
	return dec(b)
}

func (t transport) Vote(ctx context.Context, id int32, r *replication.VoteRequest) (*replication.VoteResponse, error) {
	return exchange(ctx, t, id, false, wire.APIVote, r.Encode(), replication.DecodeVoteResponse)
}

func (t transport) Heartbeat(ctx context.Context, id int32, r *replication.HeartbeatRequest) (*replication.HeartbeatResponse, error) {
	return exchange(ctx, t, id, false, wire.APILeaderHeartbeat, r.Encode(), replication.DecodeHeartbeatResponse)
}

func (t transport) Fetch(ctx context.Context, id int32, r *replication.FetchRequest) (*replication.FetchResponse, error) {
	return exchange(ctx, t, id, true, wire.APIReplicaFetch, r.Encode(), replication.DecodeFetchResponse)
}

func (t transport) Snapshot(ctx context.Context, id int32, g replication.GroupID) (*replication.Snapshot, error) {
	var w wire.Writer
	replication.EncodeGroup(&w, g)
	return exchange(ctx, t, id, true, wire.APISnapshot, w.B, replication.DecodeSnapshot)
}

func (t transport) TimeoutNow(ctx context.Context, id int32, g replication.GroupID, epoch uint32) error {
	var w wire.Writer
	replication.EncodeGroup(&w, g)
	w.U32(epoch)
	l, err := t.link(id, false)
	if err != nil {
		return err
	}
	_, err = l.call(ctx, wire.APITimeoutNow, 0, w.B)
	return err
}

// electionPatience is how long a request waits for an election in progress
// before it is answered with a retriable error.
const electionPatience = 2 * time.Second

// route runs local if this broker is the leader, or relays the request to the
// broker that is. A relayed request is never relayed again.
func (b *Broker) route(ctx context.Context, leaderOf func() int32, forwarded bool, api wire.API, payload func() []byte, local func() ([]byte, error)) ([]byte, error) {
	leader := leaderOf()
	for end := time.Now().Add(electionPatience); leader == 0 && !forwarded && time.Now().Before(end); leader = leaderOf() {
		select {
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			return nil, wireErr(ctx.Err())
		}
	}
	switch {
	case leader == b.cfg.ID:
		return local()
	case forwarded:
		return nil, errNotLeader()
	case leader == 0:
		return nil, errNotReady("no leader is elected yet; retry")
	}
	l, err := transport{b}.link(leader, true)
	if err != nil {
		return nil, err
	}
	c, err := l.get(ctx)
	if err != nil {
		return nil, err // nothing was sent
	}
	b.metrics.forwarded.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer whenReplaced(leader, leaderOf, cancel)()
	out, err := c.Call(ctx, api, wire.FlagForwarded, payload())
	return out, unknownOutcome(err)
}

// relayPatience is how long a relayed request may take before the relay starts
// to look whether its leader is still the leader, and how often it looks.
const relayPatience = 250 * time.Millisecond

// whenReplaced calls cancel once another broker leads. A frozen broker keeps its
// connections open and says nothing, so without this a relayed request would
// wait for it although the others have long elected a new leader. Two looks in a
// row must agree, which leaves a leader that hands over properly the time to
// answer for itself. The returned function ends the watch.
func whenReplaced(leader int32, leaderOf func() int32, cancel func()) (stop func()) {
	done := make(chan struct{})
	seen := 0
	var look func()
	look = func() {
		select {
		case <-done:
			return
		default:
		}
		if now := leaderOf(); now != 0 && now != leader {
			seen++
		} else {
			seen = 0
		}
		if seen == 2 {
			cancel()
			return
		}
		time.AfterFunc(relayPatience, look)
	}
	first := time.AfterFunc(relayPatience, look) // most requests are over before this fires
	return func() { first.Stop(); close(done) }
}

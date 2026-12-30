package broker

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net"
	"sync"
	"time"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/replication"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// Roles, in order of increasing privilege.
type role uint8

const (
	roleNone   role = iota
	roleClient      // produce, consume, read metadata
	roleAdmin       // everything a client can do, plus topic and group management
	rolePeer        // another broker
)

func (r role) String() string { return [...]string{"none", "client", "admin", "peer"}[r] }

func tokenEqual(a, b string) bool {
	x, y := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(x[:], y[:]) == 1
}

// authenticate maps a token to a role. Without configured tokens every caller
// is an administrator, which config validation limits to loopback addresses.
func (b *Broker) authenticate(token string) role {
	switch {
	case !b.cfg.authEnabled():
		return roleAdmin
	case b.cfg.AdminToken != "" && tokenEqual(token, b.cfg.AdminToken):
		return roleAdmin
	case b.cfg.ClientToken != "" && tokenEqual(token, b.cfg.ClientToken):
		return roleClient
	}
	return roleNone
}

const maxInFlightPerConn = 512

func (b *Broker) acceptLoop() {
	for {
		c, err := b.listener.Accept()
		if err != nil {
			if b.ctx.Err() != nil {
				return
			}
			b.log.Warn("accept failed", "err", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		b.connMu.Lock()
		full := len(b.conns) >= b.cfg.MaxConnections || b.ctx.Err() != nil
		if !full {
			b.conns[c] = struct{}{}
			b.wg.Add(1)
		}
		b.connMu.Unlock()
		if full {
			b.log.Warn("connection limit reached", "remote", c.RemoteAddr().String())
			c.Close()
			continue
		}
		go func() {
			defer b.wg.Done()
			b.serve(c)
			b.connMu.Lock()
			delete(b.conns, c)
			b.connMu.Unlock()
		}()
	}
}

type session struct {
	b    *Broker
	c    net.Conn
	role role
	peer int32

	wmu     sync.Mutex
	w       *bufio.Writer
	writers int
	cmu     sync.Mutex
}

// reply writes a response. Concurrent replies share a flush.
func (s *session) reply(corr uint32, code wire.Code, payload []byte) {
	s.cmu.Lock()
	s.writers++
	s.cmu.Unlock()
	s.wmu.Lock()
	defer s.wmu.Unlock()
	var hdr [10]byte
	h := wire.AppendResponse(hdr[:0], corr, code, nil)
	wire.SetFrameLength(h, len(payload))
	_ = s.c.SetWriteDeadline(time.Now().Add(30 * time.Second)) // a client that stops reading is dropped
	_, _ = s.w.Write(h)
	_, err := s.w.Write(payload)
	s.cmu.Lock()
	s.writers--
	last := s.writers == 0
	s.cmu.Unlock()
	if last && err == nil {
		err = s.w.Flush()
	}
	if err != nil {
		s.c.Close()
	}
}

func (b *Broker) serve(c net.Conn) {
	defer c.Close()
	ctx, cancel := context.WithCancel(b.ctx)
	defer cancel()
	s := &session{b: b, c: c, w: bufio.NewWriterSize(c, 64<<10)}
	r := bufio.NewReaderSize(c, 64<<10)

	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	first, err := wire.ReadRequest(r, 64<<10) // nothing large before authentication
	if err != nil {
		return
	}
	if err := s.hello(first); err != nil {
		s.reply(first.Corr, wire.CodeOf(err), []byte(err.Error()))
		return
	}
	_ = c.SetReadDeadline(time.Time{})
	b.metrics.connections.Add(1)
	defer b.metrics.connections.Add(-1)

	limit := b.cfg.MaxRequestBytes
	if s.role == rolePeer {
		limit = wire.MaxFrame
	}
	sem := make(chan struct{}, maxInFlightPerConn)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for {
		req, err := wire.ReadRequest(r, limit)
		if err != nil {
			return
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			start := time.Now()
			out, err := b.dispatch(ctx, s, req)
			err = wireErr(err)
			b.metrics.request(req.API, wire.CodeOf(err), time.Since(start))
			if err != nil {
				s.reply(req.Corr, wire.CodeOf(err), []byte(err.Error()))
				return
			}
			s.reply(req.Corr, wire.OK, out)
		}()
	}
}

func (s *session) hello(req wire.Request) error {
	if req.API != wire.APIHello {
		return wire.Errf(wire.CodeUnauthorized, "the first request must be hello")
	}
	h, err := proto.DecodeHello(req.Payload)
	if err != nil {
		return badRequest("malformed hello")
	}
	if h.Version != wire.ProtocolVersion {
		return badRequest("protocol version %d is not supported; this broker speaks version %d", h.Version, wire.ProtocolVersion)
	}
	b := s.b
	if h.Peer != 0 {
		if b.peers[h.Peer] == nil || !tokenEqual(h.Token, b.cfg.ClusterToken) {
			return wire.Errf(wire.CodeUnauthorized, "not a member of this cluster")
		}
		s.role, s.peer = rolePeer, h.Peer
	} else if s.role = b.authenticate(h.Token); s.role == roleNone {
		b.metrics.authFailures.Add(1)
		return wire.Errf(wire.CodeUnauthorized, "invalid token")
	}
	s.reply(req.Corr, wire.OK, (&proto.HelloReply{Broker: b.cfg.ID, Role: s.role.String()}).Encode())
	return nil
}

func need(have, want role) error {
	if have < want {
		return wire.Errf(wire.CodeForbidden, "this operation requires the %s role", want)
	}
	return nil
}

func (b *Broker) dispatch(ctx context.Context, s *session, req wire.Request) ([]byte, error) {
	if req.API >= wire.APIVote {
		if s.role != rolePeer {
			return nil, wire.Errf(wire.CodeForbidden, "broker-only request")
		}
		return b.dispatchPeer(ctx, s, req)
	}
	// Authorisation happened on the first broker; only peers may relay.
	fwd := req.Flags&wire.FlagForwarded != 0
	if fwd && s.role != rolePeer {
		return nil, wire.Errf(wire.CodeForbidden, "only brokers may forward requests")
	}
	raw := func() []byte { return req.Payload }
	malformed := badRequest("malformed %s request", req.API)
	switch req.API {
	case wire.APIMetadata:
		r := wire.NewReader(req.Payload)
		names := r.Strs()
		if r.Err() != nil {
			return nil, malformed
		}
		m, err := b.metadata(ctx, names)
		if err != nil {
			return nil, err
		}
		return m.Encode(), nil

	case wire.APICreateTopic:
		q, err := proto.DecodeCreateTopic(req.Payload)
		if err != nil {
			return nil, malformed
		}
		if err := need(s.role, roleAdmin); err != nil {
			return nil, err
		}
		return nil, b.doCreateTopic(ctx, q, fwd)

	case wire.APIDeleteTopic:
		r := wire.NewReader(req.Payload)
		name := r.Str()
		if r.Err() != nil {
			return nil, malformed
		}
		if err := need(s.role, roleAdmin); err != nil {
			return nil, err
		}
		return nil, b.doDeleteTopic(ctx, name, fwd)

	case wire.APIProduce:
		q, err := proto.DecodeProduce(req.Payload)
		if err != nil {
			return nil, malformed
		}
		ps, err := b.produce(ctx, q, fwd)
		if !fwd && s.role != rolePeer {
			b.noteProducer("tcp", s.c.RemoteAddr().String(), q, err)
		}
		if err != nil {
			return nil, err
		}
		return proto.EncodePlacements(ps), nil

	case wire.APIFetch:
		q, err := proto.DecodeFetch(req.Payload)
		if err != nil {
			return nil, malformed
		}
		f, err := b.fetch(ctx, q, fwd)
		if err != nil {
			return nil, err
		}
		return f.Encode(), nil

	case wire.APIJoin:
		q, err := proto.DecodeJoin(req.Payload)
		if err != nil {
			return nil, malformed
		}
		if err := checkName("group", q.Group); err != nil {
			return nil, err
		}
		return b.onCoordinator(ctx, q.Group, fwd, req.API, raw, func(c *coordinator) ([]byte, error) {
			m, err := c.join(ctx, q)
			if err != nil {
				return nil, err
			}
			return m.Encode(), nil
		})

	case wire.APIHeartbeat, wire.APILeave:
		q, err := proto.DecodeMemberRef(req.Payload)
		if err != nil {
			return nil, malformed
		}
		return b.onCoordinator(ctx, q.Group, fwd, req.API, raw, func(c *coordinator) ([]byte, error) {
			if req.API == wire.APILeave {
				return nil, c.leave(q.Group, q.Member)
			}
			m, err := c.heartbeat(q.Group, q.Member)
			if err != nil {
				return nil, err
			}
			return m.Encode(), nil
		})

	case wire.APIPoll:
		q, err := proto.DecodePoll(req.Payload)
		if err != nil {
			return nil, malformed
		}
		return b.pollGroup(ctx, q, fwd)

	case wire.APISettle:
		q, err := proto.DecodeSettle(req.Payload)
		if err != nil {
			return nil, malformed
		}
		return b.onCoordinator(ctx, q.Group, fwd, req.API, raw, func(c *coordinator) ([]byte, error) {
			res, err := c.settle(ctx, q)
			if err != nil {
				return nil, err
			}
			return res.Encode(), nil
		})

	case wire.APIAdmin:
		q, err := proto.DecodeAdmin(req.Payload)
		if err != nil {
			return nil, malformed
		}
		return b.admin(ctx, s.role, q.Op, q.Body, fwd)
	}
	return nil, badRequest("unknown request type %d", uint8(req.API))
}

func (b *Broker) dispatchPeer(ctx context.Context, s *session, req wire.Request) ([]byte, error) {
	switch req.API {
	case wire.APIVote:
		q, err := replication.DecodeVoteRequest(req.Payload)
		if err != nil || q.Candidate != s.peer {
			return nil, badRequest("malformed vote request")
		}
		r, err := b.node.HandleVote(q)
		if err != nil {
			return nil, errNotReady("%v", err)
		}
		return r.Encode(), nil
	case wire.APILeaderHeartbeat:
		q, err := replication.DecodeHeartbeatRequest(req.Payload)
		if err != nil || q.From != s.peer {
			return nil, badRequest("malformed heartbeat")
		}
		return b.node.HandleHeartbeat(q).Encode(), nil
	case wire.APIReplicaFetch:
		q, err := replication.DecodeFetchRequest(req.Payload)
		if err != nil || q.From != s.peer {
			return nil, badRequest("malformed fetch")
		}
		return b.node.HandleFetch(ctx, q).Encode(), nil
	case wire.APISnapshot:
		r := wire.NewReader(req.Payload)
		g := replication.DecodeGroup(r)
		if r.Err() != nil {
			return nil, badRequest("malformed snapshot request")
		}
		snap, err := b.node.HandleSnapshot(g)
		if err != nil {
			return nil, errNotReady("%v", err)
		}
		return snap.Encode(), nil
	case wire.APITimeoutNow:
		r := wire.NewReader(req.Payload)
		g, epoch := replication.DecodeGroup(r), r.U32()
		if r.Err() != nil {
			return nil, badRequest("malformed transfer request")
		}
		if err := b.node.HandleTimeoutNow(g, epoch); err != nil {
			return nil, errNotReady("%v", err)
		}
		return nil, nil
	case wire.APIPeerStats:
		return b.localStatsJSON()
	}
	return nil, badRequest("unknown broker request %d", uint8(req.API))
}

package broker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Nishan3411/pulsemq/internal/proto"
	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/webui"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// MessageJSON is a record in the HTTP API. Keys and values that are not valid
// UTF-8 are base64-encoded and flagged.
type MessageJSON struct {
	Partition   int32             `json:"partition"`
	Offset      int64             `json:"offset"`
	Timestamp   int64             `json:"timestamp"`
	Key         *string           `json:"key"`
	Value       string            `json:"value"`
	Headers     map[string]string `json:"headers,omitempty"`
	KeyBase64   bool              `json:"keyBase64,omitempty"`
	ValueBase64 bool              `json:"valueBase64,omitempty"`
}

func text(b []byte) (string, bool) {
	if utf8.Valid(b) {
		return string(b), false
	}
	return base64.StdEncoding.EncodeToString(b), true
}

func messageJSON(r *record.Record, partition int32) MessageJSON {
	m := MessageJSON{Partition: partition, Offset: r.Offset, Timestamp: r.Timestamp}
	if r.Key != nil {
		k, enc := text(r.Key)
		m.Key, m.KeyBase64 = &k, enc
	}
	m.Value, m.ValueBase64 = text(r.Value)
	for _, h := range r.Headers {
		if m.Headers == nil {
			m.Headers = map[string]string{}
		}
		m.Headers[h.Key], _ = text(h.Value)
	}
	return m
}

type inputMessage struct {
	Key         *string           `json:"key"`
	Value       string            `json:"value"`
	Headers     map[string]string `json:"headers"`
	KeyBase64   bool              `json:"keyBase64"`
	ValueBase64 bool              `json:"valueBase64"`
}

func (m *inputMessage) record() (record.Record, error) {
	var r record.Record
	dec := func(s string, b64 bool) ([]byte, error) {
		if !b64 {
			return []byte(s), nil
		}
		return base64.StdEncoding.DecodeString(s)
	}
	var err error
	if m.Key != nil {
		if r.Key, err = dec(*m.Key, m.KeyBase64); err != nil {
			return r, badRequest("key: %v", err)
		}
	}
	if r.Value, err = dec(m.Value, m.ValueBase64); err != nil {
		return r, badRequest("value: %v", err)
	}
	for k, v := range m.Headers {
		r.Headers = append(r.Headers, record.Header{Key: k, Value: []byte(v)})
	}
	return r, nil
}

func httpStatus(c wire.Code) int {
	switch c {
	case wire.CodeUnknownTopic:
		return http.StatusNotFound
	case wire.CodeUnknownMember, wire.CodeTopicExists, wire.CodeConflict:
		return http.StatusConflict
	case wire.CodeUnauthorized:
		return http.StatusUnauthorized
	case wire.CodeForbidden:
		return http.StatusForbidden
	case wire.CodeBadRequest, wire.CodeOffsetRange:
		return http.StatusBadRequest
	case wire.CodeTooLarge:
		return http.StatusRequestEntityTooLarge
	case wire.CodeTimeout:
		return http.StatusGatewayTimeout
	case wire.CodeNotReady, wire.CodeNotLeader:
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

type apiHandler func(r *http.Request, body []byte) (any, error)

func (b *Broker) httpHandler() http.Handler {
	mux := http.NewServeMux()
	api := func(pattern string, min role, h apiHandler) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			out, err := b.httpCall(w, r, min, h)
			if err != nil {
				err = wireErr(err)
				code := wire.CodeOf(err)
				writeJSON(w, httpStatus(code), map[string]any{"error": err.Error(), "code": code, "retriable": wireRetriable(err)})
				return
			}
			writeJSON(w, http.StatusOK, out)
		})
	}
	decode := func(body []byte, v any) error {
		if err := json.Unmarshal(body, v); err != nil {
			return badRequest("malformed JSON body: %v", err)
		}
		return nil
	}
	admin := func(op string, min role, build func(r *http.Request, body []byte) (any, error)) apiHandler {
		return func(r *http.Request, body []byte) (any, error) {
			q, err := build(r, body)
			if err != nil {
				return nil, err
			}
			raw, err := json.Marshal(q)
			if err != nil {
				return nil, err
			}
			out, err := b.admin(r.Context(), min, op, raw, false)
			return json.RawMessage(out), err
		}
	}

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "broker": b.cfg.ID})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if l := b.metaFSM.r.LeaderID(); l != 0 {
			writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "controller": l})
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "no controller elected"})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		if b.httpRole(r) < roleClient {
			http.Error(w, "a bearer token is required", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_ = b.metrics.write(w)
	})

	api("GET /api/session", roleNone, func(r *http.Request, _ []byte) (any, error) {
		return map[string]any{"authRequired": b.cfg.authEnabled(), "role": b.httpRole(r).String(), "broker": b.cfg.ID}, nil
	})
	api("GET /api/cluster", roleClient, func(r *http.Request, _ []byte) (any, error) { return b.view(r.Context()) })
	api("GET /api/brokers", roleClient, func(r *http.Request, _ []byte) (any, error) {
		return map[string]any{"brokers": b.details(r.Context())}, nil
	})
	api("GET /api/topics/{topic}/partitions/{partition}", roleClient, func(r *http.Request, _ []byte) (any, error) {
		p, err := partitionParam(r.PathValue("partition"))
		if err != nil {
			return nil, err
		}
		return b.partitionDetail(r.Context(), proto.TopicPartition{Topic: r.PathValue("topic"), Partition: p})
	})
	api("GET /api/groups/{group}/window", roleClient, admin("group.window", roleClient, func(r *http.Request, _ []byte) (any, error) {
		p, err := partitionParam(r.URL.Query().Get("partition"))
		if err != nil {
			return nil, err
		}
		limit, err := intParam(r, "limit", 200)
		return windowRequest{Group: r.PathValue("group"), Topic: r.URL.Query().Get("topic"), Partition: p, Limit: int(limit)}, err
	}))
	api("POST /api/topics", roleAdmin, func(r *http.Request, body []byte) (any, error) {
		var q struct {
			Name              string `json:"name"`
			Partitions        int32  `json:"partitions"`
			ReplicationFactor int32  `json:"replicationFactor"`
			RetentionMs       int64  `json:"retentionMs"`
			RetentionBytes    int64  `json:"retentionBytes"`
			SegmentBytes      int64  `json:"segmentBytes"`
		}
		if err := decode(body, &q); err != nil {
			return nil, err
		}
		c := proto.CreateTopic(q)
		if err := b.doCreateTopic(r.Context(), &c, false); err != nil {
			return nil, err
		}
		return map[string]string{"created": q.Name}, nil
	})
	api("DELETE /api/topics/{topic}", roleAdmin, func(r *http.Request, _ []byte) (any, error) {
		name := r.PathValue("topic")
		return map[string]string{"deleted": name}, b.doDeleteTopic(r.Context(), name, false)
	})
	api("POST /api/topics/{topic}/messages", roleClient, func(r *http.Request, body []byte) (any, error) {
		q := struct {
			Messages  []inputMessage `json:"messages"`
			Partition *int32         `json:"partition"`
			Acks      string         `json:"acks"`
		}{}
		if err := decode(body, &q); err != nil {
			return nil, err
		}
		p := &proto.Produce{Topic: r.PathValue("topic"), Partition: proto.AnyPartition, Acks: proto.AcksQuorum}
		switch q.Acks {
		case "", "quorum":
		case "leader":
			p.Acks = proto.AcksLeader
		default:
			return nil, badRequest("acks must be \"quorum\" or \"leader\"")
		}
		if q.Partition != nil {
			p.Partition = *q.Partition
		}
		for i := range q.Messages {
			rec, err := q.Messages[i].record()
			if err != nil {
				return nil, err
			}
			p.Records = append(p.Records, rec)
		}
		ps, err := b.produce(r.Context(), p, false)
		host, _, _ := net.SplitHostPort(r.RemoteAddr) // every request may come from another port
		b.noteProducer("http", host, p, err)
		if err != nil {
			return nil, err
		}
		type stored struct {
			Partition int32 `json:"partition"`
			Offset    int64 `json:"offset"`
		}
		out := make([]stored, len(ps))
		for i, x := range ps {
			out[i] = stored(x)
		}
		return map[string]any{"stored": out}, nil
	})
	api("GET /api/topics/{topic}/messages", roleClient, func(r *http.Request, _ []byte) (any, error) {
		part, err := intParam(r, "partition", 0)
		if err != nil {
			return nil, err
		}
		off, err := intParam(r, "offset", 0)
		if err != nil {
			return nil, err
		}
		limit, err := intParam(r, "limit", 50)
		if err != nil {
			return nil, err
		}
		limit = min(max(limit, 1), 500)
		t, err := b.topicOrErr(r.PathValue("topic"))
		if err != nil {
			return nil, err
		}
		q := &proto.Fetch{Topic: t.Name, Partition: int32(part), Offset: off, MaxBytes: 1 << 20, TopicID: t.ID}
		if r.URL.Query().Get("tail") == "true" { // the last records of the partition
			end, err := b.resolveOffset(r.Context(), t, q.Partition, "latest", 0)
			if err != nil {
				return nil, err
			}
			q.Offset = max(0, end-limit)
		}
		if at, err := intParam(r, "time", 0); err != nil {
			return nil, err
		} else if at > 0 { // the first record stored at that time or later
			if q.Offset, err = b.resolveOffset(r.Context(), t, q.Partition, "time", at); err != nil {
				return nil, err
			}
		}
		msgs := []MessageJSON{}
		var f *proto.Fetched
		for int64(len(msgs)) < limit {
			if f, err = b.fetch(r.Context(), q, false); err != nil {
				return nil, err
			}
			for i := range f.Records {
				if int64(len(msgs)) == limit {
					break
				}
				msgs = append(msgs, messageJSON(&f.Records[i], q.Partition))
				q.Offset = f.Records[i].Offset + 1
			}
			if int64(len(msgs)) < limit {
				if f.Next == q.Offset && len(f.Records) == 0 {
					break
				}
				q.Offset = f.Next
			}
		}
		return map[string]any{"messages": msgs, "next": q.Offset, "start": f.Start, "end": f.HW}, nil
	})

	// Consuming over HTTP, for tools and languages without an SDK.
	coord := func(group string, r *http.Request, a wire.API, payload []byte) ([]byte, error) {
		req := wire.Request{API: a, Payload: payload}
		return b.dispatch(r.Context(), &session{b: b, role: roleClient}, req)
	}
	api("POST /api/groups/{group}/members", roleClient, func(r *http.Request, body []byte) (any, error) {
		var q struct {
			ClientID         string   `json:"clientId"`
			Topics           []string `json:"topics"`
			SessionTimeoutMs uint32   `json:"sessionTimeoutMs"`
			Mode             string   `json:"mode"`
			Start            string   `json:"start"`
			MaxAttempts      int32    `json:"maxAttempts"`
			AckTimeoutMs     int64    `json:"ackTimeoutMs"`
			BackoffInitialMs int64    `json:"backoffInitialMs"`
			BackoffMaxMs     int64    `json:"backoffMaxMs"`
			BackoffFactor    float64  `json:"backoffFactor"`
		}
		if err := decode(body, &q); err != nil {
			return nil, err
		}
		j := &proto.Join{Group: r.PathValue("group"), ClientID: q.ClientID, Topics: q.Topics, SessionTimeoutMs: q.SessionTimeoutMs, Mode: q.Mode, Start: q.Start,
			MaxAttempts: q.MaxAttempts, AckTimeoutMs: q.AckTimeoutMs, BackoffInitialMs: q.BackoffInitialMs, BackoffMaxMs: q.BackoffMaxMs, BackoffPermille: uint32(min(max(q.BackoffFactor, 0), 1000) * 1000)}
		raw, err := coord(j.Group, r, wire.APIJoin, j.Encode())
		if err != nil {
			return nil, err
		}
		return proto.DecodeMembership(raw)
	})
	api("DELETE /api/groups/{group}/members/{member}", roleClient, func(r *http.Request, _ []byte) (any, error) {
		_, err := coord(r.PathValue("group"), r, wire.APILeave, (&proto.MemberRef{Group: r.PathValue("group"), Member: r.PathValue("member")}).Encode())
		return struct{}{}, err
	})
	api("POST /api/groups/{group}/members/{member}/heartbeat", roleClient, func(r *http.Request, _ []byte) (any, error) {
		raw, err := coord(r.PathValue("group"), r, wire.APIHeartbeat, (&proto.MemberRef{Group: r.PathValue("group"), Member: r.PathValue("member")}).Encode())
		if err != nil {
			return nil, err
		}
		return proto.DecodeMembership(raw)
	})
	type tagged struct {
		Topic   string `json:"topic"`
		Tag     string `json:"tag"` // a string: JavaScript numbers cannot hold 64 bits
		Attempt uint32 `json:"attempt"`
		MessageJSON
	}
	api("POST /api/groups/{group}/members/{member}/poll", roleClient, func(r *http.Request, body []byte) (any, error) {
		q := struct {
			Max    int32  `json:"max"`
			WaitMs uint32 `json:"waitMs"`
		}{Max: 10}
		if len(body) > 0 {
			if err := decode(body, &q); err != nil {
				return nil, err
			}
		}
		raw, err := coord(r.PathValue("group"), r, wire.APIPoll, (&proto.Poll{Group: r.PathValue("group"), Member: r.PathValue("member"), Max: q.Max, MaxBytes: 4 << 20, WaitMs: q.WaitMs}).Encode())
		if err != nil {
			return nil, err
		}
		p, err := proto.DecodePolled(raw)
		if err != nil {
			return nil, err
		}
		out := make([]tagged, len(p.Deliveries))
		for i := range p.Deliveries {
			d := &p.Deliveries[i]
			out[i] = tagged{d.Topic, strconv.FormatUint(d.Tag, 10), d.Attempt, messageJSON(&d.Record, d.Partition)}
		}
		return map[string]any{"generation": p.Generation, "deliveries": out}, nil
	})
	api("POST /api/groups/{group}/members/{member}/settle", roleClient, func(r *http.Request, body []byte) (any, error) {
		var q struct {
			Items []struct {
				Topic     string `json:"topic"`
				Partition int32  `json:"partition"`
				Offset    int64  `json:"offset"`
				Tag       string `json:"tag"`
				Action    string `json:"action"`
				DelayMs   *int64 `json:"delayMs"`
				Reason    string `json:"reason"`
			} `json:"items"`
		}
		if err := decode(body, &q); err != nil {
			return nil, err
		}
		s := &proto.Settle{Group: r.PathValue("group"), Member: r.PathValue("member")}
		actions := map[string]uint8{"ack": proto.ActionAck, "nack": proto.ActionNack, "reject": proto.ActionReject, "extend": proto.ActionExtend}
		for _, it := range q.Items {
			tag, err := strconv.ParseUint(it.Tag, 10, 64)
			if err != nil || actions[it.Action] == 0 {
				return nil, badRequest("each item needs a tag and an action (ack, nack, reject or extend)")
			}
			delay := int64(-1)
			if it.DelayMs != nil {
				delay = *it.DelayMs
			}
			s.Items = append(s.Items, proto.Settlement{Topic: it.Topic, Partition: it.Partition, Offset: it.Offset, Tag: tag, Action: actions[it.Action], DelayMs: delay, Reason: it.Reason})
		}
		raw, err := coord(s.Group, r, wire.APISettle, s.Encode())
		if err != nil {
			return nil, err
		}
		res, err := proto.DecodeSettled(raw)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": res.OK}, nil
	})

	api("POST /api/groups/{group}/reset", roleAdmin, admin("group.reset", roleAdmin, func(r *http.Request, body []byte) (any, error) {
		var q ResetRequest
		if err := decode(body, &q); err != nil {
			return nil, err
		}
		q.Group = r.PathValue("group")
		return q, nil
	}))
	api("DELETE /api/groups/{group}", roleAdmin, admin("group.delete", roleAdmin, func(r *http.Request, _ []byte) (any, error) {
		return map[string]string{"group": r.PathValue("group")}, nil
	}))
	api("GET /api/dlq/{topic}", roleClient, admin("dlq.list", roleClient, func(r *http.Request, _ []byte) (any, error) {
		from, err := intParam(r, "from", 0)
		if err != nil {
			return nil, err
		}
		limit, err := intParam(r, "limit", 50)
		return DLQRequest{Topic: r.PathValue("topic"), From: from, Limit: int(limit)}, err
	}))
	for _, op := range []string{"redrive", "discard"} {
		api("POST /api/dlq/{topic}/"+op, roleAdmin, admin("dlq."+op, roleAdmin, func(r *http.Request, body []byte) (any, error) {
			var q DLQRequest
			if err := decode(body, &q); err != nil {
				return nil, err
			}
			q.Topic = r.PathValue("topic")
			return q, nil
		}))
	}
	api("POST /api/leaders/balance", roleAdmin, admin("leaders.balance", roleAdmin, func(*http.Request, []byte) (any, error) { return struct{}{}, nil }))
	api("/api/", roleNone, func(*http.Request, []byte) (any, error) {
		return nil, wire.Errf(wire.CodeUnknownTopic, "no such API endpoint")
	})
	mux.Handle("/", webui.Handler())
	return b.protect(mux)
}

func intParam(r *http.Request, name string, def int64) (int64, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, badRequest("%s must be a non-negative number", name)
	}
	return n, nil
}

func (b *Broker) httpRole(r *http.Request) role {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return b.authenticate(token)
}

func (b *Broker) httpCall(_ http.ResponseWriter, r *http.Request, min role, h apiHandler) (any, error) {
	if min > roleNone {
		have := b.httpRole(r)
		if have == roleNone {
			b.metrics.authFailures.Add(1)
			return nil, wire.Errf(wire.CodeUnauthorized, "a valid bearer token is required")
		}
		if err := need(have, min); err != nil {
			return nil, err
		}
	}
	var body []byte
	if r.Method == http.MethodPost {
		// Browsers cannot send this content type across origins without a CORS
		// preflight, which this server never grants. That keeps other websites
		// from driving a broker on localhost.
		if ct, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";"); r.ContentLength != 0 && ct != "application/json" {
			return nil, badRequest("the Content-Type must be application/json")
		} else if r.ContentLength == 0 && r.Header.Get("Origin") != "" && ct != "application/json" {
			return nil, badRequest("the Content-Type must be application/json")
		}
		var err error
		if body, err = io.ReadAll(io.LimitReader(r.Body, int64(b.cfg.MaxRequestBytes)+1)); err != nil {
			return nil, badRequest("cannot read the request body")
		}
		if len(body) > b.cfg.MaxRequestBytes {
			return nil, wire.Errf(wire.CodeTooLarge, "the request body exceeds %d bytes", b.cfg.MaxRequestBytes)
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()
	return h(r.WithContext(ctx), body)
}

// protect adds security headers and, on loopback, rejects foreign Host headers
// so that a DNS-rebinding page cannot reach the API.
func (b *Broker) protect(next http.Handler) http.Handler {
	local := loopback(b.cfg.HTTP)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if local {
			host := r.Host
			if h, _, err := net.SplitHostPort(host); err == nil {
				host = h
			}
			if ip := net.ParseIP(strings.Trim(host, "[]")); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
				http.Error(w, "unexpected Host header", http.StatusMisdirectedRequest)
				return
			}
		}
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		status, b = http.StatusInternalServerError, []byte(fmt.Sprintf(`{"error":%q}`, err.Error()))
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n'))
}

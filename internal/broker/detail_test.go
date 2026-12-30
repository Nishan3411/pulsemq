package broker_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Nishan3411/pulsemq/client"
	"github.com/Nishan3411/pulsemq/internal/broker"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

func get(t testing.TB, url, token string, into any) (int, string) {
	t.Helper()
	req, _ := http.NewRequest("GET", url, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	ok(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	ok(t, err)
	if into != nil && resp.StatusCode == 200 {
		ok(t, json.Unmarshal(raw, into))
	}
	return resp.StatusCode, string(raw)
}

type window struct {
	Active          bool
	Committed, Next int64
	Total           int
	Counts          map[string]int
	Items           []struct {
		Offset, Until         int64
		State, Member, Reason string
		Failures              int
		Key                   *string
	}
}

// The window follows a message through every state, whichever broker is asked.
func TestWindowViewShowsEveryState(t *testing.T) {
	const js = "application/json"
	c := start(t, 3, nil)
	url := func(i int) string { return "http://" + c.brokers[i%3].HTTPAddr() }
	post(t, url(0)+"/api/topics", map[string]any{"name": "jobs", "partitions": 1}, js)
	var msgs []map[string]any
	for i := range 6 {
		msgs = append(msgs, map[string]any{"key": fmt.Sprint("k", i), "value": "v"})
	}
	post(t, url(0)+"/api/topics/jobs/messages", map[string]any{"messages": msgs}, js)
	_, m := post(t, url(1)+"/api/groups/workers/members", map[string]any{"topics": []string{"jobs"}, "mode": "shared", "maxAttempts": 2, "backoffInitialMs": 60000}, js)
	base := url(1) + "/api/groups/workers/members/" + m["member"].(string)
	var got []map[string]any
	for len(got) < 4 {
		_, out := post(t, base+"/poll", map[string]any{"max": 4 - len(got), "waitMs": 3000}, js)
		for _, d := range out["deliveries"].([]any) {
			got = append(got, d.(map[string]any))
		}
	}
	settle := func(i int, action string) {
		d := got[i]
		post(t, base+"/settle", map[string]any{"items": []map[string]any{{"topic": "jobs", "partition": 0, "offset": d["offset"], "tag": d["tag"], "action": action, "reason": "no paper"}}}, js)
	}
	settle(1, "ack") // above a gap, so the position cannot move past it yet
	settle(2, "nack")
	for i := range 3 {
		var w window
		if st, raw := get(t, url(i)+"/api/groups/workers/window?topic=jobs&partition=0", "", &w); st != 200 {
			t.Fatal(st, raw)
		}
		var states []string
		for _, it := range w.Items {
			states = append(states, it.State)
		}
		if want := "[in-flight done retrying in-flight ready ready]"; fmt.Sprint(states) != want || !w.Active || w.Total != 6 || w.Committed != w.Items[0].Offset {
			t.Fatalf("broker %d: %v, want %s (%+v)", i+1, states, want, w)
		}
		if r := w.Items[2]; r.Failures != 1 || r.Reason != "no paper" || r.Until < time.Now().UnixMilli() || *r.Key != "k2" {
			t.Fatalf("retrying item: %+v", r)
		}
		if w.Items[0].Member != m["member"] || w.Counts["ready"] != 2 {
			t.Fatalf("%+v", w)
		}
	}
	req, _ := http.NewRequest("DELETE", base, nil)
	resp, err := http.DefaultClient.Do(req)
	ok(t, err)
	resp.Body.Close()
	eventually(t, "the saved position is shown once nobody is connected", func() bool {
		var w window
		st, _ := get(t, url(2)+"/api/groups/workers/window?topic=jobs&partition=0", "", &w)
		return st == 200 && !w.Active && len(w.Items) > 0 && w.Items[len(w.Items)-1].Reason == "no paper"
	})
	if st, _ := get(t, url(0)+"/api/groups/nobody/window?topic=jobs&partition=0", "", nil); st != 404 {
		t.Fatalf("unknown group: %d", st)
	}
	if st, _ := get(t, url(0)+"/api/groups/workers/window?topic=jobs&partition=9", "", nil); st != 400 {
		t.Fatalf("unknown partition: %d", st)
	}
}

func TestPartitionViewShowsSegmentsOfEveryReplica(t *testing.T) {
	c := start(t, 3, nil)
	cl := c.client("")
	ok(t, cl.CreateTopic(ctxT(t), client.TopicConfig{Name: "big", Partitions: 1, SegmentBytes: 1 << 20}))
	p := cl.NewProducer(client.ProducerConfig{})
	for range 600 {
		ok(t, p.Send("big", client.Record{Key: []byte("k"), Value: make([]byte, 5000)}, nil))
	}
	p.Close()
	var v struct {
		Replicas []struct {
			Broker   int32
			Role     string
			End      int64
			Segments []struct {
				Base, Next, Bytes int64
				Active            bool
			}
			Epochs []struct{ Epoch, Start int64 }
		}
	}
	eventually(t, "all replicas hold the same segments", func() bool {
		if st, raw := get(t, "http://"+c.brokers[1].HTTPAddr()+"/api/topics/big/partitions/0", "", &v); st != 200 {
			t.Fatal(st, raw)
		}
		a := v.Replicas[0]
		for _, r := range v.Replicas {
			if len(r.Segments) < 3 || fmt.Sprint(r.Segments) != fmt.Sprint(a.Segments) || fmt.Sprint(r.Epochs) != fmt.Sprint(a.Epochs) {
				return false
			}
		}
		return true
	})
	s := v.Replicas[0].Segments
	for i := range s[1:] {
		if s[i].Next != s[i+1].Base || s[i].Active {
			t.Fatalf("segments do not join: %+v", s)
		}
	}
	if !s[len(s)-1].Active || s[len(s)-1].Next != v.Replicas[0].End || v.Replicas[0].Epochs[0].Start != 0 {
		t.Fatalf("%+v", v.Replicas[0])
	}
	c.stop(2)
	eventually(t, "a stopped broker is reported as offline", func() bool {
		get(t, "http://"+c.brokers[0].HTTPAddr()+"/api/topics/big/partitions/0", "", &v)
		return v.Replicas[2].Broker != 3 || v.Replicas[2].Role == "offline" && len(v.Replicas[2].Segments) == 0
	})
}

func TestBrokerDetailCountsProducersOnceAndHidesTokens(t *testing.T) {
	c := start(t, 3, func(c *broker.Config) {
		c.AdminToken, c.ClientToken, c.ClusterToken = "adm-secret", "cli-secret", "clu-secret"
	})
	adm := c.client("adm-secret")
	ok(t, adm.CreateTopic(ctxT(t), client.TopicConfig{Name: "t", Partitions: 3}))
	produceN(t, c.client("cli-secret", 0), "t", 90, 9)
	url := "http://" + c.brokers[2].HTTPAddr()
	if st, _ := get(t, url+"/api/brokers", "", nil); st != 401 {
		t.Fatalf("without a token: %d", st)
	}
	var v struct {
		Brokers []struct {
			ID        int
			Up        bool
			Config    struct{ Fsync string }
			Producers []broker.ProducerView
			Requests  []broker.RequestStat
		}
	}
	st, raw := get(t, url+"/api/brokers", "cli-secret", &v)
	if st != 200 || len(v.Brokers) != 3 {
		t.Fatal(st, raw)
	}
	if strings.Contains(raw, "-secret") {
		t.Fatalf("a token leaked: %s", raw)
	}
	sum, asked := int64(0), uint64(0)
	for _, b := range v.Brokers {
		if !b.Up || b.Config.Fsync != "interval" {
			t.Fatalf("%+v", b)
		}
		for _, p := range b.Producers {
			sum += p.Topics["t"]
		}
		for _, r := range b.Requests {
			if r.API == wire.APIProduce.String() {
				asked += r.Count
			}
		}
	}
	if sum != 90 || asked == 0 {
		t.Fatalf("counted %d messages, want 90 (%s)", sum, raw)
	}
	for _, op := range []string{"broker.detail", "partition.replica"} {
		if err := adm.Admin(ctxT(t), op, struct{}{}, nil); wire.CodeOf(err) != wire.CodeForbidden {
			t.Errorf("an administrator may run %s: %v", op, err)
		}
	}
}

func TestMessagesFromAPointInTime(t *testing.T) {
	const js = "application/json"
	c := start(t, 1, nil)
	url := "http://" + c.brokers[0].HTTPAddr() + "/api/topics"
	post(t, url, map[string]any{"name": "t", "partitions": 1}, js)
	send := func(v string) {
		post(t, url+"/t/messages", map[string]any{"messages": []map[string]any{{"value": v}}}, js)
	}
	send("before")
	time.Sleep(20 * time.Millisecond)
	at := time.Now().UnixMilli()
	send("after")
	var v struct{ Messages []struct{ Value string } }
	if st, raw := get(t, fmt.Sprintf("%s/t/messages?partition=0&time=%d", url, at), "", &v); st != 200 || len(v.Messages) != 1 || v.Messages[0].Value != "after" {
		t.Fatal(st, raw)
	}
}

package broker_test

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Nishan3411/pulsemq/client"
)

// A topic that is deleted and created again under its name is a new topic. For
// some milliseconds the brokers disagree about which of the two the name means.
// Whatever they do in that time, a new group must read exactly what was
// published after the creation: nothing old, and nothing may be missing.
func TestRecreatedTopicIsANewTopic(t *testing.T) {
	c := start(t, 3, nil)
	clients := []*client.Client{c.client("", 0), c.client("", 1), c.client("", 2)}
	ctx := ctxT(t)
	const lanes, rounds, old, fresh = 6, 12, 60, 12
	var wg sync.WaitGroup
	for lane := range lanes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			topic := fmt.Sprintf("again-%d", lane)
			for round := range rounds {
				// Each step goes through another broker.
				via := func(i int) *client.Client { return clients[(lane+round+i)%3] }
				if err := via(0).CreateTopic(ctx, client.TopicConfig{Name: topic, Partitions: 3}); err != nil {
					t.Errorf("round %d: create: %v", round, err)
					return
				}
				// Every second round fills the topic, so that the next one could read too far.
				n := old
				if round%2 == 1 {
					n = fresh
				}
				p := via(1).NewProducer(client.ProducerConfig{})
				want := map[string]bool{}
				for i := range n {
					v := fmt.Sprintf("%d/%d", round, i)
					want[v] = true
					if err := p.Send(topic, client.Record{Key: []byte(fmt.Sprint(i)), Value: []byte(v)}, func(_ client.Placement, err error) {
						if err != nil {
							t.Errorf("round %d: publish: %v", round, err)
						}
					}); err != nil {
						t.Errorf("round %d: publish: %v", round, err)
					}
				}
				s, err := via(2).NewConsumer(ctx, client.ConsumerConfig{Group: topic + "-group", Topics: []string{topic}})
				if err != nil {
					t.Errorf("round %d: join: %v", round, err)
					return
				}
				p.Close()
				for end := time.Now().Add(10 * time.Second); len(want) > 0 && time.Now().Before(end); {
					ms, err := s.Poll(ctx, 100, 200*time.Millisecond)
					if err != nil {
						t.Errorf("round %d: poll: %v", round, err)
						return
					}
					for _, m := range ms {
						if v := string(m.Value); !strings.HasPrefix(v, fmt.Sprintf("%d/", round)) {
							t.Errorf("round %d: read %q, a message of the deleted topic", round, v)
						} else {
							delete(want, v)
						}
					}
					if err := s.Ack(ctx, ms...); err != nil {
						t.Errorf("round %d: ack: %v", round, err)
					}
				}
				if len(want) > 0 {
					t.Errorf("round %d: %d of %d messages never arrived", round, len(want), n)
				}
				s.Close()
				if err := via(0).Admin(ctx, "group.delete", map[string]string{"group": topic + "-group"}, nil); err != nil {
					t.Errorf("round %d: delete the group: %v", round, err)
				}
				if err := via(1).DeleteTopic(ctx, topic); err != nil {
					t.Errorf("round %d: delete: %v", round, err)
				}
				if t.Failed() {
					return
				}
			}
		}()
	}
	wg.Wait()
}

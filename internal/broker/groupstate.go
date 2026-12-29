package broker

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/Nishan3411/pulsemq/internal/delivery"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

// savedPosition is a group's durable progress on one partition.
type savedPosition struct {
	Topic     string            `json:"topic"`
	TopicID   uint64            `json:"topicId"`
	Partition int32             `json:"partition"`
	Pos       delivery.Position `json:"pos"`
}

func (p *savedPosition) key() string { return posKey(p.Topic, p.Partition) }

func posKey(topic string, partition int32) string { return fmt.Sprintf("%s/%d", topic, partition) }

type savedGroup struct {
	Config    delivery.Config           `json:"config"`
	Positions map[string]*savedPosition `json:"positions"`
}

type groupCmd struct {
	Op     string           `json:"op"` // config, position, delete, forget
	Group  string           `json:"group"`
	Config *delivery.Config `json:"config,omitempty"`
	Pos    *savedPosition   `json:"pos,omitempty"`
	Key    string           `json:"key,omitempty"`
}

// groupSM holds the durable state of the consumer groups of one shard:
// policies and positions. Membership is deliberately not here; it is rebuilt
// from the consumers themselves after a failover.
type groupSM struct {
	mu     sync.RWMutex
	groups map[string]*savedGroup
}

func newGroupSM() *groupSM { return &groupSM{groups: map[string]*savedGroup{}} }

func (s *groupSM) Apply(_ int64, cmd []byte) any {
	var c groupCmd
	if err := json.Unmarshal(cmd, &c); err != nil {
		return wire.Errf(wire.CodeInternal, "undecodable group command: %v", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.groups[c.Group]
	switch c.Op {
	case "delete":
		delete(s.groups, c.Group)
		return nil
	case "forget":
		if g != nil {
			delete(g.Positions, c.Key)
		}
		return nil
	}
	if g == nil {
		g = &savedGroup{Config: delivery.DefaultConfig(), Positions: map[string]*savedPosition{}}
		s.groups[c.Group] = g
	}
	switch {
	case c.Op == "config" && c.Config != nil:
		g.Config = *c.Config
	case c.Op == "position" && c.Pos != nil:
		g.Positions[c.Pos.key()] = c.Pos // replaced as a whole, never modified in place
	}
	return nil
}

func (s *groupSM) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.groups)
}

func (s *groupSM) Restore(b []byte) error {
	groups := map[string]*savedGroup{}
	if err := json.Unmarshal(b, &groups); err != nil {
		return err
	}
	for _, g := range groups {
		if g.Positions == nil {
			g.Positions = map[string]*savedPosition{}
		}
	}
	s.mu.Lock()
	s.groups = groups
	s.mu.Unlock()
	return nil
}

// get returns a copy that the caller may keep.
func (s *groupSM) get(name string) (savedGroup, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g := s.groups[name]
	if g == nil {
		return savedGroup{}, false
	}
	return savedGroup{g.Config, maps.Clone(g.Positions)}, true
}

func (s *groupSM) names() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Sorted(maps.Keys(s.groups))
}

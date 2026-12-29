package broker

import (
	"cmp"
	"slices"

	"github.com/Nishan3411/pulsemq/internal/proto"
)

// balance distributes partitions over members. It keeps current owners where it
// can (moving a partition interrupts its consumer) and moves only as many
// partitions as needed: among members that may take each other's partitions,
// loads end up differing by at most one.
//
// eligible lists the members subscribed to each topic; current maps partitions
// to their present owner, which may have left.
func balance(parts []proto.TopicPartition, eligible map[string][]string, current map[proto.TopicPartition]string) map[proto.TopicPartition]string {
	parts = slices.Clone(parts)
	slices.SortFunc(parts, func(a, b proto.TopicPartition) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
	out := map[proto.TopicPartition]string{}
	load := map[string]int{}
	for _, p := range parts {
		if owner := current[p]; owner != "" && slices.Contains(eligible[p.Topic], owner) {
			out[p] = owner
			load[owner]++
		}
	}
	least := func(topic string) string {
		best := ""
		for _, m := range eligible[topic] {
			if best == "" || load[m] < load[best] || (load[m] == load[best] && m < best) {
				best = m
			}
		}
		return best
	}
	for _, p := range parts {
		if out[p] == "" {
			if m := least(p.Topic); m != "" {
				out[p] = m
				load[m]++
			}
		}
	}
	// Each move lowers the sum of squared loads, so this terminates.
	for moved := true; moved; {
		moved = false
		for _, p := range parts {
			from := out[p]
			if to := least(p.Topic); from != "" && load[from] >= load[to]+2 {
				out[p] = to
				load[from]--
				load[to]++
				moved = true
			}
		}
	}
	return out
}

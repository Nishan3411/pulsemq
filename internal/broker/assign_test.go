package broker

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/Nishan3411/pulsemq/internal/proto"
)

func TestBalance(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		var parts []proto.TopicPartition
		for p := 0; p < 1+rng.Intn(20); p++ {
			parts = append(parts, proto.TopicPartition{Topic: "t", Partition: int32(p)})
		}
		var members []string
		current := map[proto.TopicPartition]string{}
		for step := 0; step < 10; step++ {
			if len(members) == 0 || rng.Intn(2) == 0 {
				members = append(members, fmt.Sprintf("m%d-%d", step, rng.Intn(100)))
			} else {
				i := rng.Intn(len(members))
				members = append(append([]string{}, members[:i]...), members[i+1:]...)
			}
			next := balance(parts, map[string][]string{"t": members}, current)
			if len(members) == 0 {
				if len(next) != 0 {
					t.Fatal("partitions assigned to nobody")
				}
				current = next
				continue
			}
			load := map[string]int{}
			for _, p := range parts {
				if next[p] == "" {
					t.Fatalf("seed %d: partition %d has no owner", seed, p.Partition)
				}
				load[next[p]]++
			}
			lo, hi := len(parts), 0
			for _, m := range members {
				lo, hi = min(lo, load[m]), max(hi, load[m])
			}
			if hi-lo > 1 {
				t.Fatalf("seed %d: loads %v", seed, load)
			}
			// Sticky: a second run with nothing changed moves nothing.
			again := balance(parts, map[string][]string{"t": members}, next)
			for p, o := range next {
				if again[p] != o {
					t.Fatalf("seed %d: partition moved without a membership change", seed)
				}
			}
			current = next
		}
	}
}

func TestBalanceMovesTheMinimum(t *testing.T) {
	var parts []proto.TopicPartition
	cur := map[proto.TopicPartition]string{}
	for p := int32(0); p < 12; p++ {
		tp := proto.TopicPartition{Topic: "t", Partition: p}
		parts = append(parts, tp)
		cur[tp] = []string{"a", "b"}[p%2]
	}
	next := balance(parts, map[string][]string{"t": {"a", "b", "c"}}, cur)
	moved := 0
	for p := range cur {
		if next[p] != cur[p] {
			moved++
		}
	}
	if moved != 4 {
		t.Fatalf("moved %d partitions, want 4", moved)
	}
}

func TestBalanceRespectsSubscriptions(t *testing.T) {
	parts := []proto.TopicPartition{{Topic: "a"}, {Topic: "b"}, {Topic: "b", Partition: 1}, {Topic: "c"}}
	next := balance(parts, map[string][]string{"a": {"x"}, "b": {"x", "y"}}, nil)
	if next[parts[0]] != "x" || next[parts[3]] != "" {
		t.Fatalf("%v", next)
	}
	if next[parts[1]] == "x" && next[parts[2]] == "x" {
		t.Fatalf("y should have received a partition: %v", next)
	}
}

func TestPartitionForSpreadsKeys(t *testing.T) {
	counts := make([]int, 8)
	for i := 0; i < 8000; i++ {
		counts[partitionFor([]byte(fmt.Sprintf("order-%d", i)), 8)]++
	}
	for p, n := range counts {
		if n < 800 || n > 1200 {
			t.Fatalf("partition %d received %d of 8000 keys", p, n)
		}
	}
}

package snowflake

import (
	"testing"
	"time"
)

func TestNextUniqueWithinMillisecond(t *testing.T) {
	g, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	g.now = func() time.Time { return now }

	seen := make(map[ID]struct{}, 100)
	for i := 0; i < 100; i++ {
		id, err := g.Next()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := seen[id]; ok {
			t.Fatalf("duplicate id %d at call %d", id, i)
		}
		seen[id] = struct{}{}
		if id.Sequence() != int64(i) {
			t.Fatalf("sequence = %d, want %d", id.Sequence(), i)
		}
	}
}

package tiered

import (
	"reflect"
	"testing"
)

func TestIntervalSet(t *testing.T) {
	t.Run("merge and subtract", func(t *testing.T) {
		var set intervalSet
		set.add(10, 20)
		set.add(30, 40)
		set.add(15, 35)
		set.add(50, 60)
		set.add(40, 50)

		expected := []interval{{start: 10, end: 60}}
		if !reflect.DeepEqual(set.ranges, expected) {
			t.Fatalf("ranges = %#v, want %#v", set.ranges, expected)
		}
		if missing := set.subtract(0, 70); !reflect.DeepEqual(missing, []interval{{start: 0, end: 10}, {start: 60, end: 70}}) {
			t.Fatalf("missing = %#v", missing)
		}
		if !set.covers(10, 60) || set.covers(9, 60) || set.covers(10, 61) {
			t.Fatal("unexpected coverage result")
		}
	})

	t.Run("duplicate and adjacent", func(t *testing.T) {
		var set intervalSet
		set.add(5, 10)
		set.add(5, 10)
		set.add(0, 5)
		set.add(10, 15)
		if !reflect.DeepEqual(set.ranges, []interval{{start: 0, end: 15}}) {
			t.Fatalf("ranges = %#v", set.ranges)
		}
		if end, ok := set.containing(7); !ok || end != 15 {
			t.Fatalf("containing(7) = %d, %v", end, ok)
		}
		if set.contains(15) {
			t.Fatal("exclusive end reported as cached")
		}
	})
}

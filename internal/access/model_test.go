package access_test

import (
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
)

func TestPointRangeOwnsItsKey(t *testing.T) {
	want := datum.IntValue(7)
	input := []datum.Value{want}
	r := access.PointRange(input...)
	input[0] = datum.IntValue(8)
	r.Start.Key()[0] = datum.IntValue(9)
	if r.Start.Key()[0] != want || r.End.Key()[0] != want {
		t.Fatal("point range changed after modifying a caller-owned key")
	}
}

func TestKeyBoundZeroValue(t *testing.T) {
	var bound access.KeyBound
	if !bound.IsUnbounded() || access.InclusiveBound().IsUnbounded() || access.ExclusiveBound().IsUnbounded() {
		t.Fatal("unbounded and empty bounded endpoints must be distinguishable")
	}
}

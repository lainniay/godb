package datum

import "testing"

func TestZeroValueIsNull(t *testing.T) {
	var zero Value
	if zero != NullValue() || !zero.IsNull() {
		t.Fatalf("zero value = %#v, NullValue() = %#v", zero, NullValue())
	}
}

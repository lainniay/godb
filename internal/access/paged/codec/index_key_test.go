package codec

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/datum"
)

func testTreeKey(id uint64) btree.TreeKey {
	var key btree.TreeKey
	binary.BigEndian.PutUint64(key[:], id)
	return key
}

func TestIndexKeyOrderAndRoundTrip(t *testing.T) {
	for _, test := range []struct {
		typ    datum.DataType
		values []datum.Value
	}{
		{
			typ: datum.TypeInt,
			values: []datum.Value{
				datum.IntValue(math.MinInt64), datum.IntValue(-1), datum.IntValue(0),
				datum.IntValue(math.MaxInt64), datum.NullValue(),
			},
		},
		{
			typ: datum.TypeFloat,
			values: []datum.Value{
				datum.FloatValue(math.Inf(-1)), datum.FloatValue(-4), datum.FloatValue(-math.SmallestNonzeroFloat64),
				datum.FloatValue(0), datum.FloatValue(math.SmallestNonzeroFloat64), datum.FloatValue(4),
				datum.FloatValue(math.Inf(1)), datum.FloatValue(math.NaN()), datum.NullValue(),
			},
		},
		{
			typ: datum.TypeText,
			values: []datum.Value{
				datum.TextValue(""), datum.TextValue("\x00"), datum.TextValue("\x00\x00"),
				datum.TextValue("a"), datum.TextValue("a\x00"), datum.TextValue("ab"),
				datum.TextValue("中文"), datum.NullValue(),
			},
		},
		{
			typ:    datum.TypeBool,
			values: []datum.Value{datum.BoolValue(false), datum.BoolValue(true), datum.NullValue()},
		},
	} {
		t.Run(test.typ.String(), func(t *testing.T) {
			rowKey := testTreeKey(143)
			var prev []byte
			for _, value := range test.values {
				values := []datum.Value{value, datum.TextValue("x\x00y")}
				key, err := EncodeIndexKey(values, rowKey)
				if err != nil {
					t.Fatal(err)
				}
				if prev != nil && bytes.Compare(prev, key) >= 0 {
					t.Fatalf("keys out of order: %x >= %x", prev, key)
				}
				prev = key
				decoded, row, err := DecodeIndexKey([]datum.DataType{test.typ, datum.TypeText}, key)
				if err != nil || row != rowKey || !bytes.Equal(EncodeIndexPrefix(decoded), key[:len(key)-btree.RowKeySize]) {
					t.Fatalf("round trip: %v, %x, %v", decoded, row, err)
				}
				if value.Type == datum.TypeFloat && math.IsNaN(value.Float) && math.Float64bits(decoded[0].Float) != indexNaNBits {
					t.Fatalf("noncanonical NaN: %x", math.Float64bits(decoded[0].Float))
				}
				if !math.IsNaN(value.Float) && !slices.Equal(decoded, values) {
					t.Fatalf("round trip: %v, want %v", decoded, values)
				}
			}
		})
	}
}

func TestIndexKeyCanonicalFloatsAndRowOrder(t *testing.T) {
	for _, pair := range [][2]float64{
		{math.Copysign(0, -1), 0},
		{math.Float64frombits(0xfff8000000000004), math.Float64frombits(0x7ff800000000000f)},
	} {
		a := []datum.Value{datum.FloatValue(pair[0])}
		b := []datum.Value{datum.FloatValue(pair[1])}
		if !bytes.Equal(EncodeIndexPrefix(a), EncodeIndexPrefix(b)) {
			t.Fatalf("encodings differ for %v and %v", pair[0], pair[1])
		}
		ka, err := EncodeIndexKey(a, testTreeKey(255))
		if err != nil {
			t.Fatal(err)
		}
		kb, err := EncodeIndexKey(b, testTreeKey(256))
		if err != nil || bytes.Compare(ka, kb) >= 0 {
			t.Fatalf("row suffix order: %x, %x, %v", ka, kb, err)
		}
	}
}

func TestIndexKeyRejectsCorruptionAndOverflow(t *testing.T) {
	var rowKey btree.TreeKey
	for _, test := range []struct {
		typ datum.DataType
		raw []byte
	}{
		{datum.TypeInt, []byte{1, 0}},
		{datum.TypeInt, []byte{3}},
		{datum.TypeBool, []byte{1, 2}},
		{datum.TypeText, []byte{1, 'a', 0, 3}},
		{datum.TypeText, []byte{1, 'a', 0}},
		{datum.TypeText, []byte{2, 0}},
	} {
		if _, _, err := DecodeIndexKey([]datum.DataType{test.typ}, append(test.raw, rowKey[:]...)); err == nil {
			t.Fatalf("accepted malformed %v key %x", test.typ, test.raw)
		}
	}
	width := btree.MaxIndexKeySize - btree.RowKeySize - 3
	if key, err := EncodeIndexKey([]datum.Value{datum.TextValue(strings.Repeat("x", width))}, rowKey); err != nil || len(key) != btree.MaxIndexKeySize {
		t.Fatalf("maximum key length = %d, %v", len(key), err)
	}
	if _, err := EncodeIndexKey([]datum.Value{datum.TextValue(strings.Repeat("x", width+1))}, rowKey); err == nil {
		t.Fatal("accepted oversized key")
	}
}

package paged

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/lainniay/godb/internal/datum"
)

const indexSignBit uint64 = 1 << 63
const indexNaNBits uint64 = 0x7ff8000000000000

const (
	indexValueTag byte = 1
	indexNullTag  byte = 2
)

type indexPrefix []byte
type encodedIndexKey []byte

func (p indexPrefix) withRowKey(rowKey TreeKey) encodedIndexKey {
	return encodedIndexKey(append(p, rowKey[:]...))
}

func (k encodedIndexKey) prefix() indexPrefix {
	return indexPrefix(k[: len(k)-rowKeySize : len(k)-rowKeySize])
}

func (k encodedIndexKey) rowKey() TreeKey {
	return TreeKey(k[len(k)-rowKeySize:])
}

func encodeIndexPrefix(values []datum.Value) indexPrefix {
	var key indexPrefix
	for _, v := range values {
		key = appendIndexValue(key, v)
	}
	return key
}

func appendIndexValue(key indexPrefix, v datum.Value) indexPrefix {
	if v.IsNull() {
		return append(key, indexNullTag)
	}
	key = append(key, indexValueTag)
	switch v.Type {
	case datum.TypeInt:
		key = binary.BigEndian.AppendUint64(key, uint64(v.Int)^indexSignBit)
	case datum.TypeFloat:
		bits := math.Float64bits(v.Float)
		switch {
		case v.Float == 0:
			bits = 0
		case math.IsNaN(v.Float):
			bits = indexNaNBits
		}
		if bits&indexSignBit != 0 {
			bits = ^bits
		} else {
			bits ^= indexSignBit
		}
		key = binary.BigEndian.AppendUint64(key, bits)
	case datum.TypeBool:
		if v.Bool {
			key = append(key, 1)
		} else {
			key = append(key, 0)
		}
	case datum.TypeText:
		for i := range len(v.Text) {
			b := v.Text[i]
			key = append(key, b)
			if b == 0 {
				key = append(key, 0xff)
			}
		}
		key = append(key, 0, 0)
	default:
		panic("invalid index column type")
	}
	return key
}

func encodeIndexKey(values []datum.Value, rowKey TreeKey) (encodedIndexKey, error) {
	prefix := encodeIndexPrefix(values)
	if err := checkIndexKeyLength(len(prefix) + rowKeySize); err != nil {
		return nil, err
	}
	return prefix.withRowKey(rowKey), nil
}

func decodeIndexKey(types []datum.DataType, raw encodedIndexKey) ([]datum.Value, TreeKey, error) {
	var rowKey TreeKey
	if len(raw) < rowKeySize {
		return nil, rowKey, io.ErrUnexpectedEOF
	}
	r := binaryReader(raw.prefix())
	values := make([]datum.Value, len(types))
	for i, typ := range types {
		tag, err := r.byte()
		if err != nil {
			return nil, rowKey, err
		}
		switch tag {
		case indexValueTag:
			values[i], err = r.indexValue(typ)
			if err != nil {
				return nil, rowKey, err
			}
		case indexNullTag:
		default:
			return nil, rowKey, fmt.Errorf("invalid index NULL tag %#x", tag)
		}
	}
	if err := r.finish(); err != nil {
		return nil, rowKey, err
	}
	return values, raw.rowKey(), nil
}

func (r *binaryReader) indexValue(typ datum.DataType) (datum.Value, error) {
	switch typ {
	case datum.TypeInt:
		bits, err := r.uint64()
		return datum.IntValue(int64(bits ^ indexSignBit)), err
	case datum.TypeFloat:
		bits, err := r.uint64()
		if err != nil {
			return datum.NullValue(), err
		}
		if bits&indexSignBit != 0 {
			bits ^= indexSignBit
		} else {
			bits = ^bits
		}
		value := math.Float64frombits(bits)
		if bits == indexSignBit || (math.IsNaN(value) && bits != indexNaNBits) {
			return datum.NullValue(), fmt.Errorf("noncanonical float index key %#x", bits)
		}
		return datum.FloatValue(value), nil
	case datum.TypeBool:
		return r.scalar(typ)
	case datum.TypeText:
		var text []byte
		for {
			b, err := r.byte()
			if err != nil {
				return datum.NullValue(), err
			}
			if b == 0 {
				escape, err := r.byte()
				if err != nil {
					return datum.NullValue(), err
				}
				switch escape {
				case 0:
					return datum.TextValue(string(text)), nil
				case 0xff:
				default:
					return datum.NullValue(), fmt.Errorf("invalid index text escape %#x", escape)
				}
			}
			text = append(text, b)
		}
	default:
		panic("invalid index column type")
	}
}

func hasNullIndexValue(values []datum.Value) bool {
	for _, v := range values {
		if v.IsNull() {
			return true
		}
	}
	return false
}

type indexColumns []int

func (cols indexColumns) isSubsetOf(other indexColumns) bool {
	for _, pos := range cols {
		if !slices.Contains(other, pos) {
			return false
		}
	}
	return true
}

func (cols indexColumns) hasNull(row datum.Row) bool {
	for _, pos := range cols {
		if row[pos].IsNull() {
			return true
		}
	}
	return false
}

func (cols indexColumns) prefix(row datum.Row) indexPrefix {
	var key indexPrefix
	for _, pos := range cols {
		key = appendIndexValue(key, row[pos])
	}
	return key
}

func (cols indexColumns) equal(a, b datum.Row) bool {
	for _, pos := range cols {
		if !equalIndexValue(a[pos], b[pos]) {
			return false
		}
	}
	return true
}

func equalIndexValue(a, b datum.Value) bool {
	if a.Type != b.Type {
		return false
	}
	switch a.Type {
	case datum.TypeNull:
		return true
	case datum.TypeInt:
		return a.Int == b.Int
	case datum.TypeText:
		return a.Text == b.Text
	case datum.TypeBool:
		return a.Bool == b.Bool
	case datum.TypeFloat:
		return a.Float == b.Float || math.IsNaN(a.Float) && math.IsNaN(b.Float)
	default:
		panic("invalid index column type")
	}
}

func indexValues(row datum.Row, positions []int) []datum.Value {
	values := make([]datum.Value, len(positions))
	for i, pos := range positions {
		values[i] = row[pos]
	}
	return values
}

func prefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

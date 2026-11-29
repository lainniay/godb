package codec

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/datum"
)

const indexSignBit uint64 = 1 << 63
const indexNaNBits uint64 = 0x7ff8000000000000

const (
	IndexValueTag byte = 1
	IndexNullTag  byte = 2
)

// IndexPrefix 表示不含 8 字节 RowKey 后缀的保序逻辑索引键前缀
type IndexPrefix []byte

// EncodedIndexKey 表示以 8 字节 RowKey 结尾的完整索引键
type EncodedIndexKey []byte

func (p IndexPrefix) WithRowKey(rowKey btree.TreeKey) EncodedIndexKey {
	return EncodedIndexKey(append(p, rowKey[:]...))
}

func (k EncodedIndexKey) Prefix() IndexPrefix {
	return IndexPrefix(k[: len(k)-btree.RowKeySize : len(k)-btree.RowKeySize])
}

func (k EncodedIndexKey) RowKey() btree.TreeKey {
	return btree.TreeKey(k[len(k)-btree.RowKeySize:])
}

// EncodeIndexPrefix 按索引字节比较顺序编码逻辑列值前缀
func EncodeIndexPrefix(values []datum.Value) IndexPrefix {
	var key IndexPrefix
	for _, v := range values {
		key = appendIndexValue(key, v)
	}
	return key
}

func appendIndexValue(key IndexPrefix, v datum.Value) IndexPrefix {
	if v.IsNull() {
		return append(key, IndexNullTag)
	}
	key = append(key, IndexValueTag)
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

// EncodeIndexKey 编码完整索引键并校验单页键长上限
func EncodeIndexKey(values []datum.Value, rowKey btree.TreeKey) (EncodedIndexKey, error) {
	prefix := EncodeIndexPrefix(values)
	if err := btree.CheckIndexKeyLength(len(prefix) + btree.RowKeySize); err != nil {
		return nil, err
	}
	return prefix.WithRowKey(rowKey), nil
}

// DecodeIndexKey 按索引列类型解码完整索引键和尾部行键
func DecodeIndexKey(types []datum.DataType, raw EncodedIndexKey) ([]datum.Value, btree.TreeKey, error) {
	var rowKey btree.TreeKey
	if len(raw) < btree.RowKeySize {
		return nil, rowKey, io.ErrUnexpectedEOF
	}
	r := BinaryReader(raw.Prefix())
	values := make([]datum.Value, len(types))
	for i, typ := range types {
		tag, err := r.Byte()
		if err != nil {
			return nil, rowKey, err
		}
		switch tag {
		case IndexValueTag:
			values[i], err = r.indexValue(typ)
			if err != nil {
				return nil, rowKey, err
			}
		case IndexNullTag:
		default:
			return nil, rowKey, fmt.Errorf("invalid index NULL tag %#x", tag)
		}
	}
	if err := r.Finish(); err != nil {
		return nil, rowKey, err
	}
	return values, raw.RowKey(), nil
}

func (r *BinaryReader) indexValue(typ datum.DataType) (datum.Value, error) {
	switch typ {
	case datum.TypeInt:
		bits, err := r.Uint64()
		return datum.IntValue(int64(bits ^ indexSignBit)), err
	case datum.TypeFloat:
		bits, err := r.Uint64()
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
			b, err := r.Byte()
			if err != nil {
				return datum.NullValue(), err
			}
			if b == 0 {
				escape, err := r.Byte()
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

// HasNullIndexValue 报告索引值切片中是否存在 NULL
func HasNullIndexValue(values []datum.Value) bool {
	for _, v := range values {
		if v.IsNull() {
			return true
		}
	}
	return false
}

// IndexColumns 记录索引或约束列在表行中的有序位置投影
type IndexColumns []int

func (cols IndexColumns) IsSubsetOf(other IndexColumns) bool {
	for _, pos := range cols {
		if !slices.Contains(other, pos) {
			return false
		}
	}
	return true
}

func (cols IndexColumns) HasNull(row datum.Row) bool {
	for _, pos := range cols {
		if row[pos].IsNull() {
			return true
		}
	}
	return false
}

func (cols IndexColumns) Prefix(row datum.Row) IndexPrefix {
	var key IndexPrefix
	for _, pos := range cols {
		key = appendIndexValue(key, row[pos])
	}
	return key
}

func (cols IndexColumns) Equal(a, b datum.Row) bool {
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

// IndexValues 按列位置顺序从行中提取索引列值
func IndexValues(row datum.Row, positions []int) []datum.Value {
	values := make([]datum.Value, len(positions))
	for i, pos := range positions {
		values[i] = row[pos]
	}
	return values
}

// PrefixEnd 返回最小的大于所有以 prefix 开头的字节串的上界，无法递增时返回 nil
func PrefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

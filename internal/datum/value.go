package datum

import "github.com/lainniay/godb/internal/dberr"

// DataType 表示逻辑列的标量类型
type DataType uint8

const (
	TypeNull DataType = iota
	TypeInt
	TypeFloat
	TypeText
	TypeBool
)

func (t DataType) String() string {
	switch t {
	case TypeNull:
		return "NULL"
	case TypeInt:
		return "INT"
	case TypeFloat:
		return "FLOAT"
	case TypeText:
		return "TEXT"
	case TypeBool:
		return "BOOL"
	default:
		return "UNKNOWN"
	}
}

// TriBool 表示 SQL 三值逻辑求值结果；Filter 算子仅放行 TriTrue
type TriBool uint8

const (
	TriFalse TriBool = iota
	TriTrue
	TriUnknown
)

// Value 表示逻辑标量值，零值表示 SQL NULL
type Value struct {
	Type  DataType
	Int   int64
	Float float64
	Text  string
	Bool  bool
}

func NullValue() Value {
	var v Value
	return v
}

func IntValue(v int64) Value {
	return Value{
		Type: TypeInt,
		Int:  v,
	}
}

func FloatValue(v float64) Value {
	return Value{
		Type:  TypeFloat,
		Float: v,
	}
}

func TextValue(v string) Value {
	return Value{
		Type: TypeText,
		Text: v,
	}
}

func BoolValue(v bool) Value {
	return Value{
		Type: TypeBool,
		Bool: v,
	}
}

func (v Value) IsNull() bool {
	return v.Type == TypeNull
}

func (v Value) AsTriBool() (TriBool, error) {
	if v.IsNull() {
		return TriUnknown, nil
	}
	if v.Type != TypeBool {
		return TriUnknown, dberr.ErrTypeMismatch
	}
	if v.Bool {
		return TriTrue, nil
	}
	return TriFalse, nil
}

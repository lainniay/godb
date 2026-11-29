package codec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/lainniay/godb/internal/datum"
)

// BinaryReader 从大端字节切片顺序解码基础字段
type BinaryReader []byte

func (r *BinaryReader) Take(n int) ([]byte, error) {
	if n < 0 || n > len(*r) {
		return nil, io.ErrUnexpectedEOF
	}
	b := (*r)[:n:n]
	*r = (*r)[n:]
	return b, nil
}

func (r *BinaryReader) Byte() (byte, error) {
	b, err := r.Take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (r *BinaryReader) Uint32() (uint32, error) {
	b, err := r.Take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func (r *BinaryReader) Uint64() (uint64, error) {
	b, err := r.Take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b), nil
}

func (r *BinaryReader) Text() (string, error) {
	size, err := r.Uint32()
	if err != nil {
		return "", err
	}
	b, err := r.Take(int(size))
	return string(b), err
}

func (r *BinaryReader) Finish() error {
	if len(*r) != 0 {
		return fmt.Errorf("unexpected %d trailing bytes", len(*r))
	}
	return nil
}

// BinaryWriter 向大端字节切片写入基础字段；Data 为 nil 时只累加编码长度
type BinaryWriter struct {
	Data []byte
	Size uint64
}

func (w *BinaryWriter) Byte(v byte) {
	if w.Data == nil {
		w.Size++
	} else {
		w.Data = append(w.Data, v)
	}
}

func (w *BinaryWriter) Uint32(v uint32) {
	if w.Data == nil {
		w.Size += 4
	} else {
		w.Data = binary.BigEndian.AppendUint32(w.Data, v)
	}
}

func (w *BinaryWriter) Uint64(v uint64) {
	if w.Data == nil {
		w.Size += 8
	} else {
		w.Data = binary.BigEndian.AppendUint64(w.Data, v)
	}
}

func (w *BinaryWriter) Count(n int) error {
	if uint64(n) > math.MaxUint32 {
		return errors.New("length exceeds uint32")
	}
	w.Uint32(uint32(n))
	return nil
}

func (w *BinaryWriter) Text(s string) error {
	if err := w.Count(len(s)); err != nil {
		return err
	}
	if w.Data == nil {
		w.Size += uint64(len(s))
	} else {
		w.Data = append(w.Data, s...)
	}
	return nil
}

func (w *BinaryWriter) scalar(v datum.Value) error {
	switch v.Type {
	case datum.TypeInt:
		w.Uint64(uint64(v.Int))
	case datum.TypeFloat:
		w.Uint64(math.Float64bits(v.Float))
	case datum.TypeText:
		return w.Text(v.Text)
	case datum.TypeBool:
		if v.Bool {
			w.Byte(1)
		} else {
			w.Byte(0)
		}
	default:
		panic(fmt.Sprintf("invalid scalar type %d", v.Type))
	}
	return nil
}

func (r *BinaryReader) scalar(t datum.DataType) (datum.Value, error) {
	switch t {
	case datum.TypeInt:
		v, err := r.Uint64()
		return datum.IntValue(int64(v)), err
	case datum.TypeFloat:
		v, err := r.Uint64()
		return datum.FloatValue(math.Float64frombits(v)), err
	case datum.TypeText:
		v, err := r.Text()
		return datum.TextValue(v), err
	case datum.TypeBool:
		v, err := r.Byte()
		if err != nil {
			return datum.NullValue(), err
		}
		if v > 1 {
			return datum.NullValue(), fmt.Errorf("invalid BOOL byte %#x", v)
		}
		return datum.BoolValue(v == 1), nil
	default:
		panic(fmt.Sprintf("invalid scalar type %d", t))
	}
}

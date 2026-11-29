package pgwire

import (
	"encoding/binary"
	"io"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

const maxMessageSize = 16 << 20

func readPayload(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n < 4 || n > maxMessageSize {
		return nil, errFrameLength
	}
	body := make([]byte, n-4)
	_, err := io.ReadFull(r, body)
	return body, err
}

func writeFrame(w io.Writer, tag byte, body []byte) error {
	if len(body) > maxMessageSize-4 {
		return errResultLimit
	}
	var header [5]byte
	header[0] = tag
	binary.BigEndian.PutUint32(header[1:], uint32(len(body)+4))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(body) == 0 {
		return nil
	}
	_, err := w.Write(body)
	return err
}

func writeError(w io.Writer, severity, code, message string) error {
	const maxErrorText = 8192
	if len(message) > maxErrorText {
		end := maxErrorText - len("...")
		for end > 0 && !utf8.RuneStart(message[end]) {
			end--
		}
		message = message[:end] + "..."
	}
	message = strings.ToValidUTF8(message, "?")
	message = strings.ReplaceAll(message, "\x00", "?")
	body := []byte("S" + severity + "\x00V" + severity + "\x00C" + code + "\x00M" + message + "\x00\x00")
	return writeFrame(w, 'E', body)
}

func pgType(t datum.DataType) (oid uint32, size int16) {
	switch t {
	case datum.TypeInt:
		return 20, 8
	case datum.TypeFloat:
		return 701, 8
	case datum.TypeBool:
		return 16, 1
	case datum.TypeText, datum.TypeNull:
		return 25, -1
	default:
		panic("invalid datum type")
	}
}

func writeDescription(w io.Writer, schema plan.OutputSchema) error {
	if len(schema.Columns) > math.MaxUint16 {
		return errResultLimit
	}
	body := binary.BigEndian.AppendUint16(nil, uint16(len(schema.Columns)))
	for _, col := range schema.Columns {
		if len(col.Name) > maxMessageSize-4-len(body)-19 {
			return errResultLimit
		}
		oid, size := pgType(col.Type)
		body = append(body, col.Name...)
		body = append(body, 0)
		body = binary.BigEndian.AppendUint32(body, 0)
		body = binary.BigEndian.AppendUint16(body, 0)
		body = binary.BigEndian.AppendUint32(body, oid)
		body = binary.BigEndian.AppendUint16(body, uint16(size))
		body = binary.BigEndian.AppendUint32(body, math.MaxUint32)
		body = binary.BigEndian.AppendUint16(body, 0)
	}
	return writeFrame(w, 'T', body)
}

func textValue(v datum.Value) string {
	switch v.Type {
	case datum.TypeText:
		return v.Text
	case datum.TypeInt:
		return strconv.FormatInt(v.Int, 10)
	case datum.TypeBool:
		if v.Bool {
			return "t"
		}
		return "f"
	case datum.TypeFloat:
		switch {
		case math.IsInf(v.Float, 1):
			return "Infinity"
		case math.IsInf(v.Float, -1):
			return "-Infinity"
		}
		return strconv.FormatFloat(v.Float, 'g', -1, 64)
	default:
		panic("invalid non-null datum type")
	}
}

func writeRow(w io.Writer, row datum.Row) error {
	if len(row) > math.MaxUint16 {
		return errResultLimit
	}
	body := binary.BigEndian.AppendUint16(nil, uint16(len(row)))
	for _, v := range row {
		if len(body) > maxMessageSize-8 {
			return errResultLimit
		}
		if v.IsNull() {
			body = binary.BigEndian.AppendUint32(body, math.MaxUint32)
			continue
		}
		value := textValue(v)
		if len(value) > maxMessageSize-8-len(body) {
			return errResultLimit
		}
		body = binary.BigEndian.AppendUint32(body, uint32(len(value)))
		body = append(body, value...)
	}
	return writeFrame(w, 'D', body)
}

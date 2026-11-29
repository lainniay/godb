package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lainniay/godb/cmd/godb/internal/session"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	interpmvp "github.com/lainniay/godb/internal/interpreter/mvp"
)

type wireMessage struct {
	tag  byte
	body []byte
}

func decodeMessages(t *testing.T, raw []byte) []wireMessage {
	t.Helper()
	var messages []wireMessage
	for len(raw) != 0 {
		if len(raw) < 5 {
			t.Fatalf("truncated frame %x", raw)
		}
		size := int(binary.BigEndian.Uint32(raw[1:5]))
		if size < 4 || size > len(raw)-1 {
			t.Fatalf("invalid frame length %d for %d remaining bytes", size, len(raw))
		}
		messages = append(messages, wireMessage{raw[0], raw[5 : size+1]})
		raw = raw[size+1:]
	}
	return messages
}

func TestResultWireFormat(t *testing.T) {
	columns := []struct {
		name  string
		typ   datum.DataType
		oid   uint32
		size  int16
		value datum.Value
		text  string
	}{
		{"编号", datum.TypeInt, 20, 8, datum.IntValue(math.MinInt64), "-9223372036854775808"},
		{"number", datum.TypeFloat, 701, 8, datum.FloatValue(-0.5), "-0.5"},
		{"nan", datum.TypeFloat, 701, 8, datum.FloatValue(math.NaN()), "NaN"},
		{"pos", datum.TypeFloat, 701, 8, datum.FloatValue(math.Inf(1)), "Infinity"},
		{"neg", datum.TypeFloat, 701, 8, datum.FloatValue(math.Inf(-1)), "-Infinity"},
		{"text", datum.TypeText, 25, -1, datum.TextValue("中文"), "中文"},
		{"empty", datum.TypeText, 25, -1, datum.TextValue(""), ""},
		{"yes", datum.TypeBool, 16, 1, datum.BoolValue(true), "t"},
		{"no", datum.TypeBool, 16, 1, datum.BoolValue(false), "f"},
		{"null", datum.TypeNull, 25, -1, datum.NullValue(), ""},
	}
	var schema plan.OutputSchema
	var row datum.Row
	var expectedDescription, expectedRow bytes.Buffer
	for _, buf := range []*bytes.Buffer{&expectedDescription, &expectedRow} {
		binary.Write(buf, binary.BigEndian, uint16(len(columns)))
	}
	for _, col := range columns {
		schema.Columns = append(schema.Columns, plan.OutputColumn{Name: col.name, Type: col.typ})
		row = append(row, col.value)
		expectedDescription.WriteString(col.name + "\x00")
		binary.Write(&expectedDescription, binary.BigEndian, struct {
			Table     uint32
			Attribute int16
			Type      uint32
			Size      int16
			Modifier  int32
			Format    int16
		}{0, 0, col.oid, col.size, -1, 0})
		size := int32(len(col.text))
		if col.value.IsNull() {
			size = -1
		}
		binary.Write(&expectedRow, binary.BigEndian, size)
		expectedRow.WriteString(col.text)
	}
	var wire bytes.Buffer
	if err := writeDescription(&wire, schema); err != nil {
		t.Fatal(err)
	}
	if err := writeRow(&wire, row); err != nil {
		t.Fatal(err)
	}
	msgs := decodeMessages(t, wire.Bytes())
	if len(msgs) != 2 || msgs[0].tag != 'T' || !bytes.Equal(msgs[0].body, expectedDescription.Bytes()) ||
		msgs[1].tag != 'D' || !bytes.Equal(msgs[1].body, expectedRow.Bytes()) {
		t.Fatalf("unexpected description or row: %x", wire.Bytes())
	}
}

func TestWireSQLStates(t *testing.T) {
	for err, want := range map[error]string{
		dberr.ErrDuplicateKey: "23505", dberr.ErrNotNullViolation: "23502", dberr.ErrTxnConflict: "40001",
		dberr.ErrSchemaConflict: "40001", dberr.ErrTxnAborted: "25P02", dberr.ErrTableNotFound: "42P01",
		dberr.ErrColumnNotFound: "42703", dberr.ErrUnsupportedOp: "0A000", dberr.ErrCommitUncertain: "57P01",
		session.ErrBroken: "57P01", errors.New("unclassified"): "XX000",
	} {
		if got := sqlState(errors.Join(errors.New("context"), err)); got != want {
			t.Errorf("%v: got %s, want %s", err, got, want)
		}
	}
}

func pgPacket(tag byte, body []byte) []byte {
	var raw []byte
	if tag != 0 {
		raw = append(raw, tag)
	}
	raw = binary.BigEndian.AppendUint32(raw, uint32(4+len(body)))
	return append(raw, body...)
}

func wireExchange(t *testing.T, input []byte) []byte {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	store := accessmvp.NewStore()
	mgr := execution.NewTxnManager(store)
	sess := session.New(store, interpmvp.NewInterpreter(), nil, mgr, execution.NewExecutor(store, mgr), session.StoreHooks{}, slog.New(slog.DiscardHandler))
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer server.Close()
		defer sess.Shutdown()
		_ = serveConn(server, sess)
	}()
	if _, err := client.Write(input); err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(client)
	if err != nil {
		t.Fatal(err)
	}
	<-done
	return raw
}

func TestSimpleQueryHandshakeAndEmpty(t *testing.T) {
	input := pgPacket(0, binary.BigEndian.AppendUint32(nil, 80877103))
	input = append(input, pgPacket(0, binary.BigEndian.AppendUint32(nil, 80877104))...)
	input = append(input, pgPacket(0, []byte("\x00\x03\x00\x00user\x00godb\x00\x00"))...)
	for _, query := range []string{"", " ; /* empty ; */ -- xx", "SELECT '", "/* open"} {
		input = append(input, pgPacket('Q', []byte(query+"\x00"))...)
	}
	input = append(input, pgPacket('X', nil)...)
	raw := wireExchange(t, input)
	raw, ok := bytes.CutPrefix(raw, []byte("NN"))
	if !ok {
		t.Fatalf("encryption responses %x", raw)
	}
	msgs := decodeMessages(t, raw)
	var tags []byte
	statuses := map[string]struct{}{}
	for _, msg := range msgs {
		if msg.tag != 'S' {
			tags = append(tags, msg.tag)
		}
		switch msg.tag {
		case 'R':
			if !bytes.Equal(msg.body, []byte{0, 0, 0, 0}) {
				t.Fatalf("authentication response %x", msg.body)
			}
		case 'S':
			statuses[string(msg.body)] = struct{}{}
		case 'K':
			if len(msg.body) != 8 || binary.BigEndian.Uint32(msg.body) == 0 {
				t.Fatalf("backend key %x", msg.body)
			}
		case 'Z':
			if string(msg.body) != "I" {
				t.Fatalf("ReadyForQuery %x", msg.body)
			}
		case 'I':
			if len(msg.body) != 0 {
				t.Fatalf("EmptyQueryResponse %x", msg.body)
			}
		case 'E':
			if !bytes.Contains(msg.body, []byte("C42601\x00")) || !bytes.Contains(msg.body, []byte("SERROR\x00")) {
				t.Fatalf("syntax error %q", msg.body)
			}
		}
	}
	if _, ok := statuses["client_encoding\x00UTF8\x00"]; !ok || string(tags) != "RKZIZIZEZEZ" {
		t.Fatalf("responses %q, parameters %v", tags, statuses)
	}
}

func TestEncryptionRequestLimit(t *testing.T) {
	var input []byte
	for _, code := range []uint32{80877104, 80877103, 80877104} {
		input = append(input, pgPacket(0, binary.BigEndian.AppendUint32(nil, code))...)
	}
	raw := wireExchange(t, input)
	raw, ok := bytes.CutPrefix(raw, []byte("NN"))
	if !ok {
		t.Fatalf("encryption responses %x", raw)
	}
	msgs := decodeMessages(t, raw)
	if len(msgs) != 1 || msgs[0].tag != 'E' || !bytes.Contains(msgs[0].body, []byte("SFATAL\x00")) || !bytes.Contains(msgs[0].body, []byte("C08P01\x00")) {
		t.Fatalf("expected a fatal protocol error, got %x", raw)
	}
}

func TestRejectedPackets(t *testing.T) {
	startup := pgPacket(0, []byte("\x00\x03\x00\x00user\x00u\x00\x00"))
	tests := []struct {
		name  string
		input []byte
		code  string
	}{
		{"old version", pgPacket(0, []byte{0, 2, 0, 0, 0}), "0A000"},
		{"short length", []byte{0, 0, 0, 3}, "08P01"},
		{"large startup", binary.BigEndian.AppendUint32(nil, maxMessageSize+1), "08P01"},
		{"malformed parameters", pgPacket(0, []byte("\x00\x03\x00\x00user\x00u\x00")), "08P01"},
		{"large query", append(bytes.Clone(startup), binary.BigEndian.AppendUint32([]byte{'Q'}, maxMessageSize+1)...), "08P01"},
		{"bad query terminator", append(bytes.Clone(startup), pgPacket('Q', []byte("a\x00b"))...), "08P01"},
	}
	for _, tag := range []byte("PBDEHCS") {
		tests = append(tests, struct {
			name  string
			input []byte
			code  string
		}{
			string(tag), append(bytes.Clone(startup), pgPacket(tag, nil)...), "0A000",
		})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msgs := decodeMessages(t, wireExchange(t, tt.input))
			if len(msgs) == 0 {
				t.Fatal("missing error")
			}
			last := msgs[len(msgs)-1]
			if last.tag != 'E' || !bytes.Contains(last.body, []byte("SFATAL\x00")) || !bytes.Contains(last.body, []byte("C"+tt.code+"\x00")) {
				t.Fatalf("final response %c %q", last.tag, last.body)
			}
		})
	}
}

func TestCancelRequestDisconnects(t *testing.T) {
	body := binary.BigEndian.AppendUint32(nil, 80877102)
	body = append(body, make([]byte, 8)...)
	if raw := wireExchange(t, pgPacket(0, body)); len(raw) != 0 {
		t.Fatalf("cancel response %x", raw)
	}
}

func TestLongErrorResponse(t *testing.T) {
	var raw bytes.Buffer
	if err := writeError(&raw, "ERROR", "0A000", "query\x00"+strings.Repeat("库", maxMessageSize/3)); err != nil {
		t.Fatal(err)
	}
	msgs := decodeMessages(t, raw.Bytes())
	if len(msgs) != 1 || msgs[0].tag != 'E' {
		t.Fatalf("invalid error frame")
	}
	fields := bytes.Split(msgs[0].body, []byte{0})
	if len(fields) != 6 || !utf8.Valid(fields[3]) || !bytes.HasPrefix(fields[3], []byte("Mquery?库")) ||
		!bytes.HasSuffix(fields[3], []byte("...")) || len(fields[3]) > 8193 {
		t.Fatalf("invalid truncated error text, frame size %d", len(msgs[0].body))
	}
}

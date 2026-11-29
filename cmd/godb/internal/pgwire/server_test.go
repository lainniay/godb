package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	interpmvp "github.com/lainniay/godb/internal/interpreter/mvp"
)

type storageTxn struct {
	access.Txn
	view  session.TxnCatalog
	state execution.TxnState
}

func (t *storageTxn) State() execution.TxnState {
	return t.state
}
func (t *storageTxn) AccessTxn() access.Txn {
	return t.Txn
}
func (t *storageTxn) CatalogView() access.CatalogView {
	return t.view
}

type storageExecutor struct {
	store      *paged.Store
	rolledBack chan<- struct{}
}

func (e *storageExecutor) Begin() (execution.TxnContext, error) {
	txn, err := e.store.Begin()
	if err != nil {
		return nil, err
	}
	return &storageTxn{Txn: txn, view: session.TxnCatalog{Store: e.store, Txn: txn}, state: execution.TxnActive}, nil
}

func (e *storageExecutor) Commit(ctx execution.TxnContext) error {
	if err := e.store.Commit(ctx.AccessTxn()); err != nil {
		return err
	}
	ctx.(*storageTxn).state = execution.TxnCommitted
	return nil
}

func (e *storageExecutor) Rollback(ctx execution.TxnContext) error {
	if err := e.store.Rollback(ctx.AccessTxn()); err != nil {
		return err
	}
	ctx.(*storageTxn).state = execution.TxnRolledBack
	e.rolledBack <- struct{}{}
	return nil
}

func (e *storageExecutor) Abort(ctx execution.TxnContext) {
	ctx.(*storageTxn).state = execution.TxnAborted
}

func (e *storageExecutor) Execute(ctx execution.TxnContext, stmt plan.Statement) (*execution.ExecResult, error) {
	switch p := stmt.(type) {
	case *plan.TransactionControl:
		switch p.Action {
		case plan.TxnCommit:
			return nil, e.Commit(ctx)
		case plan.TxnRollback:
			return nil, e.Rollback(ctx)
		}
	case *plan.CreateTablePlan:
		_, err := e.store.CreateTable(ctx.AccessTxn(), p.Schema)
		if err != nil {
			e.Abort(ctx)
		}
		return &execution.ExecResult{}, err
	case *plan.ValuesPlan:
		tables, err := ctx.CatalogView().ListTables()
		if err != nil {
			return nil, err
		}
		return &execution.ExecResult{Schema: p.Output, Rows: []datum.Row{{datum.IntValue(int64(len(tables)))}}}, nil
	}
	panic("unexpected test statement")
}

func (e *storageExecutor) BuildOperator(plan.QueryPlan, *execution.ExecutionContext) (execution.Operator, error) {
	panic("unexpected BuildOperator")
}

type storageServer struct {
	addr      string
	path      string
	cancel    context.CancelFunc
	stopped   chan struct{}
	err       error
	rollbacks chan struct{}
}

const countTables = "SELECT table_count"

func startStorageServer(t *testing.T, maxConns int, register func(*interpmvp.Interpreter)) *storageServer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "test.db")
	store, err := paged.CreateStore(path)
	if err != nil {
		l.Close()
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	instance := session.NewInstance(store, session.StoreHooks{Close: store.Close}, logger)
	ctx, cancel := context.WithCancel(context.Background())
	f := &storageServer{addr: l.Addr().String(), path: path, cancel: cancel, stopped: make(chan struct{}), rollbacks: make(chan struct{}, 32)}
	srv := Server{Instance: instance, MaxConns: maxConns, Logger: logger, NewSession: func() *session.Session {
		interp := interpmvp.NewInterpreter()
		interp.Register(countTables, func(access.CatalogView) (plan.Statement, error) {
			return &plan.ValuesPlan{Output: plan.OutputSchema{Columns: []plan.OutputColumn{{Name: "count", Type: datum.TypeInt}}}}, nil
		})
		if register != nil {
			register(interp)
		}
		exec := &storageExecutor{store: store, rolledBack: f.rollbacks}
		return instance.NewSession(interp, nil, exec, exec)
	}}
	go func() {
		f.err = srv.Serve(ctx, l)
		close(f.stopped)
	}()
	t.Cleanup(func() {
		cancel()
		f.wait(t)
	})
	return f
}

func (f *storageServer) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-f.stopped:
		return f.err
	case <-time.After(6 * time.Second):
		t.Fatal("server shutdown timed out")
	}
	return nil
}

func (f *storageServer) dial(t *testing.T) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", f.addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
	})
	if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func (f *storageServer) connect(t *testing.T) net.Conn {
	t.Helper()
	c := f.dial(t)
	params := []byte("user\x00test\x00\x00")
	msg := binary.BigEndian.AppendUint32(nil, uint32(8+len(params)))
	msg = binary.BigEndian.AppendUint32(msg, 196608)
	if _, err := c.Write(append(msg, params...)); err != nil {
		t.Fatal(err)
	}
	for {
		kind, body := recvStorageFrame(t, c)
		switch kind {
		case 'R', 'S', 'K':
		case 'Z':
			if string(body) != "I" {
				t.Fatalf("startup ReadyForQuery %q", body)
			}
			return c
		default:
			t.Fatalf("unexpected startup message %c %q", kind, body)
		}
	}
}

func recvStorageFrame(t *testing.T, c net.Conn) (byte, []byte) {
	t.Helper()
	var tag [1]byte
	if _, err := io.ReadFull(c, tag[:]); err != nil {
		t.Fatal(err)
	}
	body, err := readPayload(c)
	if err != nil {
		t.Fatal(err)
	}
	return tag[0], body
}

func storageQuery(t *testing.T, c net.Conn, sql string, want ...string) {
	t.Helper()
	if err := writeFrame(c, 'Q', append([]byte(sql), 0)); err != nil {
		t.Fatal(err)
	}
	var got []string
	for {
		kind, body := recvStorageFrame(t, c)
		switch kind {
		case 'T':
			got = append(got, "columns")
		case 'D':
			if len(body) < 6 || binary.BigEndian.Uint16(body) != 1 || int(binary.BigEndian.Uint32(body[2:])) != len(body)-6 {
				t.Fatalf("unexpected row %x", body)
			}
			got = append(got, string(body[6:]))
		case 'C':
			got = append(got, string(bytes.TrimSuffix(body, []byte{0})))
		case 'E':
			for field := range bytes.SplitSeq(body, []byte{0}) {
				if len(field) == 6 && field[0] == 'C' {
					got = append(got, string(field[1:]))
				}
			}
		case 'Z':
			got = append(got, string(body))
			if !slices.Equal(want, got) {
				t.Fatalf("%s: got %q, want %q", sql, got, want)
			}
			return
		default:
			t.Fatalf("%s: unexpected message %c", sql, kind)
		}
	}
}

func TestStorageSessionsSnapshotAndConflict(t *testing.T) {
	s := startStorageServer(t, 3, nil)
	writer, reader, contender := s.connect(t), s.connect(t), s.connect(t)
	storageQuery(t, writer, "BEGIN; "+interpmvp.SQLCreateStudents, "BEGIN", "CREATE TABLE", "T")
	storageQuery(t, reader, "BEGIN; "+countTables, "BEGIN", "columns", "0", "SELECT 1", "T")
	storageQuery(t, contender, "BEGIN; "+interpmvp.SQLCreateCourses, "BEGIN", "40001", "E")
	storageQuery(t, contender, countTables, "25P02", "E")
	storageQuery(t, writer, "COMMIT", "COMMIT", "I")
	storageQuery(t, reader, countTables, "columns", "0", "SELECT 1", "T")
	storageQuery(t, reader, "COMMIT; "+countTables, "COMMIT", "columns", "1", "SELECT 1", "I")
	storageQuery(t, contender, "ROLLBACK", "ROLLBACK", "I")

	storageQuery(t, writer, interpmvp.SQLCreateCourses+"; unknown; "+interpmvp.SQLCreateUsers, "CREATE TABLE", "0A000", "I")
	storageQuery(t, reader, countTables, "columns", "2", "SELECT 1", "I")
}

func TestDisconnectAndGracefulShutdownRollback(t *testing.T) {
	s := startStorageServer(t, 2, nil)
	writer, observer := s.connect(t), s.connect(t)
	storageQuery(t, writer, "BEGIN; "+interpmvp.SQLCreateStudents, "BEGIN", "CREATE TABLE", "T")
	writer.Close()
	select {
	case <-s.rollbacks:
	case <-time.After(2 * time.Second):
		t.Fatal("disconnected writer did not roll back")
	}
	storageQuery(t, observer, countTables, "columns", "0", "SELECT 1", "I")
	storageQuery(t, observer, "BEGIN; "+interpmvp.SQLCreateStudents, "BEGIN", "CREATE TABLE", "T")
	s.cancel()
	if err := s.wait(t); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.rollbacks:
	default:
		t.Fatal("server stopped before rollback")
	}
	reopened, err := paged.OpenStore(s.path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	txn, err := reopened.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Rollback(txn)
	if tables, err := reopened.ListTables(txn); err != nil || len(tables) != 0 {
		t.Fatalf("reopened tables %v, err %v", tables, err)
	}
}

func TestConnectionLimit(t *testing.T) {
	s := startStorageServer(t, 1, nil)
	first := s.connect(t)
	rejected := s.dial(t)
	tag, body := recvStorageFrame(t, rejected)
	if tag != 'E' || !bytes.Contains(body, []byte("C53300\x00")) {
		t.Fatalf("rejected connection received %c %q", tag, body)
	}
	storageQuery(t, first, countTables, "columns", "0", "SELECT 1", "I")
}

func TestPanicDrainsIdleAndStalledConnections(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	s := startStorageServer(t, 3, func(i *interpmvp.Interpreter) {
		i.Register("panic", func(access.CatalogView) (plan.Statement, error) {
			panic("test kernel panic")
		})
		i.Register("stall", func(access.CatalogView) (plan.Statement, error) {
			close(entered)
			<-release
			return nil, session.ErrBroken
		})
	})
	defer close(release)
	idle, stalled, trigger := s.connect(t), s.connect(t), s.connect(t)
	storageQuery(t, idle, "BEGIN", "BEGIN", "T")
	if err := writeFrame(stalled, 'Q', []byte("stall\x00")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("stalled query never began")
	}
	if err := writeFrame(trigger, 'Q', []byte("panic\x00")); err != nil {
		t.Fatal(err)
	}
	tag, body := recvStorageFrame(t, trigger)
	if tag != 'E' || !bytes.Contains(body, []byte("SFATAL\x00")) || !bytes.Contains(body, []byte("C57P01\x00")) {
		t.Fatalf("trigger received %c %q", tag, body)
	}
	if err := s.wait(t); !errors.Is(err, session.ErrBroken) {
		t.Fatalf("server returned %v", err)
	}
	var b [1]byte
	for _, conn := range []net.Conn{idle, stalled, trigger} {
		if _, err := conn.Read(b[:]); !errors.Is(err, io.EOF) {
			t.Fatalf("connection still open after server returned: %v", err)
		}
	}
	select {
	case <-s.rollbacks:
		t.Fatal("disabled store received rollback")
	default:
	}
}

func TestInvalidResultTypeDisablesInstance(t *testing.T) {
	s := startStorageServer(t, 1, func(i *interpmvp.Interpreter) {
		i.Register("invalid result", func(access.CatalogView) (plan.Statement, error) {
			return &plan.ValuesPlan{Output: plan.OutputSchema{Columns: []plan.OutputColumn{{Type: 255}}}}, nil
		})
	})
	conn := s.connect(t)
	if err := writeFrame(conn, 'Q', []byte("invalid result\x00")); err != nil {
		t.Fatal(err)
	}
	tag, body := recvStorageFrame(t, conn)
	if tag != 'E' || !bytes.Contains(body, []byte("SFATAL\x00")) || !bytes.Contains(body, []byte("C57P01\x00")) {
		t.Fatalf("unexpected response %c %q", tag, body)
	}
	if err := s.wait(t); !errors.Is(err, session.ErrBroken) {
		t.Fatalf("server returned %v", err)
	}
}

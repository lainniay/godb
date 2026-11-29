package shell

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lainniay/godb/cmd/godb/internal/render"
	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
)

type testTxn struct {
	access.Txn
	view  *session.TxnCatalog
	state execution.TxnState
}

func (t *testTxn) State() execution.TxnState {
	return t.state
}

func (t *testTxn) CatalogView() access.CatalogView {
	return t.view
}

func (t *testTxn) AccessTxn() access.Txn {
	return t.Txn
}

type testTxnManager struct {
	store  access.DataAccess
	events []string
	last   *testTxn
}

func (m *testTxnManager) Begin() (execution.TxnContext, error) {
	m.events = append(m.events, "begin")
	txn, err := m.store.Begin()
	if err != nil {
		return nil, err
	}
	m.last = &testTxn{
		Txn: txn,
		view: &session.TxnCatalog{
			Store: m.store,
			Txn:   txn,
		},
		state: execution.TxnActive,
	}
	return m.last, nil
}

func (m *testTxnManager) Commit(ctx execution.TxnContext) error {
	m.events = append(m.events, "commit")
	txn := ctx.(*testTxn)
	if err := m.store.Commit(txn.Txn); err != nil {
		return err
	}
	txn.state = execution.TxnCommitted
	return nil
}

func (m *testTxnManager) Rollback(ctx execution.TxnContext) error {
	m.events = append(m.events, "rollback")
	txn := ctx.(*testTxn)
	if err := m.store.Rollback(txn.Txn); err != nil {
		return err
	}
	txn.state = execution.TxnRolledBack
	return nil
}

func (m *testTxnManager) Abort(ctx execution.TxnContext) {
	m.events = append(m.events, "abort")
	ctx.(*testTxn).state = execution.TxnAborted
}

type compileFunc func(string, access.CatalogView) (plan.Statement, error)

func (f compileFunc) Compile(sql string, view access.CatalogView) (plan.Statement, error) {
	return f(sql, view)
}

type optimizeFunc func(plan.Plan, access.CatalogView) (plan.Plan, error)

func (f optimizeFunc) Optimize(p plan.Plan, view access.CatalogView) (plan.Plan, error) {
	return f(p, view)
}

type executeFunc func(execution.TxnContext, plan.Statement) (*execution.ExecResult, error)

func (f executeFunc) Execute(txn execution.TxnContext, stmt plan.Statement) (*execution.ExecResult, error) {
	return f(txn, stmt)
}

func (executeFunc) BuildOperator(plan.QueryPlan, *execution.ExecutionContext) (execution.Operator, error) {
	panic("unexpected BuildOperator")
}

func fixtureDriverSession(t *testing.T, onExecute func()) (*session.Session, *testTxnManager) {
	t.Helper()
	store := accessmvp.NewStore()
	mgr := &testTxnManager{
		store: store,
	}
	schema := plan.OutputSchema{
		Columns: []plan.OutputColumn{
			{
				Name: "id",
				Type: datum.TypeInt,
			},
		},
	}
	interp := compileFunc(func(sql string, view access.CatalogView) (plan.Statement, error) {
		sql = strings.TrimSpace(strings.TrimSuffix(sql, ";"))
		mgr.events = append(mgr.events, "compile "+sql)
		switch sql {
		case "BEGIN":
			return &plan.TransactionControl{
				Action: plan.TxnBegin,
			}, nil
		case "COMMIT":
			return &plan.TransactionControl{
				Action: plan.TxnCommit,
			}, nil
		case "ROLLBACK":
			return &plan.TransactionControl{
				Action: plan.TxnRollback,
			}, nil
		case "CREATE TABLE people":
			return &plan.CreateTablePlan{
				Schema: &access.TableSchema{
					Name: "people",
					Columns: []access.ColumnSchema{
						{
							Name: "id",
							Type: datum.TypeInt,
						},
					},
				},
			}, nil
		case "SELECT id FROM people":
			if _, err := view.GetTableByName("people"); err != nil {
				return nil, err
			}
			return &plan.ValuesPlan{
				Output: schema,
			}, nil
		case "DELETE FROM people":
			return &plan.DeletePlan{}, nil
		case "PANIC":
			panic("fake invariant violation")
		default:
			return nil, dberr.ErrUnsupportedOp
		}
	})
	opt := optimizeFunc(func(p plan.Plan, view access.CatalogView) (plan.Plan, error) {
		mgr.events = append(mgr.events, "optimize")
		return p, nil
	})
	exec := executeFunc(func(txn execution.TxnContext, stmt plan.Statement) (*execution.ExecResult, error) {
		mgr.events = append(mgr.events, "execute")
		var (
			res *execution.ExecResult
			err error
		)
		switch p := stmt.(type) {
		case *plan.TransactionControl:
			switch p.Action {
			case plan.TxnCommit:
				err = mgr.Commit(txn)
			case plan.TxnRollback:
				err = mgr.Rollback(txn)
			default:
				t.Fatal("BEGIN reached the executor")
			}
		case *plan.CreateTablePlan:
			_, err = store.CreateTable(txn.AccessTxn(), p.Schema)
		case *plan.ValuesPlan:
			res = &execution.ExecResult{
				Schema: schema,
			}
		case *plan.DeletePlan:
			mgr.Abort(txn)
			err = dberr.ErrDuplicateKey
		default:
			t.Fatalf("unexpected statement type %T", stmt)
		}
		if onExecute != nil {
			onExecute()
		}
		return res, err
	})
	return session.New(store, interp, opt, mgr, exec, session.StoreHooks{}, slog.New(slog.DiscardHandler)), mgr
}

func TestBatchSeparatesAutocommitStatements(t *testing.T) {
	s, mgr := fixtureDriverSession(t, nil)
	var out, diag bytes.Buffer
	d := driver{
		ctx:  context.Background(),
		sess: s,
		out:  &out,
		diag: &diag,
		output: render.Options{
			Mode:    render.ModeCSV,
			Headers: true,
		},
		timer: true,
	}
	err := d.runInput(strings.NewReader("CREATE TABLE people; SELECT id FROM people;\nDELETE FROM people; SELECT id FROM people;"), false)
	if !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("batch returned %v", err)
	}
	expected := []string{
		"begin", "compile CREATE TABLE people", "optimize", "execute", "commit",
		"begin", "compile SELECT id FROM people", "optimize", "execute", "commit",
		"begin", "compile DELETE FROM people", "optimize", "execute", "abort", "rollback",
	}
	if !reflect.DeepEqual(mgr.events, expected) {
		t.Fatalf("events = %v", mgr.events)
	}
	if out.String() != "id\n" || strings.Count(diag.String(), "Time: ") != 3 {
		t.Fatalf("stdout = %q, stderr = %q", out.String(), diag.String())
	}
	if err := s.WithCatalog(func(view access.CatalogView) error {
		_, err := view.GetTableByName("people")
		return err
	}); err != nil {
		t.Fatalf("earlier autocommit did not persist: %v", err)
	}
}

func TestDriverPromptsReflectTxnState(t *testing.T) {
	s, _ := fixtureDriverSession(t, nil)
	d := driver{
		sess: s,
	}
	if d.prompt(false) != "godb> " || d.prompt(true) != "   ...> " {
		t.Fatalf("idle prompts: %q, %q", d.prompt(false), d.prompt(true))
	}
	if _, err := s.ExecuteSQL("BEGIN"); err != nil {
		t.Fatal(err)
	}
	if d.prompt(false) != "godb[txn]> " || d.prompt(true) != "   ...> " {
		t.Fatalf("active txn prompts: %q, %q", d.prompt(false), d.prompt(true))
	}
	if _, err := s.ExecuteSQL("DELETE FROM people"); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("expected duplicate key error, got %v", err)
	}
	if d.prompt(false) != "godb[aborted]> " {
		t.Fatalf("aborted prompt: %q", d.prompt(false))
	}
	if _, err := s.ExecuteSQL("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if d.prompt(false) != "godb> " {
		t.Fatalf("post-rollback prompt: %q", d.prompt(false))
	}
}

func TestCanceledInputReleasesExplicitTransaction(t *testing.T) {
	s, mgr := fixtureDriverSession(t, nil)
	if _, err := s.ExecuteSQL("BEGIN"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := driver{
		ctx:  ctx,
		sess: s,
		out:  io.Discard,
		diag: io.Discard,
	}
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	done := make(chan error, 1)
	started := make(chan struct{})
	go func() {
		done <- d.runInput(observedReader{
			Reader:  reader,
			started: started,
		}, true)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("input did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("input did not stop")
	}
	if err := s.Shutdown(); err != nil || mgr.last.State() != execution.TxnRolledBack {
		t.Fatalf("open transaction survived shutdown: %v", err)
	}
}

type observedReader struct {
	io.Reader
	started chan struct{}
}

func (r observedReader) Read(p []byte) (int, error) {
	close(r.started)
	return r.Reader.Read(p)
}

func TestCanceledREPLDoesNotExecuteEOFTail(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, mgr := fixtureDriverSession(t, cancel)
	d := driver{
		ctx:  ctx,
		sess: s,
		out:  io.Discard,
		diag: io.Discard,
	}
	err := d.runInput(strings.NewReader("CREATE TABLE people; PANIC"), true)
	if !errors.Is(err, context.Canceled) || s.Broken() || mgr.last.State() != execution.TxnCommitted {
		t.Fatalf("EOF after cancellation: err=%v, broken=%t, events=%v", err, s.Broken(), mgr.events)
	}
}

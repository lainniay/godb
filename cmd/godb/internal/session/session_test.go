package session

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
)

type testTxn struct {
	access.Txn
	view  *TxnCatalog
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
	store     access.DataAccess
	events    []string
	last      *testTxn
	commitErr error
}

func (m *testTxnManager) Begin() (execution.TxnContext, error) {
	m.events = append(m.events, "begin")
	txn, err := m.store.Begin()
	if err != nil {
		return nil, err
	}
	m.last = &testTxn{
		Txn: txn,
		view: &TxnCatalog{
			Store: m.store,
			Txn:   txn,
		},
		state: execution.TxnActive,
	}
	return m.last, nil
}

func (m *testTxnManager) Commit(ctx execution.TxnContext) error {
	m.events = append(m.events, "commit")
	if m.commitErr != nil {
		return m.commitErr
	}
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

func fixtureSession(t *testing.T, hooks StoreHooks, logger *slog.Logger) (*Session, *testTxnManager) {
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
		if view != mgr.last.CatalogView() {
			t.Error("optimizer saw a different transaction catalog")
		}
		return p, nil
	})
	exec := executeFunc(func(txn execution.TxnContext, stmt plan.Statement) (*execution.ExecResult, error) {
		mgr.events = append(mgr.events, "execute")
		if txn != mgr.last {
			t.Error("executor saw a different transaction")
		}
		switch p := stmt.(type) {
		case *plan.TransactionControl:
			switch p.Action {
			case plan.TxnCommit:
				return nil, mgr.Commit(txn)
			case plan.TxnRollback:
				return nil, mgr.Rollback(txn)
			default:
				t.Fatal("BEGIN reached the executor")
			}
		case *plan.CreateTablePlan:
			_, err := store.CreateTable(txn.AccessTxn(), p.Schema)
			return nil, err
		case *plan.ValuesPlan:
			return &execution.ExecResult{
				Schema: schema,
			}, nil
		case *plan.DeletePlan:
			mgr.Abort(txn)
			return nil, dberr.ErrDuplicateKey
		}
		t.Fatalf("unexpected statement type %T", stmt)
		return nil, nil
	})
	return New(store, interp, opt, mgr, exec, hooks, logger), mgr
}

func TestExplicitTransactionLifecycle(t *testing.T) {
	s, mgr := fixtureSession(t, StoreHooks{}, slog.New(slog.DiscardHandler))
	for _, sql := range []string{
		"BEGIN", "CREATE TABLE people", "SELECT id FROM people",
	} {
		if _, err := s.ExecuteSQL(sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	txn := s.ActiveTxn()
	if txn != mgr.last || txn.State() != execution.TxnActive {
		t.Fatal("explicit session lost its transaction")
	}
	if _, err := s.ExecuteSQL("BEGIN"); err == nil || s.ActiveTxn() != txn {
		t.Fatalf("nested BEGIN changed the transaction: %v", err)
	}
	if _, err := s.ExecuteSQL("typo"); !errors.Is(err, dberr.ErrUnsupportedOp) || txn.State() != execution.TxnActive {
		t.Fatalf("compile error changed the transaction: %v, %v", err, txn.State())
	}
	originalOptimizer := s.opt
	s.opt = optimizeFunc(func(plan.Plan, access.CatalogView) (plan.Plan, error) {
		return nil, dberr.ErrUnsupportedOp
	})
	if _, err := s.ExecuteSQL("SELECT id FROM people"); !errors.Is(err, dberr.ErrUnsupportedOp) || txn.State() != execution.TxnActive {
		t.Fatalf("optimizer error changed the transaction: %v, %v", err, txn.State())
	}
	s.opt = originalOptimizer
	if _, err := s.ExecuteSQL("DELETE FROM people"); !errors.Is(err, dberr.ErrDuplicateKey) || txn.State() != execution.TxnAborted {
		t.Fatalf("failed plan did not abort the transaction: %v, %v", err, txn.State())
	}
	for _, sql := range []string{
		"SELECT id FROM people", "COMMIT", "BEGIN", "typo",
	} {
		if _, err := s.ExecuteSQL(sql); !errors.Is(err, dberr.ErrTxnAborted) {
			t.Fatalf("%s while aborted: %v", sql, err)
		}
	}
	if err := s.WithCatalog(func(access.CatalogView) error {
		t.Fatal("used aborted catalog")
		return nil
	}); !errors.Is(err, dberr.ErrTxnAborted) {
		t.Fatalf("aborted catalog returned %v", err)
	}

	if _, err := s.ExecuteSQL("ROLLBACK"); err != nil || s.ActiveTxn() != nil || txn.State() != execution.TxnRolledBack {
		t.Fatalf("ROLLBACK: %v, %v", err, txn.State())
	}
	if _, err := s.ExecuteSQL("SELECT id FROM people"); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("rolled back table still visible: %v", err)
	}
	for _, sql := range []string{
		"BEGIN", "CREATE TABLE people", "COMMIT", "SELECT id FROM people",
	} {
		if _, err := s.ExecuteSQL(sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if s.ActiveTxn() != nil {
		t.Fatal("successful COMMIT left an explicit transaction")
	}
	if _, err := s.ExecuteSQL("COMMIT"); err == nil {
		t.Fatal("COMMIT succeeded without an explicit transaction")
	}
}

func TestSessionStopsUsingFailedInstance(t *testing.T) {
	for _, failure := range []string{
		"panic", "commit uncertain",
	} {
		t.Run(failure, func(t *testing.T) {
			var log bytes.Buffer
			closed := 0
			s, mgr := fixtureSession(t, StoreHooks{
				Close: func() error {
					closed++
					return nil
				},
			}, slog.New(slog.NewTextHandler(&log, nil)))

			sql := "PANIC"
			if failure == "commit uncertain" {
				sql = "CREATE TABLE people"
				mgr.commitErr = dberr.ErrCommitUncertain
			}
			_, err := s.ExecuteSQL(sql)
			if !errors.Is(err, ErrBroken) || closed != 1 {
				t.Fatalf("request returned %v, closed %d times", err, closed)
			}
			if failure == "panic" {
				if !strings.Contains(log.String(), "fake invariant violation") || !strings.Contains(log.String(), "runtime/debug.Stack") {
					t.Fatalf("missing stack log: %s", &log)
				}
			} else if !errors.Is(err, dberr.ErrCommitUncertain) {
				t.Fatalf("lost uncertain commit error: %v", err)
			}
			events := len(mgr.events)
			if _, err := s.ExecuteSQL("ROLLBACK"); !errors.Is(err, ErrBroken) {
				t.Fatalf("broken session returned %v", err)
			}
			if _, err := s.Explain("BEGIN"); !errors.Is(err, ErrBroken) {
				t.Fatalf("explain on broken session returned %v", err)
			}
			if err := s.Shutdown(); err != nil || len(mgr.events) != events || closed != 1 {
				t.Fatalf("broken session reused its dependencies: %v, %v, closed %d times", err, mgr.events, closed)
			}
		})
	}
}

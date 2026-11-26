package exectest

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	interpmvp "github.com/lainniay/godb/internal/interpreter/mvp"
)

func newTestEnv(
	newTxnMgr TxnManagerFactory,
	newExec ExecutorFactory,
) (*accessmvp.Store, *interpmvp.Interpreter, execution.TxnManager, execution.Executor) {
	store := accessmvp.NewStore()
	interp := interpmvp.NewInterpreter()
	txnMgr := newTxnMgr(store)
	exec := newExec(store, txnMgr)
	return store, interp, txnMgr, exec
}

func studentsSchema() *access.TableSchema {
	return &access.TableSchema{
		Name: "students",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name:    "name",
				Type:    datum.TypeText,
				NotNull: true,
			},
		},
	}
}

func execSQL(
	t *testing.T,
	interp *interpmvp.Interpreter,
	txnMgr execution.TxnManager,
	exec execution.Executor,
	sql string,
) *execution.ExecResult {
	t.Helper()
	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed for %q: %v", sql, err)
	}
	stmt, err := interp.Compile(sql, txn.CatalogView())
	if err != nil {
		_ = txnMgr.Rollback(txn)
		t.Fatalf("Compile(%q) failed: %v", sql, err)
	}
	res, err := exec.Execute(txn, stmt)
	if err != nil {
		_ = txnMgr.Rollback(txn)
		t.Fatalf("Execute(%q) failed: %v", sql, err)
	}
	if err := txnMgr.Commit(txn); err != nil {
		t.Fatalf("Commit failed for %q: %v", sql, err)
	}
	return res
}

func assertTableExists(t *testing.T, txnMgr execution.TxnManager, name string, wantExists bool) {
	t.Helper()
	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer txnMgr.Rollback(txn)

	_, err = txn.CatalogView().GetTableByName(name)
	if wantExists && err != nil {
		t.Fatalf("expected table %q to exist, got %v", name, err)
	}
	if !wantExists && !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("expected table %q not found, got %v", name, err)
	}
}

func formatTestRow(row datum.Row) string {
	parts := make([]string, len(row))
	for i, v := range row {
		if v.IsNil || v.Type == datum.TypeNull {
			parts[i] = "NULL"
			continue
		}
		switch v.Type {
		case datum.TypeInt:
			parts[i] = fmt.Sprintf("int(%d)", v.Int)
		case datum.TypeFloat:
			parts[i] = fmt.Sprintf("float(%.4f)", v.Float)
		case datum.TypeText:
			parts[i] = fmt.Sprintf("text(%q)", v.Text)
		case datum.TypeBool:
			parts[i] = fmt.Sprintf("bool(%v)", v.Bool)
		default:
			parts[i] = "unknown"
		}
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func assertRowsMatchUnordered(t *testing.T, got []datum.Row, want []datum.Row) {
	t.Helper()
	gotKeys := make([]string, len(got))
	for i, r := range got {
		gotKeys[i] = formatTestRow(r)
	}
	wantKeys := make([]string, len(want))
	for i, r := range want {
		wantKeys[i] = formatTestRow(r)
	}
	slices.Sort(gotKeys)
	slices.Sort(wantKeys)
	if !slices.Equal(gotKeys, wantKeys) {
		t.Fatalf("rows mismatch:\ngot:  %v\nwant: %v", gotKeys, wantKeys)
	}
}

func assertFloatClose(t *testing.T, got datum.Value, want float64) {
	t.Helper()
	if got.IsNil || got.Type != datum.TypeFloat || math.Abs(got.Float-want) > 1e-9 {
		t.Fatalf("expected float %v, got %+v", want, got)
	}
}

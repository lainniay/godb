package interpreter_test

import (
	"errors"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
	"github.com/lainniay/godb/internal/interpreter/interptest"
)

type testCatalogView struct {
	store access.DataAccess
	txn   access.Txn
}

func (v testCatalogView) GetTableByName(name string) (*access.TableSchema, error) {
	return v.store.GetTableByName(v.txn, name)
}

func (v testCatalogView) GetTableByID(id access.TableID) (*access.TableSchema, error) {
	return v.store.GetTableByID(v.txn, id)
}

func (v testCatalogView) ListTables() ([]*access.TableSchema, error) {
	return v.store.ListTables(v.txn)
}

func TestInterpreterContractSuite(t *testing.T) {
	interptest.RunSuite(t, interpreter.NewInterpreter())
}

func TestInterpreterMixedNumericAndInsertExpr(t *testing.T) {
	store := accessmvp.NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer store.Rollback(txn)

	interp := interpreter.NewInterpreter()
	catalog := testCatalogView{store: store, txn: txn}

	createStmt, err := interp.Compile("CREATE TABLE items (id INT PRIMARY KEY, age INT, score FLOAT)", catalog)
	if err != nil {
		t.Fatalf("Compile CREATE TABLE failed: %v", err)
	}
	if _, err := store.CreateTable(txn, createStmt.(*plan.CreateTablePlan).Schema); err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}

	selStmt, err := interp.Compile("SELECT score + 1, 2 * score FROM items WHERE score > 80 AND age = 20.0", catalog)
	if err != nil {
		t.Fatalf("Compile mixed numeric SELECT failed: %v", err)
	}
	proj, ok := selStmt.(*plan.ProjectPlan)
	if !ok {
		t.Fatalf("expected ProjectPlan, got %T", selStmt)
	}
	if proj.OutputSchema().Columns[0].Type != datum.TypeFloat || proj.OutputSchema().Columns[1].Type != datum.TypeFloat {
		t.Fatalf("expected FLOAT output columns, got %+v", proj.OutputSchema().Columns)
	}

	opt := interpreter.NewOptimizer()
	optimized, err := opt.Optimize(proj, catalog)
	if err != nil {
		t.Fatalf("Optimize failed: %v", err)
	}
	if _, ok := optimized.(*plan.ProjectPlan); !ok {
		t.Fatalf("expected *plan.ProjectPlan after Optimize, got %T", optimized)
	}

	insStmt, err := interp.Compile("INSERT INTO items VALUES (1 + 2, -(10 + 5), 90.0 + 5)", catalog)
	if err != nil {
		t.Fatalf("Compile INSERT VALUES with expressions failed: %v", err)
	}
	ins, ok := insStmt.(*plan.InsertPlan)
	if !ok {
		t.Fatalf("expected InsertPlan, got %T", insStmt)
	}
	vals, ok := ins.Input.(*plan.ValuesPlan)
	if !ok || len(vals.Rows) != 1 || len(vals.Rows[0]) != 3 {
		t.Fatalf("unexpected ValuesPlan: %#v", ins.Input)
	}
	if vals.Rows[0][2].ResultType() != datum.TypeFloat {
		t.Fatalf("expected FLOAT expression for score, got %s", vals.Rows[0][2].ResultType())
	}
}

func TestInterpreterConstantSelectQuotedIDsAndCompositePK(t *testing.T) {
	store := accessmvp.NewStore()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)
	interp := interpreter.NewInterpreter()
	opt := interpreter.NewOptimizer()

	runSQL := func(txn execution.TxnContext, sql string) (*execution.ExecResult, error) {
		stmt, err := interp.Compile(sql, txn.CatalogView())
		if err != nil {
			return nil, err
		}
		if p, ok := stmt.(plan.Plan); ok {
			p, err = opt.Optimize(p, txn.CatalogView())
			if err != nil {
				return nil, err
			}
			stmt = p
		}
		return exec.Execute(txn, stmt)
	}

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer txnMgr.Rollback(txn)

	res, err := runSQL(txn, "SELECT 1 + 2 AS total, 'ok', TRUE, NULL")
	if err != nil {
		t.Fatalf("constant SELECT failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Schema.Columns[0].Name != "total" || res.Rows[0][0] != datum.IntValue(3) || res.Rows[0][1] != datum.TextValue("ok") || res.Rows[0][2] != datum.BoolValue(true) || !res.Rows[0][3].IsNull() {
		t.Fatalf("unexpected constant SELECT result: schema=%+v rows=%+v", res.Schema, res.Rows)
	}

	if _, err := runSQL(txn, `CREATE TABLE "order" ("id" INT NOT NULL, "select" TEXT NOT NULL DEFAULT 'O''Brien', "a""b" INT, PRIMARY KEY ("id"))`); err != nil {
		t.Fatalf("quoted DDL failed: %v", err)
	}
	if _, err := runSQL(txn, `INSERT INTO "order" ("id", "a""b") VALUES (1, 42)`); err != nil {
		t.Fatalf("quoted INSERT failed: %v", err)
	}
	res, err = runSQL(txn, `SELECT "select", "a""b" FROM "order" WHERE "id" = 1`)
	if err != nil {
		t.Fatalf("quoted SELECT failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0] != datum.TextValue("O'Brien") || res.Rows[0][1] != datum.IntValue(42) {
		t.Fatalf("unexpected quoted SELECT rows: %+v", res.Rows)
	}

	if _, err := runSQL(txn, `CREATE TABLE pairs ("a" INT NOT NULL, "b" INT NOT NULL, val TEXT, PRIMARY KEY ("a", "b"))`); err != nil {
		t.Fatalf("composite PK DDL failed: %v", err)
	}
	if _, err := runSQL(txn, `INSERT INTO pairs VALUES (1, 1, 'x'), (1, 2, 'y')`); err != nil {
		t.Fatalf("composite PK INSERT failed: %v", err)
	}
	if _, err := interp.Compile(`INSERT INTO pairs VALUES (NULL, 3, 'z')`, txn.CatalogView()); !errors.Is(err, dberr.ErrNotNullViolation) {
		t.Fatalf("expected ErrNotNullViolation for composite PK NULL, got %v", err)
	}
	if _, err := interp.Compile(`CREATE TABLE bad (id INT PRIMARY KEY, PRIMARY KEY (id))`, txn.CatalogView()); err == nil {
		t.Fatal("expected error for duplicate PRIMARY KEY constraint")
	}
	if _, err := interp.Compile(`SELECT "" FROM "order"`, txn.CatalogView()); err == nil {
		t.Fatal("expected error for empty quoted identifier")
	}
	if _, err := runSQL(txn, `INSERT INTO pairs VALUES (1, 1, 'dup')`); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey for duplicate composite PK, got %v", err)
	}
}

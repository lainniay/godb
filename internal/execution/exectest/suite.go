package exectest

import (
	"errors"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	interpmvp "github.com/lainniay/godb/internal/interpreter/mvp"
)

type TxnManagerFactory func(store access.DataAccess) execution.TxnManager

type ExecutorFactory func(store access.DataAccess, txnMgr execution.TxnManager) execution.Executor

func RunSuite(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	t.Helper()
	if newTxnMgr == nil {
		t.Fatal("TxnManagerFactory must not be nil")
	}
	if newExec == nil {
		t.Fatal("ExecutorFactory must not be nil")
	}

	t.Run("TxnManager/CommitAndVisibility", func(t *testing.T) {
		testTxnManagerCommitAndVisibility(t, newTxnMgr)
	})
	t.Run("TxnManager/AbortAndRollback", func(t *testing.T) {
		testTxnManagerAbortAndRollback(t, newTxnMgr)
	})
	t.Run("Executor/DDL", func(t *testing.T) {
		testDDL(t, newTxnMgr, newExec)
	})
	t.Run("Executor/BasicCRUDAndExpressions", func(t *testing.T) {
		testBasicCRUDAndExpressions(t, newTxnMgr, newExec)
	})
	t.Run("Executor/ThreeValuedLogic", func(t *testing.T) {
		testThreeValuedLogic(t, newTxnMgr, newExec)
	})
	t.Run("Executor/MutationAndMaterialize", func(t *testing.T) {
		testMutationAndMaterialize(t, newTxnMgr, newExec)
	})
	t.Run("Executor/TransactionAbortAndRollback", func(t *testing.T) {
		testTransactionAbortAndRollback(t, newTxnMgr, newExec)
	})
	t.Run("Executor/SortAndLimit", func(t *testing.T) {
		testSortAndLimit(t, newTxnMgr, newExec)
	})
	t.Run("Executor/Join", func(t *testing.T) {
		testJoin(t, newTxnMgr, newExec)
	})
	t.Run("Executor/AggregateAndHaving", func(t *testing.T) {
		testAggregateAndHaving(t, newTxnMgr, newExec)
	})
	t.Run("Executor/IndexesAndIndexScan", func(t *testing.T) {
		testIndexesAndIndexScan(t, newTxnMgr, newExec)
	})
}

func testTxnManagerCommitAndVisibility(t *testing.T, newTxnMgr TxnManagerFactory) {
	store := accessmvp.NewStore()
	txnMgr := newTxnMgr(store)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if txn.ID() == 0 || txn.State() != execution.TxnActive || txn.CatalogView() == nil || txn.AccessTxn() == nil {
		t.Fatalf("unexpected initial TxnContext: id=%d state=%d", txn.ID(), txn.State())
	}

	if _, err := store.CreateTable(txn.AccessTxn(), studentsSchema()); err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}

	tbl, err := txn.CatalogView().GetTableByName("students")
	if err != nil || tbl.Name != "students" {
		t.Fatalf("expected uncommitted table visible in own CatalogView: tbl=%+v err=%v", tbl, err)
	}

	if err := txnMgr.Commit(txn); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if txn.State() != execution.TxnCommitted {
		t.Fatalf("expected TxnCommitted, got %d", txn.State())
	}

	if _, err := txn.CatalogView().GetTableByName("students"); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed from CatalogView after Commit, got %v", err)
	}
	if err := txnMgr.Commit(txn); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed on second Commit, got %v", err)
	}
	if err := txnMgr.Rollback(txn); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed on Rollback after Commit, got %v", err)
	}

	txn2, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin txn2 failed: %v", err)
	}
	defer txnMgr.Rollback(txn2)

	if _, err := txn2.CatalogView().GetTableByName("students"); err != nil {
		t.Fatalf("expected committed table visible in txn2: %v", err)
	}
}

func testTxnManagerAbortAndRollback(t *testing.T, newTxnMgr TxnManagerFactory) {
	store := accessmvp.NewStore()
	txnMgr := newTxnMgr(store)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	if _, err := store.CreateTable(txn.AccessTxn(), studentsSchema()); err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}

	txnMgr.Abort(txn)
	if txn.State() != execution.TxnAborted {
		t.Fatalf("expected TxnAborted, got %d", txn.State())
	}

	if _, err := txn.CatalogView().GetTableByName("students"); !errors.Is(err, dberr.ErrTxnAborted) {
		t.Fatalf("expected ErrTxnAborted from CatalogView, got %v", err)
	}
	if err := txnMgr.Commit(txn); !errors.Is(err, dberr.ErrTxnAborted) {
		t.Fatalf("expected ErrTxnAborted on Commit, got %v", err)
	}

	if err := txnMgr.Rollback(txn); err != nil {
		t.Fatalf("Rollback from TxnAborted failed: %v", err)
	}
	if txn.State() != execution.TxnRolledBack {
		t.Fatalf("expected TxnRolledBack, got %d", txn.State())
	}

	txn2, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin txn2 failed: %v", err)
	}
	defer txnMgr.Rollback(txn2)

	if _, err := txn2.CatalogView().GetTableByName("students"); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("expected rolled-back table not visible in txn2, got %v", err)
	}
}

func testDDL(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudentsIfNotExists)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateUsers)
	assertTableExists(t, txnMgr, "students", true)
	assertTableExists(t, txnMgr, "users", true)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLAlterAddGrade)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLAlterRenameGradeToLevel)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLAlterDropLevel)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLAlterAddActiveDefault)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	tbl, err := txn.CatalogView().GetTableByName("students")
	if err != nil {
		t.Fatalf("GetTableByName failed: %v", err)
	}
	if len(tbl.Columns) != 5 || tbl.Columns[4].Name != "active" || tbl.Columns[4].Type != datum.TypeBool {
		t.Fatalf("unexpected columns after ALTER TABLE: %+v", tbl.Columns)
	}
	renameStmt, err := interp.Compile(interpmvp.SQLAlterRenameStudentsToPupil, txn.CatalogView())
	if err != nil {
		t.Fatalf("Compile rename failed: %v", err)
	}
	if _, err := exec.Execute(txn, renameStmt); err != nil {
		t.Fatalf("Execute rename failed: %v", err)
	}
	if _, err := txn.CatalogView().GetTableByName("pupils"); err != nil {
		t.Fatalf("expected pupils visible inside txn: %v", err)
	}
	if err := txnMgr.Rollback(txn); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLDropStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLDropStudentsIfExists)
	assertTableExists(t, txnMgr, "students", false)
}

func testBasicCRUDAndExpressions(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)

	ins1 := execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertStudents)
	if ins1.RowsAffected != 4 {
		t.Fatalf("expected RowsAffected=4, got %d", ins1.RowsAffected)
	}

	ins2 := execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertPartialCols)
	if ins2.RowsAffected != 1 {
		t.Fatalf("expected RowsAffected=1, got %d", ins2.RowsAffected)
	}

	all := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectAll)
	if len(all.Rows) != 5 {
		t.Fatalf("expected 5 rows from SELECT *, got %d", len(all.Rows))
	}

	adults := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectAdults)
	assertRowsMatchUnordered(t, adults.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.IntValue(20),
		},
		{
			datum.TextValue("Dave"),
			datum.IntValue(20),
		},
	})

	arith := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectArithmeticAndNeg)
	if len(arith.Schema.Columns) != 3 || arith.Schema.Columns[1].Name != "neg_age" || arith.Schema.Columns[2].Name != "adjusted" {
		t.Fatalf("unexpected arithmetic output schema: %+v", arith.Schema.Columns)
	}
	assertRowsMatchUnordered(t, arith.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.IntValue(-20),
			datum.FloatValue(34.2),
		},
		{
			datum.TextValue("Bob"),
			datum.IntValue(-17),
			datum.FloatValue(24.8),
		},
		{
			datum.TextValue("Carol"),
			datum.NullValue(),
			datum.FloatValue(31.2),
		},
	})
}

func testThreeValuedLogic(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertStudents)

	nullRows := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectNullAge)
	assertRowsMatchUnordered(t, nullRows.Rows, []datum.Row{
		{
			datum.TextValue("Carol"),
		},
	})

	notNullRows := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectNotNullAge)
	assertRowsMatchUnordered(t, notNullRows.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
		},
		{
			datum.TextValue("Bob"),
		},
		{
			datum.TextValue("Dave"),
		},
	})

	nullEqRows := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectNullEqNull)
	if len(nullEqRows.Rows) != 0 {
		t.Fatalf("expected 0 rows for age = NULL, got %d", len(nullEqRows.Rows))
	}

	complexRows := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectComplexWhere)
	assertRowsMatchUnordered(t, complexRows.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.IntValue(21),
		},
		{
			datum.TextValue("Carol"),
			datum.NullValue(),
		},
		{
			datum.TextValue("Dave"),
			datum.IntValue(21),
		},
	})
}

func testMutationAndMaterialize(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertStudents)

	updAlice := execSQL(t, interp, txnMgr, exec, interpmvp.SQLUpdateAlice)
	if updAlice.RowsAffected != 1 {
		t.Fatalf("expected RowsAffected=1 for Alice update, got %d", updAlice.RowsAffected)
	}

	updH := execSQL(t, interp, txnMgr, exec, interpmvp.SQLUpdateHalloween)
	if updH.RowsAffected != 3 {
		t.Fatalf("expected RowsAffected=3 for Halloween update, got %d", updH.RowsAffected)
	}

	afterUpd := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectAll)
	assertRowsMatchUnordered(t, afterUpd.Rows, []datum.Row{
		{
			datum.IntValue(1),
			datum.TextValue("Alice"),
			datum.IntValue(31),
			datum.FloatValue(98.0),
		},
		{
			datum.IntValue(2),
			datum.TextValue("Bob"),
			datum.IntValue(27),
			datum.FloatValue(72.0),
		},
		{
			datum.IntValue(3),
			datum.TextValue("Carol"),
			datum.NullValue(),
			datum.FloatValue(88.0),
		},
		{
			datum.IntValue(4),
			datum.TextValue("Dave"),
			datum.IntValue(30),
			datum.NullValue(),
		},
	})

	_, interp2, txnMgr2, exec2 := newTestEnv(newTxnMgr, newExec)
	execSQL(t, interp2, txnMgr2, exec2, interpmvp.SQLCreateStudents)
	execSQL(t, interp2, txnMgr2, exec2, interpmvp.SQLInsertStudents)

	delRes := execSQL(t, interp2, txnMgr2, exec2, interpmvp.SQLDeleteMinors)
	if delRes.RowsAffected != 1 {
		t.Fatalf("expected RowsAffected=1 for DELETE minors, got %d", delRes.RowsAffected)
	}

	selfInsRes := execSQL(t, interp2, txnMgr2, exec2, interpmvp.SQLInsertSelfSelect)
	if selfInsRes.RowsAffected != 3 {
		t.Fatalf("expected RowsAffected=3 for self INSERT SELECT, got %d", selfInsRes.RowsAffected)
	}

	finalRows := execSQL(t, interp2, txnMgr2, exec2, interpmvp.SQLSelectAll)
	if len(finalRows.Rows) != 6 {
		t.Fatalf("expected 6 rows after self INSERT SELECT, got %d", len(finalRows.Rows))
	}
}

func testTransactionAbortAndRollback(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	createStmt, err := interp.Compile(interpmvp.SQLCreateStudents, txn.CatalogView())
	if err != nil {
		t.Fatalf("Compile CREATE TABLE failed: %v", err)
	}
	if _, err := exec.Execute(txn, createStmt); err != nil {
		t.Fatalf("Execute CREATE TABLE failed: %v", err)
	}

	insertStmt, err := interp.Compile(interpmvp.SQLInsertStudents, txn.CatalogView())
	if err != nil {
		t.Fatalf("Compile INSERT failed: %v", err)
	}
	if _, err := exec.Execute(txn, insertStmt); err != nil {
		t.Fatalf("Execute INSERT failed: %v", err)
	}

	selectStmt, err := interp.Compile(interpmvp.SQLSelectAdults, txn.CatalogView())
	if err != nil {
		t.Fatalf("Compile SELECT failed: %v", err)
	}

	dupStmt, err := interp.Compile(interpmvp.SQLInsertDuplicatePK, txn.CatalogView())
	if err != nil {
		t.Fatalf("Compile duplicate INSERT failed: %v", err)
	}
	_, err = exec.Execute(txn, dupStmt)
	if !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey, got %v", err)
	}
	if txn.State() != execution.TxnAborted {
		t.Fatalf("expected TxnAborted, got %d", txn.State())
	}

	if _, err := exec.Execute(txn, selectStmt); !errors.Is(err, dberr.ErrTxnAborted) {
		t.Fatalf("expected ErrTxnAborted on subsequent Execute, got %v", err)
	}
	if err := txnMgr.Commit(txn); !errors.Is(err, dberr.ErrTxnAborted) {
		t.Fatalf("expected ErrTxnAborted on Commit, got %v", err)
	}

	rollbackStmt, err := interp.Compile(interpmvp.SQLRollback, nil)
	if err != nil {
		t.Fatalf("Compile ROLLBACK failed: %v", err)
	}
	if _, err := exec.Execute(txn, rollbackStmt); err != nil {
		t.Fatalf("Execute ROLLBACK failed: %v", err)
	}
	if _, ok := rollbackStmt.(*plan.TransactionControl); !ok {
		t.Fatalf("expected TransactionControl")
	}
	if txn.State() != execution.TxnRolledBack {
		t.Fatalf("expected TxnRolledBack, got %d", txn.State())
	}

	assertTableExists(t, txnMgr, "students", false)
}

func testSortAndLimit(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertStudents)

	res := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectSortLimit)
	if len(res.Schema.Columns) != 1 || res.Schema.Columns[0].Name != "name" {
		t.Fatalf("unexpected SortLimit output schema: %+v", res.Schema.Columns)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 rows from ORDER BY DESC LIMIT 2 OFFSET 1, got %d", len(res.Rows))
	}
	if res.Rows[0][0].Text != "Carol" || res.Rows[1][0].Text != "Bob" {
		t.Fatalf("expected [Carol, Bob], got [%s, %s]", res.Rows[0][0].Text, res.Rows[1][0].Text)
	}
}

func testJoin(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateCourses)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertCourses)

	innerRes := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectInnerJoin)
	assertRowsMatchUnordered(t, innerRes.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.TextValue("Databases"),
		},
		{
			datum.TextValue("Alice"),
			datum.TextValue("OS"),
		},
		{
			datum.TextValue("Bob"),
			datum.TextValue("Algorithms"),
		},
	})

	leftRes := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectLeftJoin)
	assertRowsMatchUnordered(t, leftRes.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.TextValue("Databases"),
		},
		{
			datum.TextValue("Alice"),
			datum.TextValue("OS"),
		},
		{
			datum.TextValue("Bob"),
			datum.TextValue("Algorithms"),
		},
		{
			datum.TextValue("Carol"),
			datum.NullValue(),
		},
		{
			datum.TextValue("Dave"),
			datum.NullValue(),
		},
	})

	aliasRes := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectAliasJoin)
	if len(aliasRes.Schema.Columns) != 2 || aliasRes.Schema.Columns[0].Name != "student_name" || aliasRes.Schema.Columns[1].Name != "course_title" {
		t.Fatalf("unexpected join alias schema: %+v", aliasRes.Schema.Columns)
	}
	assertRowsMatchUnordered(t, aliasRes.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.TextValue("Databases"),
		},
		{
			datum.TextValue("Alice"),
			datum.TextValue("OS"),
		},
	})
}

func testAggregateAndHaving(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertStudents)

	havingRes := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectGroupByHaving)
	if len(havingRes.Rows) != 1 {
		t.Fatalf("expected 1 group with COUNT(*) > 1, got %d", len(havingRes.Rows))
	}
	if havingRes.Rows[0][0].Int != 20 || havingRes.Rows[0][1].Int != 2 {
		t.Fatalf("unexpected HAVING group key/count: %+v", havingRes.Rows[0])
	}
	assertFloatClose(t, havingRes.Rows[0][2], 95.5)
	assertFloatClose(t, havingRes.Rows[0][3], 95.5)

	aggAllRes := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectAggAll)
	if len(aggAllRes.Schema.Columns) != 6 || aggAllRes.Schema.Columns[1].Name != "cnt" || aggAllRes.Schema.Columns[2].Name != "total" {
		t.Fatalf("unexpected aggregate output schema: %+v", aggAllRes.Schema.Columns)
	}
	assertRowsMatchUnordered(t, aggAllRes.Rows, []datum.Row{
		{
			datum.IntValue(20),
			datum.IntValue(2),
			datum.FloatValue(95.5),
			datum.FloatValue(95.5),
			datum.FloatValue(95.5),
			datum.FloatValue(95.5),
		},
		{
			datum.IntValue(17),
			datum.IntValue(1),
			datum.FloatValue(72.0),
			datum.FloatValue(72.0),
			datum.FloatValue(72.0),
			datum.FloatValue(72.0),
		},
		{
			datum.NullValue(),
			datum.IntValue(1),
			datum.FloatValue(88.0),
			datum.FloatValue(88.0),
			datum.FloatValue(88.0),
			datum.FloatValue(88.0),
		},
	})
}

func testIndexesAndIndexScan(t *testing.T, newTxnMgr TxnManagerFactory, newExec ExecutorFactory) {
	_, interp, txnMgr, exec := newTestEnv(newTxnMgr, newExec)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateStudents)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLInsertStudents)

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLDropIndexAgeIfExists)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateIndexAge)

	rangeRes := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectIndexScanAge)
	assertRowsMatchUnordered(t, rangeRes.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.IntValue(20),
		},
		{
			datum.TextValue("Dave"),
			datum.IntValue(20),
		},
	})

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLUpdateAlice)
	afterAlice := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectIndexScanAge)
	assertRowsMatchUnordered(t, afterAlice.Rows, []datum.Row{
		{
			datum.TextValue("Alice"),
			datum.IntValue(21),
		},
		{
			datum.TextValue("Dave"),
			datum.IntValue(20),
		},
	})

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLUpdateHalloween)
	afterHalloween := execSQL(t, interp, txnMgr, exec, interpmvp.SQLSelectIndexScanAge)
	if len(afterHalloween.Rows) != 0 {
		t.Fatalf("expected 0 rows in [18, 25] after update, got %d", len(afterHalloween.Rows))
	}

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLCreateUniqueIndexName)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	dupNameStmt, err := interp.Compile(interpmvp.SQLInsertSelfSelect, txn.CatalogView())
	if err != nil {
		_ = txnMgr.Rollback(txn)
		t.Fatalf("Compile self insert failed: %v", err)
	}
	if _, err := exec.Execute(txn, dupNameStmt); !errors.Is(err, dberr.ErrDuplicateKey) {
		_ = txnMgr.Rollback(txn)
		t.Fatalf("expected ErrDuplicateKey from unique secondary index, got %v", err)
	}
	if txn.State() != execution.TxnAborted {
		t.Fatalf("expected TxnAborted after unique index violation, got %d", txn.State())
	}
	if err := txnMgr.Rollback(txn); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}

	execSQL(t, interp, txnMgr, exec, interpmvp.SQLDropIndexAgeIfExists)
	execSQL(t, interp, txnMgr, exec, interpmvp.SQLDropIndexAgeIfExists)
}

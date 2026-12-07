package interptest

import (
	"errors"
	"fmt"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

type suiteCatalogView struct {
	store access.DataAccess
	txn   access.Txn
}

func (v *suiteCatalogView) GetTableByName(name string) (*access.TableSchema, error) {
	return v.store.GetTableByName(v.txn, name)
}

func (v *suiteCatalogView) GetTableByID(id access.TableID) (*access.TableSchema, error) {
	return v.store.GetTableByID(v.txn, id)
}

func (v *suiteCatalogView) ListTables() ([]*access.TableSchema, error) {
	return v.store.ListTables(v.txn)
}

type suiteEnv struct {
	store    access.DataAccess
	txn      access.Txn
	catalog  *suiteCatalogView
	students *access.TableSchema
	courses  *access.TableSchema
}

func setupEnv(t *testing.T, interp interpreter.Interpreter) *suiteEnv {
	t.Helper()
	store := accessmvp.NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Rollback(txn)
	})

	cv := &suiteCatalogView{
		store: store,
		txn:   txn,
	}

	createStudentsSQL := "CREATE TABLE students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT)"
	stmt, err := interp.Compile(createStudentsSQL, cv)
	if err != nil {
		t.Fatalf("Compile(%q) failed: %v", createStudentsSQL, err)
	}
	createStudents, ok := stmt.(*plan.CreateTablePlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.CreateTablePlan, got %T", createStudentsSQL, stmt)
	}
	studentsTbl, err := store.CreateTable(txn, createStudents.Schema)
	if err != nil {
		t.Fatalf("CreateTable students failed: %v", err)
	}

	createCoursesSQL := "CREATE TABLE courses (id INT PRIMARY KEY, student_id INT NOT NULL, title TEXT NOT NULL)"
	stmt, err = interp.Compile(createCoursesSQL, cv)
	if err != nil {
		t.Fatalf("Compile(%q) failed: %v", createCoursesSQL, err)
	}
	createCourses, ok := stmt.(*plan.CreateTablePlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.CreateTablePlan, got %T", createCoursesSQL, stmt)
	}
	coursesTbl, err := store.CreateTable(txn, createCourses.Schema)
	if err != nil {
		t.Fatalf("CreateTable courses failed: %v", err)
	}

	return &suiteEnv{
		store:    store,
		txn:      txn,
		catalog:  cv,
		students: studentsTbl,
		courses:  coursesTbl,
	}
}

func printAllCases() {
	groups := [][]string{
		{
			"-- 0. Pre-check cleanup",
			"DROP TABLE IF EXISTS students;",
		},
		{
			"-- 1. Schema and index creation",
			"BEGIN;",
			"CREATE TABLE students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT);",
			"CREATE TABLE IF NOT EXISTS students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT);",
			"CREATE TABLE courses (id INT PRIMARY KEY, student_id INT NOT NULL, title TEXT NOT NULL);",
			"CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, active BOOL NOT NULL DEFAULT TRUE);",
			"CREATE INDEX idx_students_age ON students (age);",
			"CREATE UNIQUE INDEX idx_students_name ON students (name);",
			"COMMIT;",
		},
		{
			"-- 2. Seed initial rows",
			"BEGIN;",
			"INSERT INTO students VALUES (1, 'Alice', 20, 95.5), (2, 'Bob', 17, 72.0), (3, 'Carol', NULL, 88.0), (4, 'Dave', 20, NULL);",
			"INSERT INTO students (id, name) VALUES (5, 'Eve');",
			"INSERT INTO courses VALUES (101, 1, 'Databases'), (102, 1, 'OS'), (103, 2, 'Algorithms');",
			"COMMIT;",
		},
		{
			"-- 3. Queries (filtering, 3-valued NULL logic, expressions, sort/limit, joins, aggregates, index range, SQL comments)",
			"SELECT * FROM students; -- full table scan",
			"SELECT /* projected columns */ name, age FROM students WHERE age > 18;",
			"SELECT name, age + 1 FROM students WHERE (age >= 18 AND score > 80.0) OR NOT (name = 'Bob');",
			"SELECT name, -age AS neg_age, (score - 10.0) * 2.0 / 5.0 AS adjusted FROM students WHERE score != 0.0;",
			"SELECT name FROM students WHERE age IS NULL;",
			"SELECT name FROM students WHERE age IS NOT NULL;",
			"SELECT name FROM students WHERE age = NULL;",
			"SELECT name FROM students ORDER BY score DESC LIMIT 2 OFFSET 1;",
			"SELECT students.name, courses.title FROM students INNER JOIN courses ON students.id = courses.student_id;",
			"SELECT students.name, courses.title FROM students LEFT JOIN courses ON students.id = courses.student_id;",
			"SELECT s.name AS student_name, c.title AS course_title FROM students AS s INNER JOIN courses AS c ON s.id = c.student_id WHERE s.name != 'Bob';",
			"SELECT age, COUNT(*), AVG(score), MAX(score) FROM students GROUP BY age HAVING COUNT(*) > 1;",
			"SELECT age, COUNT(*) AS cnt, SUM(score) AS total, AVG(score) AS avg_score, MIN(score) AS min_score, MAX(score) AS max_score FROM students GROUP BY age;",
			"SELECT name, age FROM students WHERE age >= 18 AND age <= 25;",
		},
		{
			"-- 4. Mutations with Materialize read-write isolation",
			"BEGIN;",
			"UPDATE students SET age = age + 1, score = score + 2.5 WHERE name = 'Alice';",
			"UPDATE students SET age = age + 10 WHERE age < 25;",
			"DELETE FROM students WHERE age < 18;",
			"INSERT INTO students SELECT id + 100, name, age, score FROM students;",
			"COMMIT;",
		},
		{
			"-- 5. Duplicate PK failure and rollback",
			"BEGIN;",
			"INSERT INTO students VALUES (1, 'Dup', 30, 50.0);",
			"ROLLBACK;",
		},
		{
			"-- 6. Schema evolution and rollback",
			"BEGIN;",
			"ALTER TABLE students ADD COLUMN grade TEXT;",
			"ALTER TABLE students RENAME COLUMN grade TO level;",
			"ALTER TABLE students DROP COLUMN level;",
			"ALTER TABLE students ADD COLUMN active BOOL NOT NULL DEFAULT TRUE;",
			"DROP INDEX IF EXISTS idx_students_age;",
			"ALTER TABLE students RENAME TO pupils;",
			"ROLLBACK;",
		},
		{
			"-- 7. Final cleanup",
			"DROP TABLE students;",
			"DROP TABLE IF EXISTS students;",
		},
	}

	fmt.Println()
	for _, group := range groups {
		for _, sql := range group {
			fmt.Println(sql)
		}
		fmt.Println()
	}
}

func RunSuite(t *testing.T, interp interpreter.Interpreter) {
	t.Helper()
	printAllCases()

	t.Run("TransactionControl", func(t *testing.T) {
		testTxnControl(t, interp)
	})
	t.Run("BindingBeforeTableExists", func(t *testing.T) {
		testBindingBeforeTableExists(t, interp)
	})
	t.Run("DDL", func(t *testing.T) {
		testDDL(t, interp)
	})
	t.Run("DML", func(t *testing.T) {
		testDML(t, interp)
	})
	t.Run("BasicQueriesAndThreeValuedLogic", func(t *testing.T) {
		testBasicQueries(t, interp)
	})
	t.Run("SortLimitJoinAggregate", func(t *testing.T) {
		testExtendedQueries(t, interp)
	})
	t.Run("IndexDDLAndScan", func(t *testing.T) {
		testIndexes(t, interp)
	})
	t.Run("SQLComments", func(t *testing.T) {
		testSQLComments(t, interp)
	})
}

func testTxnControl(t *testing.T, interp interpreter.Interpreter) {
	env := setupEnv(t, interp)
	cases := []struct {
		sql    string
		action plan.TxnControlAction
	}{
		{
			sql:    "BEGIN",
			action: plan.TxnBegin,
		},
		{
			sql:    "BEGIN;",
			action: plan.TxnBegin,
		},
		{
			sql:    "COMMIT",
			action: plan.TxnCommit,
		},
		{
			sql:    "ROLLBACK;",
			action: plan.TxnRollback,
		},
	}
	for _, tc := range cases {
		stmt, err := interp.Compile(tc.sql, env.catalog)
		if err != nil {
			t.Fatalf("Compile(%q) failed: %v", tc.sql, err)
		}
		ctrl, ok := stmt.(*plan.TransactionControl)
		if !ok {
			t.Fatalf("[%s] expected TransactionControl(%s), got %T", tc.sql, tc.action, stmt)
		}
		if ctrl.Action != tc.action {
			t.Fatalf("[%s] expected TransactionControl(%s), got TransactionControl(%s)", tc.sql, tc.action, ctrl.Action)
		}
	}
}

func testBindingBeforeTableExists(t *testing.T, interp interpreter.Interpreter) {
	store := accessmvp.NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer store.Rollback(txn)

	cv := &suiteCatalogView{
		store: store,
		txn:   txn,
	}

	sqlSelect := "SELECT name, age FROM students WHERE age > 18"
	if _, err := interp.Compile(sqlSelect, cv); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("[%s] expected ErrTableNotFound before table exists, got %v", sqlSelect, err)
	}
	sqlDrop := "DROP TABLE students"
	if _, err := interp.Compile(sqlDrop, cv); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("[%s] expected ErrTableNotFound before table exists, got %v", sqlDrop, err)
	}

	sqlDropIfExists := "DROP TABLE IF EXISTS students"
	stmt, err := interp.Compile(sqlDropIfExists, cv)
	if err != nil {
		t.Fatalf("Compile(%q) failed: %v", sqlDropIfExists, err)
	}
	dropPlan, ok := stmt.(*plan.DropTablePlan)
	if !ok || !dropPlan.IfExists || dropPlan.TableID != 0 {
		t.Fatalf("[%s] expected DropTablePlan(tableID=0, ifExists=true), got %#v", sqlDropIfExists, stmt)
	}
}

func testDDL(t *testing.T, interp interpreter.Interpreter) {
	env := setupEnv(t, interp)

	sql := "CREATE TABLE IF NOT EXISTS students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT)"
	stmt := mustCompile(t, interp, sql, env.catalog)
	createPlan, ok := stmt.(*plan.CreateTablePlan)
	if !ok || !createPlan.IfNotExists || createPlan.Schema.Name != "students" || len(createPlan.Schema.Columns) != 4 {
		t.Fatalf("[%s] unexpected CreateTablePlan: %#v", sql, stmt)
	}

	sql = "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, active BOOL NOT NULL DEFAULT TRUE)"
	stmt = mustCompile(t, interp, sql, env.catalog)
	createUsers, ok := stmt.(*plan.CreateTablePlan)
	if !ok || createUsers.Schema.Name != "users" || len(createUsers.Schema.Columns) != 3 {
		t.Fatalf("[%s] unexpected CreateTablePlan: %#v", sql, stmt)
	}
	if !createUsers.Schema.Columns[1].Unique || createUsers.Schema.Columns[2].Type != datum.TypeBool || !createUsers.Schema.Columns[2].NotNull || createUsers.Schema.Columns[2].Default == nil || !createUsers.Schema.Columns[2].Default.Bool {
		t.Fatalf("[%s] unexpected UNIQUE/BOOL/DEFAULT column metadata: %+v", sql, createUsers.Schema.Columns)
	}

	compileAlter := func(sql string) access.AlterAction {
		t.Helper()
		stmt := mustCompile(t, interp, sql, env.catalog)
		alter, ok := stmt.(*plan.AlterTablePlan)
		if !ok || alter.TableID != env.students.ID {
			t.Fatalf("[%s] expected AlterTablePlan for table %d, got %#v", sql, env.students.ID, stmt)
		}
		return alter.Action
	}

	sql = "ALTER TABLE students ADD COLUMN grade TEXT"
	action := compileAlter(sql)
	alterAdd, ok := action.(*access.AddColumnAction)
	if !ok || alterAdd == nil || alterAdd.Column.Name != "grade" || alterAdd.Column.Type != datum.TypeText {
		t.Fatalf("[%s] unexpected AlterAddColumn action: %#v", sql, action)
	}
	if _, err := env.store.AlterTable(env.txn, env.students.ID, action); err != nil {
		t.Fatalf("AlterTable(%s) failed: %v", sql, err)
	}

	sql = "ALTER TABLE students ADD COLUMN active BOOL NOT NULL DEFAULT TRUE"
	action = compileAlter(sql)
	alterAddBool, ok := action.(*access.AddColumnAction)
	if !ok || alterAddBool == nil || alterAddBool.Column.Type != datum.TypeBool || !alterAddBool.Column.NotNull || alterAddBool.Column.Default == nil || !alterAddBool.Column.Default.Bool {
		t.Fatalf("[%s] unexpected AlterAddColumn BOOL DEFAULT action: %#v", sql, action)
	}

	sql = "ALTER TABLE students RENAME COLUMN grade TO level"
	action = compileAlter(sql)
	alterRenameCol, ok := action.(*access.RenameColumnAction)
	if !ok || alterRenameCol == nil || alterRenameCol.ColumnName != "grade" || alterRenameCol.NewName != "level" {
		t.Fatalf("[%s] unexpected AlterRenameColumn action: %#v", sql, action)
	}
	if _, err := env.store.AlterTable(env.txn, env.students.ID, action); err != nil {
		t.Fatalf("AlterTable(%s) failed: %v", sql, err)
	}

	sql = "ALTER TABLE students DROP COLUMN level"
	action = compileAlter(sql)
	alterDropCol, ok := action.(*access.DropColumnAction)
	if !ok || alterDropCol == nil || alterDropCol.ColumnName != "level" {
		t.Fatalf("[%s] unexpected AlterDropColumn action: %#v", sql, action)
	}

	sql = "ALTER TABLE students RENAME TO pupils"
	action = compileAlter(sql)
	alterRenameTbl, ok := action.(*access.RenameTableAction)
	if !ok || alterRenameTbl == nil || alterRenameTbl.NewName != "pupils" {
		t.Fatalf("[%s] unexpected AlterRenameTable action: %#v", sql, action)
	}

	sql = "DROP TABLE students"
	stmt = mustCompile(t, interp, sql, env.catalog)
	dropPlan, ok := stmt.(*plan.DropTablePlan)
	if !ok || dropPlan.TableID != env.students.ID || dropPlan.IfExists {
		t.Fatalf("[%s] unexpected DropTablePlan: %#v", sql, stmt)
	}

	sql = "DROP TABLE IF EXISTS students"
	stmt = mustCompile(t, interp, sql, env.catalog)
	dropIfExists, ok := stmt.(*plan.DropTablePlan)
	if !ok || dropIfExists.TableID != env.students.ID || !dropIfExists.IfExists {
		t.Fatalf("[%s] unexpected DropTablePlan IF EXISTS: %#v", sql, stmt)
	}
}

func testDML(t *testing.T, interp interpreter.Interpreter) {
	env := setupEnv(t, interp)

	sql := "INSERT INTO students VALUES (1, 'Alice', 20, 95.5), (2, 'Bob', 17, 72.0), (3, 'Carol', NULL, 88.0), (4, 'Dave', 20, NULL)"
	stmt := mustCompile(t, interp, sql, env.catalog)
	ins, ok := stmt.(*plan.InsertPlan)
	if !ok || ins.TargetTableID() != env.students.ID || ins.TargetSchemaVersion() != env.students.Version {
		t.Fatalf("[%s] unexpected InsertPlan: %#v", sql, stmt)
	}
	vals, ok := ins.Input.(*plan.ValuesPlan)
	if !ok || len(vals.Rows) != 4 || len(vals.Rows[0]) != 4 {
		t.Fatalf("[%s] unexpected ValuesPlan under InsertPlan: %#v", sql, ins.Input)
	}
	assertLiteralInt(t, sql, vals.Rows[0][0], 1)
	assertLiteralText(t, sql, vals.Rows[0][1], "Alice")
	assertLiteralNull(t, sql, vals.Rows[2][2])
	assertLiteralNull(t, sql, vals.Rows[3][3])

	sql = "INSERT INTO students (id, name) VALUES (5, 'Eve')"
	stmt = mustCompile(t, interp, sql, env.catalog)
	insPartial, ok := stmt.(*plan.InsertPlan)
	if !ok || insPartial.TargetTableID() != env.students.ID {
		t.Fatalf("[%s] unexpected partial InsertPlan: %#v", sql, stmt)
	}
	valsPartial, ok := insPartial.Input.(*plan.ValuesPlan)
	if !ok || len(valsPartial.Rows) != 1 || len(valsPartial.Rows[0]) != 4 {
		t.Fatalf("[%s] unexpected partial ValuesPlan: %#v", sql, insPartial.Input)
	}
	assertLiteralInt(t, sql, valsPartial.Rows[0][0], 5)
	assertLiteralText(t, sql, valsPartial.Rows[0][1], "Eve")
	assertLiteralNull(t, sql, valsPartial.Rows[0][2])
	assertLiteralNull(t, sql, valsPartial.Rows[0][3])

	sql = "INSERT INTO courses VALUES (101, 1, 'Databases'), (102, 1, 'OS'), (103, 2, 'Algorithms')"
	stmt = mustCompile(t, interp, sql, env.catalog)
	insCourses, ok := stmt.(*plan.InsertPlan)
	if !ok || insCourses.TargetTableID() != env.courses.ID {
		t.Fatalf("[%s] unexpected courses InsertPlan: %#v", sql, stmt)
	}

	sql = "INSERT INTO students VALUES (1, 'Dup', 30, 50.0)"
	stmt = mustCompile(t, interp, sql, env.catalog)
	if _, ok := stmt.(*plan.InsertPlan); !ok {
		t.Fatalf("[%s] expected *plan.InsertPlan, got %T", sql, stmt)
	}

	sql = "INSERT INTO students SELECT id + 100, name, age, score FROM students"
	stmt = mustCompile(t, interp, sql, env.catalog)
	selfIns, ok := stmt.(*plan.InsertPlan)
	if !ok || selfIns.TargetTableID() != env.students.ID {
		t.Fatalf("[%s] unexpected self InsertPlan: %#v", sql, stmt)
	}
	matSelf, ok := selfIns.Input.(*plan.MaterializePlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.MaterializePlan under self InsertPlan, got %T", sql, selfIns.Input)
	}
	projSelf, ok := matSelf.Input.(*plan.ProjectPlan)
	if !ok || len(projSelf.Exprs) != 4 {
		t.Fatalf("[%s] expected ProjectPlan(4 exprs) under MaterializePlan, got %#v", sql, matSelf.Input)
	}
	assertSeqScan(t, sql, projSelf.Input, env.students.ID, env.students.Version)

	sql = "UPDATE students SET age = age + 1, score = score + 2.5 WHERE name = 'Alice'"
	stmt = mustCompile(t, interp, sql, env.catalog)
	upd, ok := stmt.(*plan.UpdatePlan)
	if !ok || upd.TargetTableID() != env.students.ID || len(upd.Assignments) != 2 {
		t.Fatalf("[%s] unexpected UpdatePlan: %#v", sql, stmt)
	}
	matUpd, ok := upd.Input.(*plan.MaterializePlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.MaterializePlan under UpdatePlan, got %T", sql, upd.Input)
	}
	filtUpd, ok := matUpd.Input.(*plan.FilterPlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.FilterPlan under MaterializePlan, got %T", sql, matUpd.Input)
	}
	assertSeqScan(t, sql, filtUpd.Input, env.students.ID, env.students.Version)

	sql = "UPDATE students SET age = age + 10 WHERE age < 25"
	stmt = mustCompile(t, interp, sql, env.catalog)
	updH, ok := stmt.(*plan.UpdatePlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.UpdatePlan, got %T", sql, stmt)
	}
	if _, ok := updH.Input.(*plan.MaterializePlan); !ok {
		t.Fatalf("[%s] expected *plan.MaterializePlan under UpdatePlan, got %T", sql, updH.Input)
	}

	sql = "DELETE FROM students WHERE age < 18"
	stmt = mustCompile(t, interp, sql, env.catalog)
	del, ok := stmt.(*plan.DeletePlan)
	if !ok || del.TargetTableID() != env.students.ID {
		t.Fatalf("[%s] unexpected DeletePlan: %#v", sql, stmt)
	}
	matDel, ok := del.Input.(*plan.MaterializePlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.MaterializePlan under DeletePlan, got %T", sql, del.Input)
	}
	filtDel, ok := matDel.Input.(*plan.FilterPlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.FilterPlan under MaterializePlan, got %T", sql, matDel.Input)
	}
	assertSeqScan(t, sql, filtDel.Input, env.students.ID, env.students.Version)
}

func testBasicQueries(t *testing.T, interp interpreter.Interpreter) {
	env := setupEnv(t, interp)

	sql := "SELECT * FROM students"
	stmt := mustCompile(t, interp, sql, env.catalog)
	selectAll, ok := stmt.(plan.QueryPlan)
	if !ok || len(selectAll.OutputSchema().Columns) != 4 {
		t.Fatalf("[%s] unexpected SELECT * plan: %#v", sql, stmt)
	}
	switch p := selectAll.(type) {
	case *plan.SeqScanPlan:
		assertSeqScan(t, sql, p, env.students.ID, env.students.Version)
	case *plan.ProjectPlan:
		assertSeqScan(t, sql, p.Input, env.students.ID, env.students.Version)
	default:
		t.Fatalf("[%s] expected SeqScanPlan or ProjectPlan, got %T", sql, stmt)
	}

	sql = "SELECT name, age FROM students WHERE age > 18"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projAdults := assertProject(t, sql, stmt, 2)
	filtAdults := assertFilter(t, sql, projAdults.Input)
	gtExpr := assertBinaryOp(t, sql, filtAdults.Predicate, plan.BinaryGt)
	assertColRef(t, sql, gtExpr.Left, 2, datum.TypeInt)
	assertLiteralInt(t, sql, gtExpr.Right, 18)
	assertSeqScan(t, sql, filtAdults.Input, env.students.ID, env.students.Version)

	sql = "SELECT name, age + 1 FROM students WHERE (age >= 18 AND score > 80.0) OR NOT (name = 'Bob')"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projComplex := assertProject(t, sql, stmt, 2)
	addExpr := assertBinaryOp(t, sql, projComplex.Exprs[1], plan.BinaryAdd)
	assertColRef(t, sql, addExpr.Left, 2, datum.TypeInt)
	assertLiteralInt(t, sql, addExpr.Right, 1)
	filtComplex := assertFilter(t, sql, projComplex.Input)
	orExpr := assertBinaryOp(t, sql, filtComplex.Predicate, plan.BinaryOr)
	assertBinaryOp(t, sql, orExpr.Left, plan.BinaryAnd)
	assertUnaryOp(t, sql, orExpr.Right, plan.UnaryNot)

	sql = "SELECT name, -age AS neg_age, (score - 10.0) * 2.0 / 5.0 AS adjusted FROM students WHERE score != 0.0"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projArith := assertProject(t, sql, stmt, 3)
	if projArith.OutputSchema().Columns[1].Name != "neg_age" || projArith.OutputSchema().Columns[2].Name != "adjusted" {
		t.Fatalf("[%s] unexpected column aliases: %+v", sql, projArith.OutputSchema().Columns)
	}
	negExpr := assertUnaryOp(t, sql, projArith.Exprs[1], plan.UnaryNeg)
	assertColRef(t, sql, negExpr.Expr, 2, datum.TypeInt)
	divExpr := assertBinaryOp(t, sql, projArith.Exprs[2], plan.BinaryDiv)
	mulExpr := assertBinaryOp(t, sql, divExpr.Left, plan.BinaryMul)
	assertBinaryOp(t, sql, mulExpr.Left, plan.BinarySub)
	filtNeq := assertFilter(t, sql, projArith.Input)
	assertBinaryOp(t, sql, filtNeq.Predicate, plan.BinaryNeq)

	sql = "SELECT name FROM students WHERE age IS NULL"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projNull := assertProject(t, sql, stmt, 1)
	filtNull := assertFilter(t, sql, projNull.Input)
	isNull := assertUnaryOp(t, sql, filtNull.Predicate, plan.UnaryIsNull)
	assertColRef(t, sql, isNull.Expr, 2, datum.TypeInt)

	sql = "SELECT name FROM students WHERE age IS NOT NULL"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projNotNull := assertProject(t, sql, stmt, 1)
	filtNotNull := assertFilter(t, sql, projNotNull.Input)
	isNotNull := assertUnaryOp(t, sql, filtNotNull.Predicate, plan.UnaryIsNotNull)
	assertColRef(t, sql, isNotNull.Expr, 2, datum.TypeInt)

	sql = "SELECT name FROM students WHERE age = NULL"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projNullEq := assertProject(t, sql, stmt, 1)
	filtNullEq := assertFilter(t, sql, projNullEq.Input)
	eqNull := assertBinaryOp(t, sql, filtNullEq.Predicate, plan.BinaryEq)
	assertColRef(t, sql, eqNull.Left, 2, datum.TypeInt)
	assertLiteralNull(t, sql, eqNull.Right)
}

func testExtendedQueries(t *testing.T, interp interpreter.Interpreter) {
	env := setupEnv(t, interp)

	sql := "SELECT name FROM students ORDER BY score DESC LIMIT 2 OFFSET 1"
	stmt := mustCompile(t, interp, sql, env.catalog)
	limitPlan, ok := stmt.(*plan.LimitPlan)
	if !ok || limitPlan.Limit != 2 || limitPlan.Offset != 1 {
		t.Fatalf("[%s] expected LimitPlan(limit=2, offset=1), got %#v", sql, stmt)
	}
	projSort := assertProject(t, sql, limitPlan.Input, 1)
	sortPlan, ok := projSort.Input.(*plan.SortPlan)
	if !ok || len(sortPlan.OrderBy) != 1 || !sortPlan.OrderBy[0].Desc {
		t.Fatalf("[%s] expected SortPlan(DESC) under ProjectPlan, got %#v", sql, projSort.Input)
	}
	assertColRef(t, sql, sortPlan.OrderBy[0].Expr, 3, datum.TypeFloat)
	assertSeqScan(t, sql, sortPlan.Input, env.students.ID, env.students.Version)

	sql = "SELECT students.name, courses.title FROM students INNER JOIN courses ON students.id = courses.student_id"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projInner := assertProject(t, sql, stmt, 2)
	innerJoin, ok := projInner.Input.(*plan.JoinPlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.JoinPlan(INNER), got %T", sql, projInner.Input)
	}
	if innerJoin.Type != plan.JoinInner {
		t.Fatalf("[%s] expected JoinPlan(INNER), got JoinPlan(%s)", sql, innerJoin.Type)
	}
	assertSeqScan(t, sql, innerJoin.Left, env.students.ID, env.students.Version)
	assertSeqScan(t, sql, innerJoin.Right, env.courses.ID, env.courses.Version)

	sql = "SELECT students.name, courses.title FROM students LEFT JOIN courses ON students.id = courses.student_id"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projLeft := assertProject(t, sql, stmt, 2)
	leftJoin, ok := projLeft.Input.(*plan.JoinPlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.JoinPlan(LEFT), got %T", sql, projLeft.Input)
	}
	if leftJoin.Type != plan.JoinLeft {
		t.Fatalf("[%s] expected JoinPlan(LEFT), got JoinPlan(%s)", sql, leftJoin.Type)
	}
	assertSeqScan(t, sql, leftJoin.Left, env.students.ID, env.students.Version)
	assertSeqScan(t, sql, leftJoin.Right, env.courses.ID, env.courses.Version)

	sql = "SELECT s.name AS student_name, c.title AS course_title FROM students AS s INNER JOIN courses AS c ON s.id = c.student_id WHERE s.name != 'Bob'"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projAliasJoin := assertProject(t, sql, stmt, 2)
	if projAliasJoin.OutputSchema().Columns[0].Name != "student_name" || projAliasJoin.OutputSchema().Columns[1].Name != "course_title" {
		t.Fatalf("[%s] unexpected join aliases: %+v", sql, projAliasJoin.OutputSchema().Columns)
	}
	filtAliasJoin := assertFilter(t, sql, projAliasJoin.Input)
	assertBinaryOp(t, sql, filtAliasJoin.Predicate, plan.BinaryNeq)
	aliasJoin, ok := filtAliasJoin.Input.(*plan.JoinPlan)
	if !ok || aliasJoin.Type != plan.JoinInner {
		t.Fatalf("[%s] expected JoinPlan(INNER) under FilterPlan, got %#v", sql, filtAliasJoin.Input)
	}

	sql = "SELECT age, COUNT(*), AVG(score), MAX(score) FROM students GROUP BY age HAVING COUNT(*) > 1"
	stmt = mustCompile(t, interp, sql, env.catalog)
	havingFilter := assertFilter(t, sql, stmt)
	havingGt := assertBinaryOp(t, sql, havingFilter.Predicate, plan.BinaryGt)
	assertLiteralInt(t, sql, havingGt.Right, 1)
	aggPlan, ok := havingFilter.Input.(*plan.AggregatePlan)
	if !ok || len(aggPlan.GroupBy) != 1 || len(aggPlan.Aggregates) != 3 || len(aggPlan.OutputSchema().Columns) != 4 {
		t.Fatalf("[%s] unexpected AggregatePlan: %#v", sql, havingFilter.Input)
	}
	assertSeqScan(t, sql, aggPlan.Input, env.students.ID, env.students.Version)

	sql = "SELECT age, COUNT(*) AS cnt, SUM(score) AS total, AVG(score) AS avg_score, MIN(score) AS min_score, MAX(score) AS max_score FROM students GROUP BY age"
	stmt = mustCompile(t, interp, sql, env.catalog)
	aggAll, ok := stmt.(*plan.AggregatePlan)
	if !ok || len(aggAll.GroupBy) != 1 || len(aggAll.Aggregates) != 5 || len(aggAll.OutputSchema().Columns) != 6 {
		t.Fatalf("[%s] unexpected AggregatePlan for all 5 aggregates: %#v", sql, stmt)
	}
	for i, want := range []plan.AggFunc{plan.AggCount, plan.AggSum, plan.AggAvg, plan.AggMin, plan.AggMax} {
		if got := aggAll.Aggregates[i].Func; got != want {
			t.Fatalf("[%s] aggregate %d = %s, want %s", sql, i, got, want)
		}
	}
	if count := aggAll.Aggregates[0]; count.Arg != nil || count.Distinct || count.Type != datum.TypeInt {
		t.Fatalf("[%s] unexpected COUNT(*) expression: %+v", sql, count)
	}
	if aggAll.OutputSchema().Columns[1].Name != "cnt" || aggAll.OutputSchema().Columns[2].Name != "total" || aggAll.OutputSchema().Columns[4].Name != "min_score" {
		t.Fatalf("[%s] unexpected aggregate aliases: %+v", sql, aggAll.OutputSchema().Columns)
	}
	assertSeqScan(t, sql, aggAll.Input, env.students.ID, env.students.Version)
}

func testIndexes(t *testing.T, interp interpreter.Interpreter) {
	env := setupEnv(t, interp)

	sql := "CREATE INDEX idx_students_age ON students (age)"
	stmt := mustCompile(t, interp, sql, env.catalog)
	createIdx, ok := stmt.(*plan.CreateIndexPlan)
	if !ok || createIdx.Index == nil || createIdx.Index.Name != "idx_students_age" || createIdx.Index.TableID != env.students.ID || len(createIdx.Index.ColumnIDs) != 1 {
		t.Fatalf("[%s] unexpected CreateIndexPlan: %#v", sql, stmt)
	}

	sql = "CREATE UNIQUE INDEX idx_students_name ON students (name)"
	stmt = mustCompile(t, interp, sql, env.catalog)
	createUniqIdx, ok := stmt.(*plan.CreateIndexPlan)
	if !ok || createUniqIdx.Index == nil || createUniqIdx.Index.Name != "idx_students_name" || !createUniqIdx.Index.Capabilities.Unique {
		t.Fatalf("[%s] expected unique CreateIndexPlan, got %#v", sql, stmt)
	}

	sql = "DROP INDEX IF EXISTS idx_students_age"
	stmt = mustCompile(t, interp, sql, env.catalog)
	dropMissingIdx, ok := stmt.(*plan.DropIndexPlan)
	if !ok || !dropMissingIdx.IfExists || dropMissingIdx.IndexID != 0 {
		t.Fatalf("[%s] expected DropIndexPlan(indexID=0, ifExists=true), got %#v", sql, stmt)
	}

	createdAgeIdx, err := env.store.CreateIndex(env.txn, createIdx.Index)
	if err != nil {
		t.Fatalf("CreateIndex(%s) failed: %v", createIdx.Index.Name, err)
	}

	stmt = mustCompile(t, interp, sql, env.catalog)
	dropExistingIdx, ok := stmt.(*plan.DropIndexPlan)
	if !ok || !dropExistingIdx.IfExists || dropExistingIdx.IndexID != createdAgeIdx.ID || dropExistingIdx.TableID != env.students.ID {
		t.Fatalf("[%s] expected DropIndexPlan(tableID=%d, indexID=%d, ifExists=true), got %#v", sql, env.students.ID, createdAgeIdx.ID, stmt)
	}

	sql = "SELECT name, age FROM students WHERE age >= 18 AND age <= 25"
	stmt = mustCompile(t, interp, sql, env.catalog)
	projRange := assertProject(t, sql, stmt, 2)
	switch in := projRange.Input.(type) {
	case *plan.IndexScanPlan:
		if in.TableID != env.students.ID || in.IndexID != createdAgeIdx.ID {
			t.Fatalf("[%s] unexpected IndexScanPlan binding: %#v", sql, in)
		}
	case *plan.FilterPlan:
		assertSeqScan(t, sql, in.Input, env.students.ID, env.students.Version)
	default:
		t.Fatalf("[%s] expected IndexScanPlan or FilterPlan under ProjectPlan, got %T", sql, projRange.Input)
	}
}

func testSQLComments(t *testing.T, interp interpreter.Interpreter) {
	env := setupEnv(t, interp)

	sqlLeadingLine := "-- query adult students\nSELECT name, age FROM students WHERE age > 18;"
	stmt := mustCompile(t, interp, sqlLeadingLine, env.catalog)
	proj := assertProject(t, sqlLeadingLine, stmt, 2)
	filt := assertFilter(t, sqlLeadingLine, proj.Input)
	assertBinaryOp(t, sqlLeadingLine, filt.Predicate, plan.BinaryGt)

	sqlTrailingLine := "SELECT * FROM students; -- full table scan"
	stmt = mustCompile(t, interp, sqlTrailingLine, env.catalog)
	if _, ok := stmt.(plan.QueryPlan); !ok {
		t.Fatalf("[%s] expected QueryPlan, got %T", sqlTrailingLine, stmt)
	}

	sqlBlock := "SELECT /* projected columns */ name, age FROM students WHERE age > 18;"
	stmt = mustCompile(t, interp, sqlBlock, env.catalog)
	projBlock := assertProject(t, sqlBlock, stmt, 2)
	filtBlock := assertFilter(t, sqlBlock, projBlock.Input)
	assertBinaryOp(t, sqlBlock, filtBlock.Predicate, plan.BinaryGt)
}

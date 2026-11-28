package interptest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

func PrintSuiteTrees(t *testing.T, interp interpreter.Interpreter) {
	t.Helper()
	env := setupEnv(t, interp)
	if _, err := env.store.CreateIndex(env.txn, &access.IndexSchema{
		TableID: env.students.ID,
		Name:    "idx_students_age",
		ColumnIDs: []access.ColumnID{
			env.students.Columns[2].ID,
		},
	}); err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	sqls := []string{
		"BEGIN;",
		"CREATE TABLE students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT);",
		"CREATE TABLE IF NOT EXISTS students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT);",
		"CREATE TABLE courses (id INT PRIMARY KEY, student_id INT NOT NULL, title TEXT NOT NULL);",
		"CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, active BOOL NOT NULL DEFAULT TRUE);",
		"CREATE INDEX idx_students_age ON students (age);",
		"CREATE UNIQUE INDEX idx_students_name ON students (name);",
		"INSERT INTO students VALUES (1, 'Alice', 20, 95.5), (2, 'Bob', 17, 72.0), (3, 'Carol', NULL, 88.0), (4, 'Dave', 20, NULL);",
		"INSERT INTO students (id, name) VALUES (5, 'Eve');",
		"INSERT INTO courses VALUES (101, 1, 'Databases'), (102, 1, 'OS'), (103, 2, 'Algorithms');",
		"INSERT INTO students VALUES (1, 'Dup', 30, 50.0);",
		"INSERT INTO students SELECT id + 100, name, age, score FROM students;",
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
		"UPDATE students SET age = age + 1, score = score + 2.5 WHERE name = 'Alice';",
		"UPDATE students SET age = age + 10 WHERE age < 25;",
		"DELETE FROM students WHERE age < 18;",
		"ALTER TABLE students ADD COLUMN grade TEXT;",
		"ALTER TABLE students ADD COLUMN active BOOL NOT NULL DEFAULT TRUE;",
		"ALTER TABLE students RENAME COLUMN grade TO level;",
		"ALTER TABLE students DROP COLUMN level;",
		"ALTER TABLE students RENAME TO pupils;",
		"DROP INDEX IF EXISTS idx_students_age;",
		"DROP TABLE students;",
		"DROP TABLE IF EXISTS students;",
		"COMMIT;",
		"ROLLBACK;",
	}

	fmt.Println()
	for _, sql := range sqls {
		stmt := mustCompile(t, interp, sql, env.catalog)
		fmt.Printf("SQL: %s\n", sql)
		fmt.Print(FormatStatement(stmt))
		fmt.Println()
	}
}

func FormatStatement(stmt plan.Statement) string {
	var b strings.Builder
	writeStatement(&b, stmt, "", true, true)
	return b.String()
}

func writeStatement(b *strings.Builder, stmt plan.Statement, prefix string, isLast bool, isRoot bool) {
	connector := ""
	childPrefix := ""
	if !isRoot {
		if isLast {
			connector = "└── "
			childPrefix = prefix + "    "
		} else {
			connector = "├── "
			childPrefix = prefix + "│   "
		}
	}

	switch s := stmt.(type) {
	case *plan.TransactionControl:
		fmt.Fprintf(b, "%s%sTransactionControl(%s)\n", prefix, connector, s.Action)
	case *plan.CreateTablePlan:
		fmt.Fprintf(b, "%s%sCreateTable(table=%s, ifNotExists=%v, cols=[%s])\n", prefix, connector, s.Schema.Name, s.IfNotExists, formatTableColumns(s.Schema.Columns))
	case *plan.DropTablePlan:
		fmt.Fprintf(b, "%s%sDropTable(tableID=%d, ifExists=%v)\n", prefix, connector, s.TableID, s.IfExists)
	case *plan.AlterTablePlan:
		fmt.Fprintf(b, "%s%sAlterTable(tableID=%d, action=%s)\n", prefix, connector, s.TableID, formatAlterAction(s.Action))
	case *plan.CreateIndexPlan:
		fmt.Fprintf(b, "%s%sCreateIndex(index=%s, tableID=%d, unique=%v, colIDs=%v)\n", prefix, connector, s.Index.Name, s.Index.TableID, s.Index.Capabilities.Unique, s.Index.ColumnIDs)
	case *plan.DropIndexPlan:
		fmt.Fprintf(b, "%s%sDropIndex(tableID=%d, indexID=%d, ifExists=%v)\n", prefix, connector, s.TableID, s.IndexID, s.IfExists)
	case *plan.InsertPlan:
		fmt.Fprintf(b, "%s%sInsert(tableID=%d, schemaVer=%d)\n", prefix, connector, s.TableID, s.SchemaVersion)
		if s.Input != nil {
			writeStatement(b, s.Input, childPrefix, true, false)
		}
	case *plan.UpdatePlan:
		fmt.Fprintf(b, "%s%sUpdate(tableID=%d, schemaVer=%d, set=[%s])\n", prefix, connector, s.TableID, s.SchemaVersion, formatAssignments(s.Assignments))
		if s.Input != nil {
			writeStatement(b, s.Input, childPrefix, true, false)
		}
	case *plan.DeletePlan:
		fmt.Fprintf(b, "%s%sDelete(tableID=%d, schemaVer=%d)\n", prefix, connector, s.TableID, s.SchemaVersion)
		if s.Input != nil {
			writeStatement(b, s.Input, childPrefix, true, false)
		}
	case *plan.SeqScanPlan:
		fmt.Fprintf(b, "%s%sSeqScan(tableID=%d, schemaVer=%d, output=[%s])\n", prefix, connector, s.TableID, s.SchemaVersion, formatOutputSchema(s.Output))
	case *plan.PointGetPlan:
		fmt.Fprintf(b, "%s%sPointGet(tableID=%d, schemaVer=%d, key=%x, output=[%s])\n", prefix, connector, s.TableID, s.SchemaVersion, s.Key, formatOutputSchema(s.Output))
	case *plan.IndexScanPlan:
		fmt.Fprintf(b, "%s%sIndexScan(tableID=%d, indexID=%d, range=%s, output=[%s])\n", prefix, connector, s.TableID, s.IndexID, formatKeyRange(s.Range), formatOutputSchema(s.Output))
	case *plan.ValuesPlan:
		fmt.Fprintf(b, "%s%sValues(rows=%d, output=[%s])\n", prefix, connector, len(s.Rows), formatOutputSchema(s.Output))
		for idx, row := range s.Rows {
			rowConn := "├── "
			if idx == len(s.Rows)-1 {
				rowConn = "└── "
			}
			fmt.Fprintf(b, "%s%s(%s)\n", childPrefix, rowConn, formatExprList(row))
		}
	case *plan.FilterPlan:
		fmt.Fprintf(b, "%s%sFilter(pred=%s)\n", prefix, connector, formatExpr(s.Predicate))
		writeChildren(b, s.Children(), childPrefix)
	case *plan.ProjectPlan:
		fmt.Fprintf(b, "%s%sProject(exprs=[%s], output=[%s])\n", prefix, connector, formatExprList(s.Exprs), formatOutputSchema(s.Output))
		writeChildren(b, s.Children(), childPrefix)
	case *plan.MaterializePlan:
		fmt.Fprintf(b, "%s%sMaterialize\n", prefix, connector)
		writeChildren(b, s.Children(), childPrefix)
	case *plan.SortPlan:
		fmt.Fprintf(b, "%s%sSort(orderBy=[%s])\n", prefix, connector, formatOrderBy(s.OrderBy))
		writeChildren(b, s.Children(), childPrefix)
	case *plan.LimitPlan:
		fmt.Fprintf(b, "%s%sLimit(limit=%d, offset=%d)\n", prefix, connector, s.Limit, s.Offset)
		writeChildren(b, s.Children(), childPrefix)
	case *plan.JoinPlan:
		fmt.Fprintf(b, "%s%sJoin(type=%s, cond=%s, output=[%s])\n", prefix, connector, s.Type, formatExpr(s.Condition), formatOutputSchema(s.Output))
		writeChildren(b, s.Children(), childPrefix)
	case *plan.AggregatePlan:
		fmt.Fprintf(b, "%s%sAggregate(groupBy=[%s], aggs=[%s], output=[%s])\n", prefix, connector, formatExprList(s.GroupBy), formatAggList(s.Aggregates), formatOutputSchema(s.Output))
		writeChildren(b, s.Children(), childPrefix)
	default:
		fmt.Fprintf(b, "%s%sUnknown(%T)\n", prefix, connector, stmt)
	}
}

func writeChildren(b *strings.Builder, children []plan.QueryPlan, prefix string) {
	for i, child := range children {
		writeStatement(b, child, prefix, i == len(children)-1, false)
	}
}

func formatKeyRange(r access.KeyRange) string {
	leftBracket := "("
	if r.Start.Inclusive() {
		leftBracket = "["
	}
	rightBracket := ")"
	if r.End.Inclusive() {
		rightBracket = "]"
	}
	startStr := "-inf"
	if !r.Start.IsUnbounded() {
		startStr = formatValueTuple(r.Start.Key())
	}
	endStr := "+inf"
	if !r.End.IsUnbounded() {
		endStr = formatValueTuple(r.End.Key())
	}
	return fmt.Sprintf("%s%s, %s%s", leftBracket, startStr, endStr, rightBracket)
}

func formatValueTuple(vals []datum.Value) string {
	parts := make([]string, 0, len(vals))
	for _, v := range vals {
		parts = append(parts, formatValue(v))
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

func formatAggList(aggs []plan.AggregateExpr) string {
	parts := make([]string, 0, len(aggs))
	for _, agg := range aggs {
		arg := "*"
		if agg.Arg != nil {
			arg = formatExpr(agg.Arg)
		}
		if agg.Distinct {
			arg = "DISTINCT " + arg
		}
		parts = append(parts, fmt.Sprintf("%s(%s)", agg.Func, arg))
	}
	return strings.Join(parts, ", ")
}

func formatTableColumns(cols []access.ColumnSchema) string {
	parts := make([]string, 0, len(cols))
	for _, col := range cols {
		var flags []string
		if col.PrimaryKey {
			flags = append(flags, "PK")
		}
		if col.NotNull {
			flags = append(flags, "NOT NULL")
		}
		if col.Unique {
			flags = append(flags, "UNIQUE")
		}
		if col.Default != nil {
			flags = append(flags, "DEFAULT "+formatValue(*col.Default))
		}
		if len(flags) > 0 {
			parts = append(parts, fmt.Sprintf("%s:%s(%s)", col.Name, col.Type, strings.Join(flags, ",")))
		} else {
			parts = append(parts, fmt.Sprintf("%s:%s", col.Name, col.Type))
		}
	}
	return strings.Join(parts, ", ")
}

func formatAlterAction(action access.AlterAction) string {
	switch action := action.(type) {
	case *access.AddColumnAction:
		if action.Column.Default != nil {
			return fmt.Sprintf("ADD COLUMN %s:%s DEFAULT %s", action.Column.Name, action.Column.Type, formatValue(*action.Column.Default))
		}
		return fmt.Sprintf("ADD COLUMN %s:%s", action.Column.Name, action.Column.Type)
	case *access.DropColumnAction:
		return fmt.Sprintf("DROP COLUMN %s", action.ColumnName)
	case *access.RenameTableAction:
		return fmt.Sprintf("RENAME TABLE TO %s", action.NewName)
	case *access.RenameColumnAction:
		return fmt.Sprintf("RENAME COLUMN %s TO %s", action.ColumnName, action.NewName)
	default:
		return "UNKNOWN"
	}
}

func formatOutputSchema(schema plan.OutputSchema) string {
	parts := make([]string, 0, len(schema.Columns))
	for _, col := range schema.Columns {
		parts = append(parts, fmt.Sprintf("%s:%s", col.Name, col.Type))
	}
	return strings.Join(parts, ", ")
}

func formatAssignments(assignments []plan.ColumnAssignment) string {
	parts := make([]string, 0, len(assignments))
	for _, a := range assignments {
		parts = append(parts, fmt.Sprintf("col#%d = %s", a.ColIndex, formatExpr(a.Expr)))
	}
	return strings.Join(parts, ", ")
}

func formatOrderBy(items []plan.OrderByItem) string {
	parts := make([]string, 0, len(items))
	for _, item := range items {
		dir := "ASC"
		if item.Desc {
			dir = "DESC"
		}
		parts = append(parts, fmt.Sprintf("%s %s", formatExpr(item.Expr), dir))
	}
	return strings.Join(parts, ", ")
}

func formatExprList(exprs []plan.ScalarExpr) string {
	parts := make([]string, 0, len(exprs))
	for _, expr := range exprs {
		parts = append(parts, formatExpr(expr))
	}
	return strings.Join(parts, ", ")
}

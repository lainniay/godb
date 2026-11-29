package session

import (
	"strconv"

	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
)

// OutcomeKind 标识单条 SQL 语句的执行结果类别
type OutcomeKind uint8

const (
	OutcomeQuery OutcomeKind = iota + 1
	OutcomeMutation
	OutcomeDDL
	OutcomeTxnControl
)

// Outcome 承载强类型分型后的单条 SQL 执行结果
type Outcome struct {
	Kind   OutcomeKind
	Result *execution.ExecResult
	tag    string
}

func (o Outcome) CommandTag() string {
	return o.tag
}

func outcomeFor(stmt plan.Statement, result *execution.ExecResult) Outcome {
	out := Outcome{Result: result}
	switch p := stmt.(type) {
	case *plan.TransactionControl:
		out.Kind, out.tag = OutcomeTxnControl, p.Action.String()
	case plan.QueryPlan:
		out.Kind, out.tag = OutcomeQuery, "SELECT "+strconv.Itoa(len(result.Rows))
	case *plan.InsertPlan:
		out.Kind, out.tag = OutcomeMutation, "INSERT 0 "+strconv.FormatInt(result.RowsAffected, 10)
	case *plan.UpdatePlan:
		out.Kind, out.tag = OutcomeMutation, "UPDATE "+strconv.FormatInt(result.RowsAffected, 10)
	case *plan.DeletePlan:
		out.Kind, out.tag = OutcomeMutation, "DELETE "+strconv.FormatInt(result.RowsAffected, 10)
	case *plan.CreateTablePlan:
		out.Kind, out.tag = OutcomeDDL, "CREATE TABLE"
	case *plan.DropTablePlan:
		out.Kind, out.tag = OutcomeDDL, "DROP TABLE"
	case *plan.AlterTablePlan:
		out.Kind, out.tag = OutcomeDDL, "ALTER TABLE"
	case *plan.CreateIndexPlan:
		out.Kind, out.tag = OutcomeDDL, "CREATE INDEX"
	case *plan.DropIndexPlan:
		out.Kind, out.tag = OutcomeDDL, "DROP INDEX"
	default:
		panic("invalid statement kind")
	}
	return out
}

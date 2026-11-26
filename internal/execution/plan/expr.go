package plan

import "github.com/lainniay/godb/internal/datum"

// UnaryOp 标识一元标量运算符
type UnaryOp uint8

const (
	UnaryNeg UnaryOp = iota + 1
	UnaryNot
	UnaryIsNull
	UnaryIsNotNull
)

func (op UnaryOp) String() string {
	switch op {
	case UnaryNeg:
		return "-"
	case UnaryNot:
		return "NOT"
	case UnaryIsNull:
		return "IS NULL"
	case UnaryIsNotNull:
		return "IS NOT NULL"
	default:
		return "UNKNOWN"
	}
}

// BinaryOp 标识二元算术、比较与三值逻辑运算符
type BinaryOp uint8

const (
	BinaryAdd BinaryOp = iota + 1
	BinarySub
	BinaryMul
	BinaryDiv
	BinaryEq
	BinaryNeq
	BinaryLt
	BinaryLte
	BinaryGt
	BinaryGte
	BinaryAnd
	BinaryOr
)

func (op BinaryOp) String() string {
	switch op {
	case BinaryAdd:
		return "+"
	case BinarySub:
		return "-"
	case BinaryMul:
		return "*"
	case BinaryDiv:
		return "/"
	case BinaryEq:
		return "="
	case BinaryNeq:
		return "!="
	case BinaryLt:
		return "<"
	case BinaryLte:
		return "<="
	case BinaryGt:
		return ">"
	case BinaryGte:
		return ">="
	case BinaryAnd:
		return "AND"
	case BinaryOr:
		return "OR"
	default:
		return "UNKNOWN"
	}
}

// AggFunc 标识聚合函数类型
type AggFunc uint8

const (
	AggCount AggFunc = iota + 1
	AggSum
	AggAvg
	AggMin
	AggMax
)

func (f AggFunc) String() string {
	switch f {
	case AggCount:
		return "COUNT"
	case AggSum:
		return "SUM"
	case AggAvg:
		return "AVG"
	case AggMin:
		return "MIN"
	case AggMax:
		return "MAX"
	default:
		return "UNKNOWN"
	}
}

// LiteralExpr 表示常量值表达式
type LiteralExpr struct {
	baseScalarExpr
	Value datum.Value
}

// ColumnRefExpr 表示已按子节点 OutputSchema 绑定好的列下标引用
type ColumnRefExpr struct {
	baseScalarExpr
	ColIndex int
	Type     datum.DataType
}

// UnaryExpr 表示一元标量表达式节点
type UnaryExpr struct {
	baseScalarExpr
	Op   UnaryOp
	Expr ScalarExpr
	Type datum.DataType
}

// BinaryExpr 表示二元标量表达式节点
type BinaryExpr struct {
	baseScalarExpr
	Op    BinaryOp
	Left  ScalarExpr
	Right ScalarExpr
	Type  datum.DataType
}

// AggregateExpr 表示聚合计算节点；当 Func 为 AggCount 且 Arg 为 nil 时表示 COUNT(*)
type AggregateExpr struct {
	Func     AggFunc
	Arg      ScalarExpr
	Distinct bool
	Type     datum.DataType
}

func (e *LiteralExpr) ResultType() datum.DataType {
	return e.Value.Type
}

func (e *ColumnRefExpr) ResultType() datum.DataType {
	return e.Type
}

func (e *UnaryExpr) ResultType() datum.DataType {
	return e.Type
}

func (e *BinaryExpr) ResultType() datum.DataType {
	return e.Type
}

func (*AggregateExpr) aggExprNode() {
}

func (e *AggregateExpr) FuncName() string {
	return e.Func.String()
}

func (e *AggregateExpr) Input() ScalarExpr {
	return e.Arg
}

func (e *AggregateExpr) ResultType() datum.DataType {
	return e.Type
}

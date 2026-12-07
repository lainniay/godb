package interpreter

import "github.com/lainniay/godb/internal/datum"

type syntaxExpr interface {
	sqlExpression()
}

type literalSyntax struct {
	value datum.Value
}

type columnSyntax struct {
	qualifier string
	name      string
}

type unarySyntax struct {
	op   tokenKind
	expr syntaxExpr
}

type binarySyntax struct {
	op    tokenKind
	left  syntaxExpr
	right syntaxExpr
}

type callSyntax struct {
	name     string
	arg      syntaxExpr
	distinct bool
}

type starSyntax struct {
	qualifier string
}

// sqlExpression 将常量标记为内部语法节点
func (*literalSyntax) sqlExpression() {
}

// sqlExpression 将列引用标记为内部语法节点
func (*columnSyntax) sqlExpression() {
}

// sqlExpression 将一元运算标记为内部语法节点
func (*unarySyntax) sqlExpression() {
}

// sqlExpression 将二元运算标记为内部语法节点
func (*binarySyntax) sqlExpression() {
}

// sqlExpression 将聚合调用标记为内部语法节点
func (*callSyntax) sqlExpression() {
}

// sqlExpression 将通配符标记为内部语法节点
func (*starSyntax) sqlExpression() {
}

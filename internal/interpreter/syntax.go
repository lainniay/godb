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

func (*literalSyntax) sqlExpression() {
}

func (*columnSyntax) sqlExpression() {
}

func (*unarySyntax) sqlExpression() {
}

func (*binarySyntax) sqlExpression() {
}

func (*callSyntax) sqlExpression() {
}

func (*starSyntax) sqlExpression() {
}

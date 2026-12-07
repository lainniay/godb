package interpreter

import (
	"fmt"
	"strings"

	"github.com/lainniay/godb/internal/dberr"
)

func parseExpression(l *lexer, minimum int) (syntaxExpr, error) {
	l.expressionDepth++
	defer func() {
		l.expressionDepth--
	}()
	if l.expressionDepth > 256 {
		return nil, fmt.Errorf("expression nesting exceeds 256: %w", dberr.ErrUnsupportedOp)
	}
	left, err := parsePrefix(l)
	if err != nil {
		return nil, err
	}
	for {
		next, err := l.peekToken()
		if err != nil {
			return nil, err
		}
		precedence := expressionPrecedence(next.kind)
		if precedence == 0 || precedence < minimum {
			return left, nil
		}
		if _, err := l.nextToken(); err != nil {
			return nil, err
		}
		if next.kind == tokenIs {
			op := tokenIs
			next, err := l.peekToken()
			if err != nil {
				return nil, err
			}
			if next.kind == tokenNot {
				if _, err := expectToken(l, tokenNot); err != nil {
					return nil, err
				}
				op = tokenIsNotNull
			}
			if _, err := expectToken(l, tokenNull); err != nil {
				return nil, err
			}
			left = &unarySyntax{op: op, expr: left}
			continue
		}
		right, err := parseExpression(l, precedence+1)
		if err != nil {
			return nil, err
		}
		left = &binarySyntax{op: next.kind, left: left, right: right}
	}
}

func expressionPrecedence(kind tokenKind) int {
	switch kind {
	case tokenOr:
		return 1
	case tokenAnd:
		return 2
	case tokenEq, tokenNeq, tokenLt, tokenLte, tokenGt, tokenGte, tokenIs:
		return 3
	case tokenPlus, tokenMinus:
		return 4
	case tokenStar, tokenSlash:
		return 5
	default:
		return 0
	}
}

func parsePrefix(l *lexer) (syntaxExpr, error) {
	next, err := l.peekToken()
	if err != nil {
		return nil, err
	}
	switch next.kind {
	case tokenNumber, tokenString, tokenTrue, tokenFalse, tokenNull:
		value, err := parseLiteral(l)
		if err != nil {
			return nil, err
		}
		return &literalSyntax{value: value}, nil
	case tokenPlus, tokenMinus, tokenNot:
		preview := *l
		if _, err := preview.nextToken(); err != nil {
			return nil, err
		}
		after, err := preview.peekToken()
		if err != nil {
			return nil, err
		}
		if next.kind != tokenNot && after.kind == tokenNumber {
			value, err := parseLiteral(l)
			if err != nil {
				return nil, err
			}
			return &literalSyntax{value: value}, nil
		}
		if _, err := l.nextToken(); err != nil {
			return nil, err
		}
		minimum := 6
		if next.kind == tokenNot {
			minimum = 3
		}
		expr, err := parseExpression(l, minimum)
		if err != nil {
			return nil, err
		}
		return &unarySyntax{op: next.kind, expr: expr}, nil
	case tokenLeftParen:
		if _, err := l.nextToken(); err != nil {
			return nil, err
		}
		expr, err := parseExpression(l, 1)
		if err != nil {
			return nil, err
		}
		if _, err := expectToken(l, tokenRightParen); err != nil {
			return nil, err
		}
		return expr, nil
	case tokenStar:
		if _, err := l.nextToken(); err != nil {
			return nil, err
		}
		return &starSyntax{}, nil
	case tokenIdentifier:
		return parseNamedExpression(l)
	default:
		return nil, fmt.Errorf("expected expression at byte %d, got %q: %w", next.pos, next.text, dberr.ErrUnsupportedOp)
	}
}

func parseNamedExpression(l *lexer) (syntaxExpr, error) {
	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, err
	}
	next, err := l.peekToken()
	if err != nil {
		return nil, err
	}
	if next.kind == tokenDot {
		if _, err := l.nextToken(); err != nil {
			return nil, err
		}
		column, err := l.nextToken()
		if err != nil {
			return nil, err
		}
		if column.kind == tokenStar {
			return &starSyntax{qualifier: name.text}, nil
		}
		if column.kind != tokenIdentifier {
			return nil, fmt.Errorf("expected column after dot: %w", dberr.ErrUnsupportedOp)
		}
		return &columnSyntax{qualifier: name.text, name: column.text}, nil
	}
	if next.kind != tokenLeftParen {
		return &columnSyntax{name: name.text}, nil
	}
	if _, err := l.nextToken(); err != nil {
		return nil, err
	}
	call := &callSyntax{name: strings.ToUpper(name.text)}
	next, err = l.peekToken()
	if err != nil {
		return nil, err
	}
	if next.kind == tokenDistinct {
		if _, err := l.nextToken(); err != nil {
			return nil, err
		}
		call.distinct = true
	}
	call.arg, err = parseExpression(l, 1)
	if err != nil {
		return nil, err
	}
	if _, err := expectToken(l, tokenRightParen); err != nil {
		return nil, err
	}
	return call, nil
}

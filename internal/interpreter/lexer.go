package interpreter

import (
	"fmt"
	"strings"

	"github.com/lainniay/godb/internal/dberr"
)

type lexer struct {
	sql             string
	pos             int
	expressionDepth int
}

// nextToken 从当前位置识别下一个 token 并保留其原始文本和字节位置
func (l *lexer) nextToken() (token, error) {
	if err := l.skipTrivia(); err != nil {
		return token{}, err
	}

	start := l.pos
	if start == len(l.sql) {
		return token{
			kind: tokenEOF,
			pos:  start,
		}, nil
	}

	var symbolKind tokenKind
	switch l.sql[l.pos] {
	case ';':
		symbolKind = tokenSemicolon
	case '(':
		symbolKind = tokenLeftParen
	case ')':
		symbolKind = tokenRightParen
	case ',':
		symbolKind = tokenComma
	case '+':
		symbolKind = tokenPlus
	case '-':
		symbolKind = tokenMinus
	case '*':
		symbolKind = tokenStar
	case '/':
		symbolKind = tokenSlash
	case '.':
		symbolKind = tokenDot
	case '=', '!', '<', '>':
		return l.readComparison()
	}

	if symbolKind != "" {
		l.pos++
		return token{
			kind: symbolKind,
			text: l.sql[start:l.pos],
			pos:  start,
		}, nil
	}

	first := l.sql[l.pos]
	if first >= '0' && first <= '9' {
		return l.readNumber(), nil
	}
	if first == '\'' {
		return l.readString()
	}
	if !((first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || first == '_') {
		l.pos++
		return token{}, fmt.Errorf(
			"unsupported character %q at byte %d: %w",
			first,
			start,
			dberr.ErrUnsupportedOp,
		)
	}

	for l.pos < len(l.sql) {
		ch := l.sql[l.pos]
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
			(ch >= '0' && ch <= '9') || ch == '_') {
			break
		}
		l.pos++
	}

	text := l.sql[start:l.pos]

	var kind tokenKind
	switch strings.ToUpper(text) {
	case "BEGIN":
		kind = tokenBegin
	case "COMMIT":
		kind = tokenCommit
	case "ROLLBACK":
		kind = tokenRollback
	case "CREATE":
		kind = tokenCreate
	case "TABLE":
		kind = tokenTable
	case "INT":
		kind = tokenInt
	case "TEXT":
		kind = tokenText
	case "FLOAT":
		kind = tokenFloat
	case "BOOL":
		kind = tokenBool
	case "PRIMARY":
		kind = tokenPrimary
	case "KEY":
		kind = tokenKey
	case "NOT":
		kind = tokenNot
	case "NULL":
		kind = tokenNull
	case "UNIQUE":
		kind = tokenUnique
	case "DEFAULT":
		kind = tokenDefault
	case "IF":
		kind = tokenIf
	case "EXISTS":
		kind = tokenExists
	case "TRUE":
		kind = tokenTrue
	case "FALSE":
		kind = tokenFalse
	case "DROP":
		kind = tokenDrop
	case "ALTER":
		kind = tokenAlter
	case "ADD":
		kind = tokenAdd
	case "COLUMN":
		kind = tokenColumn
	case "RENAME":
		kind = tokenRename
	case "TO":
		kind = tokenTo
	case "INSERT":
		kind = tokenInsert
	case "INTO":
		kind = tokenInto
	case "VALUES":
		kind = tokenValues
	case "SELECT", "FROM", "WHERE", "UPDATE", "SET", "DELETE", "AS", "AND", "OR", "IS",
		"ORDER", "BY", "ASC", "DESC", "LIMIT", "OFFSET", "JOIN", "INNER", "LEFT", "OUTER", "ON",
		"GROUP", "HAVING", "DISTINCT", "INDEX":
		kind = tokenKind(strings.ToUpper(text))
	default:
		kind = tokenIdentifier

	}

	return token{
		kind: kind,
		text: text,
		pos:  start,
	}, nil
}

// peekToken 通过副本预读 token 而不推进原始读取位置
func (l *lexer) peekToken() (token, error) {
	preview := *l
	return preview.nextToken()
}

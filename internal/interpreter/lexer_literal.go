package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/dberr"
)

// readNumber 读取整数或小数的原始文本
func (l *lexer) readNumber() token {
	start := l.pos

	for l.pos < len(l.sql) && l.sql[l.pos] >= '0' && l.sql[l.pos] <= '9' {
		l.pos++
	}

	if l.pos < len(l.sql) && l.sql[l.pos] == '.' {
		l.pos++
		for l.pos < len(l.sql) && l.sql[l.pos] >= '0' && l.sql[l.pos] <= '9' {
			l.pos++
		}
	}

	return token{
		kind: tokenNumber,
		text: l.sql[start:l.pos],
		pos:  start,
	}
}

// readString 读取 SQL 字符串并保留外层引号和成对单引号转义
func (l *lexer) readString() (token, error) {
	start := l.pos
	l.pos++

	for l.pos < len(l.sql) {

		if l.sql[l.pos] != '\'' {
			l.pos++
			continue
		}

		if l.pos+1 < len(l.sql) && l.sql[l.pos+1] == '\'' {
			l.pos += 2
			continue
		}

		l.pos++
		return token{
			kind: tokenString,
			text: l.sql[start:l.pos],
			pos:  start,
		}, nil
	}

	return token{}, fmt.Errorf(
		"unterminated string at byte %d: %w",
		start,
		dberr.ErrUnsupportedOp,
	)
}

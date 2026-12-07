package interpreter

import (
	"fmt"
	"strings"

	"github.com/lainniay/godb/internal/dberr"
)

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

func (l *lexer) readQuotedIdentifier() (token, error) {
	start := l.pos
	l.pos++
	var buf strings.Builder

	for l.pos < len(l.sql) {
		if l.sql[l.pos] != '"' {
			buf.WriteByte(l.sql[l.pos])
			l.pos++
			continue
		}
		if l.pos+1 < len(l.sql) && l.sql[l.pos+1] == '"' {
			buf.WriteByte('"')
			l.pos += 2
			continue
		}
		l.pos++
		if buf.Len() == 0 {
			return token{}, fmt.Errorf("empty quoted identifier at byte %d: %w", start, dberr.ErrUnsupportedOp)
		}
		return token{
			kind: tokenIdentifier,
			text: buf.String(),
			pos:  start,
		}, nil
	}

	return token{}, fmt.Errorf("unterminated quoted identifier at byte %d: %w", start, dberr.ErrUnsupportedOp)
}

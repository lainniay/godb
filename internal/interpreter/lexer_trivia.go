package interpreter

import (
	"fmt"
	"strings"

	"github.com/lainniay/godb/internal/dberr"
)

// skipTrivia 跳过字符串之外的空白和 SQL 注释并保留原始字节位置
func (l *lexer) skipTrivia() error {
	for l.pos < len(l.sql) {
		switch l.sql[l.pos] {
		case ' ', '\t', '\r', '\n':
			l.pos++
		default:
			if strings.HasPrefix(l.sql[l.pos:], "--") {
				for l.pos < len(l.sql) && l.sql[l.pos] != '\n' && l.sql[l.pos] != '\r' {
					l.pos++
				}
			} else if strings.HasPrefix(l.sql[l.pos:], "/*") {
				end := strings.Index(l.sql[l.pos+2:], "*/")
				if end < 0 {
					return fmt.Errorf("unterminated comment at byte %d: %w", l.pos, dberr.ErrUnsupportedOp)
				}
				l.pos += end + 4
			} else {
				return nil
			}
		}
	}
	return nil
}

// readComparison 识别单字符和双字符比较运算符
func (l *lexer) readComparison() (token, error) {
	start := l.pos
	l.pos++
	if l.pos < len(l.sql) && (l.sql[l.pos] == '=' || l.sql[start] == '<' && l.sql[l.pos] == '>') {
		l.pos++
	}
	text := l.sql[start:l.pos]
	kind := tokenKind(text)
	if text == "<>" {
		kind = tokenNeq
	}
	if text == "!" {
		return token{}, fmt.Errorf("unsupported ! at byte %d: %w", start, dberr.ErrUnsupportedOp)
	}
	return token{kind: kind, text: text, pos: start}, nil
}

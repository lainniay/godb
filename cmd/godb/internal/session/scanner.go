package session

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

type scanState uint8

const (
	scanNormal scanState = iota
	scanSingleQuote
	scanDoubleQuote
	scanLineComment
	scanBlockComment
)

// SQLScanner 增量切分按分号分隔的多条 SQL，处理引号转义与行/块注释
type SQLScanner struct {
	state  scanState
	buffer strings.Builder
	hasSQL bool
}

// Pending 报告当前缓冲中是否存在尚未结束的 SQL 或块注释
func (s *SQLScanner) Pending() bool {
	return s.hasSQL || s.state == scanBlockComment
}

// Feed 喂入一段 SQL 文本，每遇到完整语句即调用 visit
func (s *SQLScanner) Feed(line string, visit func(string) error) error {
	start := 0
	for i := 0; i < len(line); i++ {
		ch := line[i]
		switch s.state {
		case scanNormal:
			switch {
			case ch == '-' && follows(line, i, '-'):
				s.state = scanLineComment
				i++
			case ch == '/' && follows(line, i, '*'):
				s.state = scanBlockComment
				i++
			case ch == ';':
				if s.hasSQL {
					s.buffer.WriteString(line[start : i+1])
					if err := visit(s.take()); err != nil {
						return err
					}
				} else {
					s.buffer.Reset()
				}
				start = i + 1
			case ch == '\'':
				s.state = scanSingleQuote
				s.hasSQL = true
			case ch == '"':
				s.state = scanDoubleQuote
				s.hasSQL = true
			case !s.hasSQL:
				r, size := utf8.DecodeRuneInString(line[i:])
				s.hasSQL = !unicode.IsSpace(r)
				i += size - 1
			}
		case scanSingleQuote, scanDoubleQuote:
			quote := byte('\'')
			if s.state == scanDoubleQuote {
				quote = '"'
			}
			if ch == quote {
				if follows(line, i, quote) {
					i++
				} else {
					s.state = scanNormal
				}
			}
		case scanLineComment:
			if ch == '\n' {
				s.state = scanNormal
			}
		case scanBlockComment:
			if ch == '*' && follows(line, i, '/') {
				s.state = scanNormal
				i++
			}
		}
	}

	if s.Pending() {
		s.buffer.WriteString(line[start:])
	} else {
		s.buffer.Reset()
	}
	return nil
}

func follows(line string, i int, want byte) bool {
	return i+1 < len(line) && line[i+1] == want
}

// Finish 在输入结束时检查未闭合字面量或注释，并刷新尾部无分号语句
func (s *SQLScanner) Finish(visit func(string) error) error {
	switch s.state {
	case scanSingleQuote, scanDoubleQuote:
		return errors.New("unterminated SQL quote")
	case scanBlockComment:
		return errors.New("unterminated SQL block comment")
	}
	if s.hasSQL {
		return visit(s.take())
	}
	return nil
}

func (s *SQLScanner) take() string {
	sql := strings.TrimSpace(s.buffer.String())
	s.buffer.Reset()
	s.hasSQL = false
	return sql
}

package interpreter

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

// parseLiteral 将带可选数字符号的 SQL 字面量转换为类型化值
func parseLiteral(l *lexer) (datum.Value, error) {
	tok, err := l.nextToken()
	if err != nil {
		return datum.Value{}, fmt.Errorf("read literal: %w", err)
	}

	switch tok.kind {
	case tokenPlus, tokenMinus:
		sign := tok.text

		tok, err = l.nextToken()
		if err != nil {
			return datum.Value{}, fmt.Errorf("read signed number: %w", err)
		}
		if tok.kind != tokenNumber {
			return datum.Value{}, fmt.Errorf(
				"expected number after sign: %w",
				dberr.ErrUnsupportedOp,
			)
		}
		tok.text = sign + tok.text
	}

	switch tok.kind {
	case tokenTrue:
		return datum.BoolValue(true), nil
	case tokenFalse:
		return datum.BoolValue(false), nil
	case tokenNull:
		return datum.NullValue(), nil
	case tokenNumber:

		if strings.Contains(tok.text, ".") {
			value, err := strconv.ParseFloat(tok.text, 64)
			if err != nil {
				return datum.Value{}, fmt.Errorf(
					"invalid float %q (%v): %w",
					tok.text, err, dberr.ErrTypeMismatch,
				)
			}
			return datum.FloatValue(value), nil
		}

		value, err := strconv.ParseInt(tok.text, 10, 64)
		if err != nil {
			return datum.Value{}, fmt.Errorf(
				"invalid integer %q (%v): %w",
				tok.text, err, dberr.ErrTypeMismatch,
			)
		}
		return datum.IntValue(value), nil

	case tokenString:
		text := tok.text[1 : len(tok.text)-1]
		text = strings.ReplaceAll(text, "''", "'")
		return datum.TextValue(text), nil
	default:
		return datum.Value{}, fmt.Errorf(
			"unsupported literal %q at byte %d: %w",
			tok.text,
			tok.pos,
			dberr.ErrUnsupportedOp,
		)
	}
}

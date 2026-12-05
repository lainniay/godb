package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// parseQueryTail 按 SQL 顺序读取分组、HAVING、排序和分页
func parseQueryTail(l *lexer, query *selectQuery) error {
	grouped, err := consumeIf(l, tokenGroup)
	if err != nil {
		return err
	}
	if grouped {
		if _, err := expectToken(l, tokenBy); err != nil {
			return err
		}
		for {
			expr, err := parseExpression(l, 1)
			if err != nil {
				return err
			}
			query.groups = append(query.groups, expr)
			more, err := consumeIf(l, tokenComma)
			if err != nil {
				return err
			}
			if !more {
				break
			}
		}
	}
	having, err := consumeIf(l, tokenHaving)
	if err != nil {
		return err
	}
	if having {
		query.having, err = parseExpression(l, 1)
		if err != nil {
			return err
		}
	}
	ordered, err := consumeIf(l, tokenOrder)
	if err != nil {
		return err
	}
	if ordered {
		if _, err := expectToken(l, tokenBy); err != nil {
			return err
		}
		for {
			expr, err := parseExpression(l, 1)
			if err != nil {
				return err
			}
			desc, err := consumeIf(l, tokenDesc)
			if err != nil {
				return err
			}
			if !desc {
				if _, err := consumeIf(l, tokenAsc); err != nil {
					return err
				}
			}
			query.order = append(query.order, orderingSyntax{expr: expr, desc: desc})
			more, err := consumeIf(l, tokenComma)
			if err != nil {
				return err
			}
			if !more {
				break
			}
		}
	}
	limited, err := consumeIf(l, tokenLimit)
	if err != nil || !limited {
		return err
	}
	limit, err := parseNonnegativeInteger(l)
	if err != nil {
		return err
	}
	query.limit = &plan.LimitPlan{Limit: limit}
	offset, err := consumeIf(l, tokenOffset)
	if err != nil {
		return err
	}
	if offset {
		query.limit.Offset, err = parseNonnegativeInteger(l)
	}
	return err
}

// parseNonnegativeInteger 校验 LIMIT 和 OFFSET 的非负整数边界
func parseNonnegativeInteger(l *lexer) (int64, error) {
	value, err := parseLiteral(l)
	if err != nil {
		return 0, err
	}
	if value.Type != datum.TypeInt || value.Int < 0 {
		return 0, fmt.Errorf("expected nonnegative integer: %w", dberr.ErrTypeMismatch)
	}
	return value.Int, nil
}

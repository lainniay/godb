package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type selectItem struct {
	expr  syntaxExpr
	alias string
}

type orderingSyntax struct {
	expr syntaxExpr
	desc bool
}

type selectQuery struct {
	items  []selectItem
	input  plan.QueryPlan
	scope  []boundColumn
	groups []syntaxExpr
	having syntaxExpr
	order  []orderingSyntax
	limit  *plan.LimitPlan
}

// parseSelect 解析 SELECT 子句并将延迟绑定的表达式组合为查询计划
func parseSelect(l *lexer, catalog access.CatalogView) (plan.QueryPlan, error) {
	query := &selectQuery{}
	for {
		expr, err := parseExpression(l, 1)
		if err != nil {
			return nil, err
		}
		alias, err := parseAlias(l)
		if err != nil {
			return nil, err
		}
		query.items = append(query.items, selectItem{expr: expr, alias: alias})
		more, err := consumeIf(l, tokenComma)
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
	}
	if _, err := expectToken(l, tokenFrom); err != nil {
		return nil, err
	}
	input, scope, err := parseFrom(l, catalog)
	if err != nil {
		return nil, err
	}
	query.input, err = parseWhere(l, input, scope)
	if err != nil {
		return nil, err
	}
	query.scope = scope
	if err := parseQueryTail(l, query); err != nil {
		return nil, err
	}
	return buildSelect(query)
}

// consumeIf 仅在下一个 token 匹配时推进读取位置
func consumeIf(l *lexer, kind tokenKind) (bool, error) {
	next, err := l.peekToken()
	if err != nil {
		return false, err
	}
	if next.kind != kind {
		return false, nil
	}
	_, err = l.nextToken()
	return true, err
}

// parseAlias 读取 AS 显式别名或紧随其后的普通标识符别名
func parseAlias(l *lexer) (string, error) {
	explicit, err := consumeIf(l, tokenAs)
	if err != nil {
		return "", err
	}
	next, err := l.peekToken()
	if err != nil {
		return "", err
	}
	if explicit || next.kind == tokenIdentifier {
		name, err := expectToken(l, tokenIdentifier)
		return name.text, err
	}
	return "", nil
}

// parseTableSource 绑定单表及其可选别名并建立顺序扫描源
func parseTableSource(l *lexer, catalog access.CatalogView) (plan.QueryPlan, []boundColumn, error) {
	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, nil, err
	}
	table, err := resolveTable(catalog, name.text)
	if err != nil {
		return nil, nil, err
	}
	alias, err := parseAlias(l)
	if err != nil {
		return nil, nil, err
	}
	if alias == "" {
		alias = table.Name
	}
	return &plan.SeqScanPlan{TableID: table.ID, SchemaVersion: table.Version, Output: tableOutputSchema(table)}, tableColumns(table, alias), nil
}

// parseFrom 组合 INNER 和 LEFT JOIN 并按左右拼接后的列顺序绑定 ON
func parseFrom(l *lexer, catalog access.CatalogView) (plan.QueryPlan, []boundColumn, error) {
	input, scope, err := parseTableSource(l, catalog)
	if err != nil {
		return nil, nil, err
	}
	for {
		next, err := l.peekToken()
		if err != nil {
			return nil, nil, err
		}
		joinType := plan.JoinInner
		switch next.kind {
		case tokenLeft:
			joinType = plan.JoinLeft
			if _, err := l.nextToken(); err != nil {
				return nil, nil, err
			}
			if _, err := consumeIf(l, tokenOuter); err != nil {
				return nil, nil, err
			}
		case tokenInner:
			if _, err := l.nextToken(); err != nil {
				return nil, nil, err
			}
		case tokenJoin:
		default:
			return input, scope, nil
		}
		if _, err := expectToken(l, tokenJoin); err != nil {
			return nil, nil, err
		}
		right, rightScope, err := parseTableSource(l, catalog)
		if err != nil {
			return nil, nil, err
		}
		for _, leftColumn := range scope {
			if leftColumn.qualifier == rightScope[0].qualifier {
				return nil, nil, fmt.Errorf("duplicate table alias %q: %w", leftColumn.qualifier, dberr.ErrSchemaMismatch)
			}
		}
		scope = append(scope, rightScope...)
		if _, err := expectToken(l, tokenOn); err != nil {
			return nil, nil, err
		}
		condition, err := parseExpression(l, 1)
		if err != nil {
			return nil, nil, err
		}
		predicate, err := bindExpression(condition, scope)
		if err != nil {
			return nil, nil, err
		}
		if err := requireBoolean(predicate); err != nil {
			return nil, nil, err
		}
		input = &plan.JoinPlan{Left: input, Right: right, Type: joinType, Condition: predicate, Output: scopeOutput(scope)}
	}
}

// parseWhere 将可选 WHERE 绑定为原始输入上的布尔过滤
func parseWhere(l *lexer, input plan.QueryPlan, scope []boundColumn) (plan.QueryPlan, error) {
	present, err := consumeIf(l, tokenWhere)
	if err != nil || !present {
		return input, err
	}
	node, err := parseExpression(l, 1)
	if err != nil {
		return nil, err
	}
	predicate, err := bindExpression(node, scope)
	if err != nil {
		return nil, err
	}
	if err := requireBoolean(predicate); err != nil {
		return nil, err
	}
	return &plan.FilterPlan{Input: input, Predicate: predicate}, nil
}

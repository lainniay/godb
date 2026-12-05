package interpreter

import (
	"errors"
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// parseCreate 区分建表和建索引并检查可用的表目录
func parseCreate(l *lexer, catalog access.CatalogView) (plan.Statement, error) {
	next, err := l.peekToken()
	if err != nil {
		return nil, err
	}
	if next.kind != tokenTable {
		return parseCreateIndex(l, catalog)
	}
	p, err := parseCreateTable(l)
	if err != nil {
		return nil, err
	}
	if catalog != nil {
		_, err := catalog.GetTableByName(p.Schema.Name)
		if err == nil && !p.IfNotExists {
			return nil, fmt.Errorf("table %q already exists: %w", p.Schema.Name, dberr.ErrTableAlreadyExists)
		}
		if err != nil && !errors.Is(err, dberr.ErrTableNotFound) {
			return nil, fmt.Errorf("check table name: %w", err)
		}
	}
	return p, nil
}

// parseCreateIndex 将索引列名绑定为 ColumnID 并保留唯一性和 IF NOT EXISTS
func parseCreateIndex(l *lexer, catalog access.CatalogView) (*plan.CreateIndexPlan, error) {
	unique, err := consumeIf(l, tokenUnique)
	if err != nil {
		return nil, err
	}
	if _, err := expectToken(l, tokenIndex); err != nil {
		return nil, err
	}
	ifNotExists, err := parseExistenceClause(l, true)
	if err != nil {
		return nil, err
	}
	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, err
	}
	if _, err := expectToken(l, tokenOn); err != nil {
		return nil, err
	}
	tableName, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, err
	}
	table, err := resolveTable(catalog, tableName.text)
	if err != nil {
		return nil, err
	}
	next, err := l.peekToken()
	if err != nil {
		return nil, err
	}
	if next.kind != tokenLeftParen {
		return nil, fmt.Errorf("index requires a column list: %w", dberr.ErrUnsupportedOp)
	}
	indices, err := parseInsertColumns(l, table)
	if err != nil {
		return nil, err
	}
	columnIDs := make([]access.ColumnID, len(indices))
	for i, index := range indices {
		columnIDs[i] = table.Columns[index].ID
	}
	for _, index := range table.Indexes {
		if index.Name == name.text && !ifNotExists {
			return nil, fmt.Errorf("index %q already exists: %w", name.text, dberr.ErrIndexAlreadyExists)
		}
	}
	return &plan.CreateIndexPlan{IfNotExists: ifNotExists, Index: &access.IndexSchema{
		Name: name.text, TableID: table.ID, ColumnIDs: columnIDs,
		Capabilities: access.IndexCapabilities{EqualityLookup: true, RangeScan: true, OrderedScan: true, Unique: unique},
	}}, nil
}

// parseDrop 区分删表和删索引语法
func parseDrop(l *lexer, catalog access.CatalogView) (plan.Statement, error) {
	next, err := l.peekToken()
	if err != nil {
		return nil, err
	}
	if next.kind == tokenTable {
		return parseDropTable(l, catalog)
	}
	return parseDropIndex(l, catalog)
}

// parseDropIndex 在只读目录中定位索引并保留缺失对象的零 ID 语义
func parseDropIndex(l *lexer, catalog access.CatalogView) (*plan.DropIndexPlan, error) {
	if _, err := expectToken(l, tokenIndex); err != nil {
		return nil, err
	}
	ifExists, err := parseExistenceClause(l, false)
	if err != nil {
		return nil, err
	}
	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, fmt.Errorf("DROP INDEX requires a catalog: %w", dberr.ErrUnsupportedOp)
	}
	tables, err := catalog.ListTables()
	if err != nil {
		return nil, fmt.Errorf("resolve index directory: %w", err)
	}
	p := &plan.DropIndexPlan{IfExists: ifExists}
	for _, table := range tables {
		for _, index := range table.Indexes {
			if index.Name == name.text {
				if p.IndexID != 0 {
					return nil, fmt.Errorf("ambiguous index name %q: %w", name.text, dberr.ErrSchemaMismatch)
				}
				p.TableID, p.IndexID = table.ID, index.ID
			}
		}
	}
	if p.IndexID == 0 && !ifExists {
		return nil, fmt.Errorf("index %q does not exist: %w", name.text, dberr.ErrIndexNotFound)
	}
	return p, nil
}

// parseExistenceClause 读取完整的 IF EXISTS 或 IF NOT EXISTS 子句
func parseExistenceClause(l *lexer, create bool) (bool, error) {
	present, err := consumeIf(l, tokenIf)
	if err != nil || !present {
		return false, err
	}
	if create {
		if _, err := expectToken(l, tokenNot); err != nil {
			return false, err
		}
	}
	_, err = expectToken(l, tokenExists)
	return true, err
}

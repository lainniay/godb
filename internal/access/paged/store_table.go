package paged

import (
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/physical"
)

type txnTable struct {
	meta        tableMeta
	root        physical.PageID
	records     *readBTree
	indexes     []txnIndex
	constraints []indexColumns
}

type txnIndex struct {
	tableIndex
	columns indexColumns
	types   []datum.DataType
	reader  *readIndexTree
}

func (t *pagedTxn) table(db *readDatabase, id access.TableID) (*txnTable, error) {
	if table := t.tables[id]; table != nil {
		return table, nil
	}
	m, err := db.table(id)
	if err != nil {
		return nil, err
	}
	table := newTxnTable(m)
	if t.tables == nil {
		t.tables = make(map[access.TableID]*txnTable)
	}
	t.tables[id] = table
	return table, nil
}

func newTxnTable(m tableMeta) *txnTable {
	table := &txnTable{
		meta:    m,
		indexes: make([]txnIndex, len(m.indexes)),
	}
	for i, idx := range m.indexes {
		positions := make(indexColumns, len(idx.schema.ColumnIDs))
		types := make([]datum.DataType, len(positions))
		for j, id := range idx.schema.ColumnIDs {
			pos := slices.IndexFunc(m.columns, func(col access.ColumnSchema) bool {
				return col.ID == id
			})
			positions[j], types[j] = pos, m.columns[pos].Type
		}
		table.indexes[i] = txnIndex{
			tableIndex: idx,
			columns:    positions,
			types:      types,
		}
	}
	var primary indexColumns
	for i, col := range m.columns {
		if col.PrimaryKey {
			primary = append(primary, i)
		}
		if col.Unique && !table.uniqueCover(indexColumns{i}) {
			table.constraints = append(table.constraints, indexColumns{i})
		}
	}
	if len(primary) > 0 && (len(primary) > 1 || !m.columns[primary[0]].Unique) && !table.uniqueCover(primary) {
		table.constraints = append(table.constraints, primary)
	}
	return table
}

func (table *txnTable) uniqueCover(cols indexColumns) bool {
	for _, idx := range table.indexes {
		if idx.schema.Capabilities.Unique && len(idx.columns) == len(cols) && cols.isSubsetOf(idx.columns) {
			return true
		}
	}
	return false
}

func (table *txnTable) schemaCopy() *access.TableSchema {
	s := table.meta.tableSchema()
	s.Columns = slices.Clone(s.Columns)
	for i := range s.Columns {
		if v := s.Columns[i].Default; v != nil {
			s.Columns[i].Default = new(*v)
		}
	}
	for i := range s.Indexes {
		s.Indexes[i].ColumnIDs = slices.Clone(s.Indexes[i].ColumnIDs)
	}
	return &s
}

func (table *txnTable) rootID(db *readDatabase) (physical.PageID, error) {
	if table.root == 0 {
		id, err := db.tableRoot(table.meta.id)
		if err != nil {
			return 0, err
		}
		table.root = id
	}
	return table.root, nil
}

func (table *txnTable) readTree(db *readDatabase, snapshot bool) (*readBTree, error) {
	if table.records != nil {
		return table.records, nil
	}
	root, err := table.rootID(db)
	if err != nil {
		return nil, err
	}
	tree, err := openReadBTree(db.pages, root)
	if snapshot && err == nil {
		table.records = tree
	}
	return tree, err
}

func (table *txnTable) editTree(db *Database) (*BTree, error) {
	root, err := table.rootID(&db.readDatabase)
	if err != nil {
		return nil, err
	}
	return openBTreeForEdit(db.arena, root)
}

func (idx *txnIndex) readTree(db *readDatabase, snapshot bool) (*readIndexTree, error) {
	if idx.reader != nil {
		return idx.reader, nil
	}
	tree, err := openReadIndexTree(db.pages, idx.root)
	if snapshot && err == nil {
		idx.reader = tree
	}
	return tree, err
}

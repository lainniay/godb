package paged

import (
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/access/paged/catalog"
	"github.com/lainniay/godb/internal/access/paged/codec"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/physical"
)

type txnTable struct {
	meta        catalog.TableMeta
	root        physical.PageID
	records     *btree.ReadBTree
	indexes     []txnIndex
	constraints []codec.IndexColumns
}

type txnIndex struct {
	catalog.TableIndex
	columns codec.IndexColumns
	types   []datum.DataType
	reader  *btree.ReadIndexTree
}

func (t *pagedTxn) table(db *catalog.ReadDatabase, id access.TableID) (*txnTable, error) {
	if table := t.tables[id]; table != nil {
		return table, nil
	}
	m, err := db.Table(id)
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

func newTxnTable(m catalog.TableMeta) *txnTable {
	table := &txnTable{
		meta:    m,
		indexes: make([]txnIndex, len(m.Indexes)),
	}
	for i, idx := range m.Indexes {
		positions := make(codec.IndexColumns, len(idx.Schema.ColumnIDs))
		types := make([]datum.DataType, len(positions))
		for j, id := range idx.Schema.ColumnIDs {
			pos := slices.IndexFunc(m.Columns, func(col access.ColumnSchema) bool {
				return col.ID == id
			})
			positions[j], types[j] = pos, m.Columns[pos].Type
		}
		table.indexes[i] = txnIndex{
			TableIndex: idx,
			columns:    positions,
			types:      types,
		}
	}
	var primary codec.IndexColumns
	for i, col := range m.Columns {
		if col.PrimaryKey {
			primary = append(primary, i)
		}
		if col.Unique && !table.uniqueCover(codec.IndexColumns{i}) {
			table.constraints = append(table.constraints, codec.IndexColumns{i})
		}
	}
	if len(primary) > 0 && (len(primary) > 1 || !m.Columns[primary[0]].Unique) && !table.uniqueCover(primary) {
		table.constraints = append(table.constraints, primary)
	}
	return table
}

func (table *txnTable) uniqueCover(cols codec.IndexColumns) bool {
	for _, idx := range table.indexes {
		if idx.Schema.Capabilities.Unique && len(idx.columns) == len(cols) && cols.IsSubsetOf(idx.columns) {
			return true
		}
	}
	return false
}

func (table *txnTable) schemaCopy() *access.TableSchema {
	s := table.meta.TableSchema()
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

func (table *txnTable) rootID(db *catalog.ReadDatabase) (physical.PageID, error) {
	if table.root == 0 {
		id, err := db.TableRoot(table.meta.ID)
		if err != nil {
			return 0, err
		}
		table.root = id
	}
	return table.root, nil
}

func (table *txnTable) readTree(db *catalog.ReadDatabase, snapshot bool) (*btree.ReadBTree, error) {
	if table.records != nil {
		return table.records, nil
	}
	root, err := table.rootID(db)
	if err != nil {
		return nil, err
	}
	tree, err := btree.OpenReadBTree(db.Pages(), root)
	if snapshot && err == nil {
		table.records = tree
	}
	return tree, err
}

func (table *txnTable) editTree(db *catalog.Database) (*btree.BTree, error) {
	root, err := table.rootID(db.ReadView())
	if err != nil {
		return nil, err
	}
	return btree.OpenBTreeForEdit(db.Arena(), root)
}

func (idx *txnIndex) readTree(db *catalog.ReadDatabase, snapshot bool) (*btree.ReadIndexTree, error) {
	if idx.reader != nil {
		return idx.reader, nil
	}
	tree, err := btree.OpenReadIndexTree(db.Pages(), idx.Root)
	if snapshot && err == nil {
		idx.reader = tree
	}
	return tree, err
}

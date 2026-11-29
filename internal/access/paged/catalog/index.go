package catalog

import (
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/access/paged/codec"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

func prepareConstraintIndex(m *TableMeta, name string, cols []access.ColumnID, primary bool) error {
	_, err := prepareCatalogIndex(m, access.IndexSchema{
		Name:      name,
		ColumnIDs: cols,
		Primary:   primary,
		Capabilities: access.IndexCapabilities{
			Unique: true,
		},
	})
	return err
}

func prepareCatalogIndex(m *TableMeta, idx access.IndexSchema) ([]int, error) {
	if idx.Name == "" || len(idx.ColumnIDs) == 0 {
		return nil, dberr.ErrSchemaMismatch
	}
	for _, existing := range m.Indexes {
		if existing.Schema.Name == idx.Name || (existing.Schema.Primary && idx.Primary) {
			return nil, dberr.ErrIndexAlreadyExists
		}
	}
	positions := make([]int, len(idx.ColumnIDs))
	for i, id := range idx.ColumnIDs {
		if slices.Contains(idx.ColumnIDs[:i], id) {
			return nil, dberr.ErrSchemaMismatch
		}
		pos := slices.IndexFunc(m.Columns, func(col access.ColumnSchema) bool {
			return col.ID == id
		})
		if pos < 0 {
			return nil, dberr.ErrColumnNotFound
		}
		positions[i] = pos
	}
	idx.ColumnIDs = slices.Clone(idx.ColumnIDs)
	idx.Capabilities = access.IndexCapabilities{
		EqualityLookup: true,
		RangeScan:      true,
		OrderedScan:    true,
		Unique:         idx.Primary || idx.Capabilities.Unique,
	}
	m.Indexes = append(m.Indexes, TableIndex{
		Schema: idx,
	})
	return positions, nil
}

type indexBackfill struct {
	keys []codec.EncodedIndexKey
	seen map[string]struct{}
}

func newIndexBackfill(unique bool) indexBackfill {
	var backfill indexBackfill
	if unique {
		backfill.seen = make(map[string]struct{})
	}
	return backfill
}

func (b *indexBackfill) add(values []datum.Value, rowKey btree.TreeKey) error {
	key, err := codec.EncodeIndexKey(values, rowKey)
	if err != nil {
		return err
	}
	if b.seen != nil && !codec.HasNullIndexValue(values) {
		prefix := string(key.Prefix())
		if _, found := b.seen[prefix]; found {
			return dberr.ErrDuplicateKey
		}
		b.seen[prefix] = struct{}{}
	}
	b.keys = append(b.keys, key)
	return nil
}

func (db *Database) buildIndex(tableID access.TableID, id access.IndexID, idx *TableIndex, keys []codec.EncodedIndexKey) error {
	tree, err := btree.CreateIndexTree(db.arena)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := tree.AddRaw(key); err != nil {
			return err
		}
	}
	idx.Schema.ID, idx.Schema.TableID = id, tableID
	idx.Root = tree.RootPageID()
	return nil
}

// CreateIndex 校验现有记录并建立索引，成功前不发布索引元数据
func (db *Database) CreateIndex(spec *access.IndexSchema) (*access.IndexSchema, error) {
	if spec == nil {
		return nil, dberr.ErrSchemaMismatch
	}
	m, err := db.Table(spec.TableID)
	if err != nil {
		return nil, err
	}
	before := m.TableSchema()
	positions, err := prepareCatalogIndex(&m, *spec)
	if err != nil {
		return nil, err
	}
	if err := checkTableMetaSize(m); err != nil {
		return nil, err
	}
	tree, err := db.TableTree(m.ID)
	if err != nil {
		return nil, err
	}
	idx := &m.Indexes[len(m.Indexes)-1]
	backfill := newIndexBackfill(idx.Schema.Capabilities.Unique)
	for entry, err := range tree.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		row, err := codec.DecodeRow(before, entry.Row)
		if err != nil {
			return nil, err
		}
		if err := backfill.add(codec.IndexValues(row, positions), entry.Key); err != nil {
			return nil, err
		}
	}

	_, id, err := db.reserveCatalogIDs(false, 1)
	if err != nil {
		return nil, err
	}
	if err := db.buildIndex(m.ID, id, idx, backfill.keys); err != nil {
		return nil, err
	}
	if err := db.saveTable(m); err != nil {
		return nil, err
	}
	return &idx.Schema, nil
}

// DropIndex 释放索引页并移除表元数据中的对应定义
func (db *Database) DropIndex(tableID access.TableID, indexID access.IndexID) error {
	m, err := db.Table(tableID)
	if err != nil {
		return err
	}
	position := slices.IndexFunc(m.Indexes, func(idx TableIndex) bool {
		return idx.Schema.ID == indexID
	})
	if position < 0 {
		return dberr.ErrIndexNotFound
	}
	tree, err := db.TableTree(tableID)
	if err != nil {
		return err
	}
	if err := db.dropIndexTree(m.Indexes[position].Root, tree.RootPageID()); err != nil {
		return err
	}
	m.Indexes = slices.Delete(m.Indexes, position, position+1)
	return db.saveTable(m)
}

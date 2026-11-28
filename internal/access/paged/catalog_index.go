package paged

import (
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

func prepareConstraintIndex(m *tableMeta, name string, cols []access.ColumnID, primary bool) error {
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

func prepareCatalogIndex(m *tableMeta, idx access.IndexSchema) ([]int, error) {
	if idx.Name == "" || len(idx.ColumnIDs) == 0 {
		return nil, dberr.ErrSchemaMismatch
	}
	for _, existing := range m.indexes {
		if existing.schema.Name == idx.Name || (existing.schema.Primary && idx.Primary) {
			return nil, dberr.ErrIndexAlreadyExists
		}
	}
	positions := make([]int, len(idx.ColumnIDs))
	for i, id := range idx.ColumnIDs {
		if slices.Contains(idx.ColumnIDs[:i], id) {
			return nil, dberr.ErrSchemaMismatch
		}
		pos := slices.IndexFunc(m.columns, func(col access.ColumnSchema) bool {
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
	m.indexes = append(m.indexes, tableIndex{
		schema: idx,
	})
	return positions, nil
}

type indexBackfill struct {
	keys []encodedIndexKey
	seen map[string]struct{}
}

func newIndexBackfill(unique bool) indexBackfill {
	var backfill indexBackfill
	if unique {
		backfill.seen = make(map[string]struct{})
	}
	return backfill
}

func (b *indexBackfill) add(values []datum.Value, rowKey TreeKey) error {
	key, err := encodeIndexKey(values, rowKey)
	if err != nil {
		return err
	}
	if b.seen != nil && !hasNullIndexValue(values) {
		prefix := string(key.prefix())
		if _, found := b.seen[prefix]; found {
			return dberr.ErrDuplicateKey
		}
		b.seen[prefix] = struct{}{}
	}
	b.keys = append(b.keys, key)
	return nil
}

func (db *Database) buildIndex(tableID access.TableID, id access.IndexID, idx *tableIndex, keys []encodedIndexKey) error {
	tree, err := CreateIndexTree(db.arena)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := tree.add(key); err != nil {
			return err
		}
	}
	idx.schema.ID, idx.schema.TableID = id, tableID
	idx.root = tree.RootPageID()
	return nil
}

// CreateIndex 校验现有记录并建立索引，成功前不发布索引元数据
func (db *Database) CreateIndex(spec *access.IndexSchema) (*access.IndexSchema, error) {
	if spec == nil {
		return nil, dberr.ErrSchemaMismatch
	}
	m, err := db.table(spec.TableID)
	if err != nil {
		return nil, err
	}
	before := m.tableSchema()
	positions, err := prepareCatalogIndex(&m, *spec)
	if err != nil {
		return nil, err
	}
	if err := checkTableMetaSize(m); err != nil {
		return nil, err
	}
	tree, err := db.TableTree(m.id)
	if err != nil {
		return nil, err
	}
	idx := &m.indexes[len(m.indexes)-1]
	backfill := newIndexBackfill(idx.schema.Capabilities.Unique)
	for entry, err := range tree.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		row, err := DecodeRow(before, entry.Row)
		if err != nil {
			return nil, err
		}
		if err := backfill.add(indexValues(row, positions), entry.Key); err != nil {
			return nil, err
		}
	}

	_, id, err := db.reserveCatalogIDs(false, 1)
	if err != nil {
		return nil, err
	}
	if err := db.buildIndex(m.id, id, idx, backfill.keys); err != nil {
		return nil, err
	}
	if err := db.saveTable(m); err != nil {
		return nil, err
	}
	return &idx.schema, nil
}

// DropIndex 释放索引页并移除表元数据中的对应定义
func (db *Database) DropIndex(tableID access.TableID, indexID access.IndexID) error {
	m, err := db.table(tableID)
	if err != nil {
		return err
	}
	position := slices.IndexFunc(m.indexes, func(idx tableIndex) bool {
		return idx.schema.ID == indexID
	})
	if position < 0 {
		return dberr.ErrIndexNotFound
	}
	tree, err := db.TableTree(tableID)
	if err != nil {
		return err
	}
	if err := db.dropIndexTree(m.indexes[position].root, tree.RootPageID()); err != nil {
		return err
	}
	m.indexes = slices.Delete(m.indexes, position, position+1)
	return db.saveTable(m)
}

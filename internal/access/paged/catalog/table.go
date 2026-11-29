package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/access/paged/codec"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

// TableIndex 绑定持久化索引定义与其 B+ Tree 根页号
type TableIndex struct {
	Schema access.IndexSchema
	Root   physical.PageID
}

// TableMeta 描述系统 Schema 树中持久化的单表元数据与自增计数器
type TableMeta struct {
	ID           access.TableID
	Name         string
	Version      access.SchemaVersion
	Columns      []access.ColumnSchema
	Indexes      []TableIndex
	NextColumnID access.ColumnID
	NextRowID    uint64
}

// TableSchema 构造对外可见的 TableSchema 视图（浅拷贝列定义切片）
func (m TableMeta) TableSchema() access.TableSchema {
	s := access.TableSchema{
		ID:      m.ID,
		Name:    m.Name,
		Version: m.Version,
		Columns: m.Columns,
	}
	if len(m.Indexes) > 0 {
		s.Indexes = make([]access.IndexSchema, len(m.Indexes))
		for i, index := range m.Indexes {
			s.Indexes[i] = index.Schema
		}
	}
	return s
}

func tableMetaKey(id access.TableID) btree.TreeKey {
	var key btree.TreeKey
	binary.BigEndian.PutUint64(key[:], uint64(id))
	return key
}

func encodeTableMeta(m TableMeta) ([]byte, error) {
	w := codec.BinaryWriter{
		Data: make([]byte, 0),
	}
	if err := writeTableMeta(&w, m); err != nil {
		return nil, err
	}
	return w.Data, nil
}

func writeTableMeta(w *codec.BinaryWriter, m TableMeta) error {
	if err := w.TableHeader(m.ID, m.Version, m.Name, m.Columns, len(m.Indexes)); err != nil {
		return err
	}
	for _, index := range m.Indexes {
		if err := w.Index(index.Schema); err != nil {
			return err
		}
	}
	w.Uint32(uint32(m.NextColumnID))
	w.Uint64(m.NextRowID)
	for _, index := range m.Indexes {
		w.Uint64(uint64(index.Root))
	}
	return nil
}

func decodeTableMeta(key btree.TreeKey, data []byte) (TableMeta, error) {
	var m TableMeta
	r := codec.BinaryReader(data)
	schema, err := r.TableSchema()
	if err != nil {
		return m, err
	}
	if key != tableMetaKey(schema.ID) {
		return m, fmt.Errorf("schema tree key does not match table %d", schema.ID)
	}
	columnID, err := r.Uint32()
	if err != nil {
		return m, err
	}
	rowID, err := r.Uint64()
	if err != nil {
		return m, err
	}
	if len(r)%btree.PageIDSize != 0 || len(r)/btree.PageIDSize != len(schema.Indexes) {
		return m, errors.New("index root list length does not match schema")
	}
	m.ID = schema.ID
	m.Name = schema.Name
	m.Version = schema.Version
	m.Columns = schema.Columns
	m.NextColumnID = access.ColumnID(columnID)
	m.NextRowID = rowID
	if len(schema.Indexes) > 0 {
		m.Indexes = make([]TableIndex, len(schema.Indexes))
	}
	for i, index := range schema.Indexes {
		m.Indexes[i] = TableIndex{
			Schema: index,
			Root:   physical.PageID(binary.BigEndian.Uint64(r)),
		}
		r = r[btree.PageIDSize:]
	}
	return m, m.checkReferences()
}

func (m TableMeta) checkReferences() error {
	if m.ID == 0 || m.ID > maxTableID || m.Version == 0 {
		return fmt.Errorf("invalid table ID %d or version %d", m.ID, m.Version)
	}
	columns := make(map[access.ColumnID]struct{}, len(m.Columns))
	for _, c := range m.Columns {
		if _, duplicate := columns[c.ID]; c.ID == 0 || c.ID > m.NextColumnID || duplicate {
			return fmt.Errorf("invalid column ID %d in table %d", c.ID, m.ID)
		}
		columns[c.ID] = struct{}{}
	}
	indexes := make(map[access.IndexID]struct{}, len(m.Indexes))
	roots := make(map[physical.PageID]struct{}, len(m.Indexes))
	for _, entry := range m.Indexes {
		index := entry.Schema
		if _, duplicate := indexes[index.ID]; index.TableID != m.ID || index.ID == 0 || duplicate {
			return fmt.Errorf("invalid index ID %d or owner %d in table %d", index.ID, index.TableID, m.ID)
		}
		indexes[index.ID] = struct{}{}
		root := entry.Root
		if _, duplicate := roots[root]; root == 0 || duplicate {
			return fmt.Errorf("invalid root page %d for index %d", root, index.ID)
		}
		roots[root] = struct{}{}
		if len(index.ColumnIDs) == 0 {
			return fmt.Errorf("index %d has no columns", index.ID)
		}
		used := make(map[access.ColumnID]struct{}, len(index.ColumnIDs))
		for _, id := range index.ColumnIDs {
			if _, present := columns[id]; !present {
				return fmt.Errorf("index %d refers to missing column %d", index.ID, id)
			}
			if _, duplicate := used[id]; duplicate {
				return fmt.Errorf("index %d repeats column %d", index.ID, id)
			}
			used[id] = struct{}{}
		}
	}
	return nil
}

var _ access.CatalogView = (*Database)(nil)

// Table 按 TableID 读取并校验系统 Schema 树中的表元数据
func (db *ReadDatabase) Table(id access.TableID) (TableMeta, error) {
	key := tableMetaKey(id)
	data, found, err := db.schemas.FindBorrowed(key)
	if err == nil && !found {
		err = dberr.ErrTableNotFound
	}
	if err != nil {
		var empty TableMeta
		return empty, err
	}
	return decodeTableMeta(key, data)
}

func (db *ReadDatabase) GetTableByID(id access.TableID) (*access.TableSchema, error) {
	m, err := db.Table(id)
	if err != nil {
		return nil, err
	}
	return new(m.TableSchema()), nil
}

// GetTableByName 按表名扫描当前视图的系统 Schema 树
func (db *ReadDatabase) GetTableByName(name string) (*access.TableSchema, error) {
	for entry, err := range db.schemas.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		m, err := decodeTableMeta(entry.Key, entry.Row)
		if err != nil {
			return nil, err
		}
		if m.Name == name {
			return new(m.TableSchema()), nil
		}
	}
	return nil, dberr.ErrTableNotFound
}

// ListTables 按 TableID 递增顺序返回当前视图可见的表
func (db *ReadDatabase) ListTables() ([]*access.TableSchema, error) {
	var tables []*access.TableSchema
	for entry, err := range db.schemas.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		m, err := decodeTableMeta(entry.Key, entry.Row)
		if err != nil {
			return nil, err
		}
		tables = append(tables, new(m.TableSchema()))
	}
	return tables, nil
}

// TableTree 通过两级目录打开表记录树
func (db *Database) TableTree(id access.TableID) (*btree.BTree, error) {
	root, err := db.TableRoot(id)
	if err != nil {
		return nil, err
	}
	return btree.OpenBTree(db.arena, root)
}

// TableRoot 在两级表目录中查找指定表的记录树根页号
func (db *ReadDatabase) TableRoot(id access.TableID) (physical.PageID, error) {
	root, found, err := db.directory.lookup(id)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, dberr.ErrTableNotFound
	}
	return root, nil
}

func (db *Database) saveTable(m TableMeta) error {
	return db.schemas.UpdateRaw(tableMetaKey(m.ID), encodeValidatedTableMeta(m))
}

func encodeValidatedTableMeta(m TableMeta) []byte {
	data, err := encodeTableMeta(m)
	if err != nil {
		panic(err)
	}
	return data
}

// AllocateRowKey 从表的持久化计数器签发当前批次的新行键
func (db *Database) AllocateRowKey(id access.TableID) (btree.TreeKey, error) {
	var key btree.TreeKey
	m, err := db.Table(id)
	if err != nil {
		return key, err
	}
	return db.AllocateRowKeyForMeta(&m)
}

// AllocateRowKeyForMeta 递增已加载表元数据的行计数器并同步落入当前批次
func (db *Database) AllocateRowKeyForMeta(m *TableMeta) (btree.TreeKey, error) {
	var key btree.TreeKey
	if m.NextRowID == math.MaxUint64 {
		return key, errors.New("row ID space exhausted")
	}
	updated := *m
	updated.NextRowID++
	if err := db.saveTable(updated); err != nil {
		return key, err
	}
	m.NextRowID = updated.NextRowID
	binary.BigEndian.PutUint64(key[:], m.NextRowID)
	return key, nil
}

func (db *Database) availableName(name string) error {
	if name == "" {
		return dberr.ErrSchemaMismatch
	}
	_, err := db.GetTableByName(name)
	if errors.Is(err, dberr.ErrTableNotFound) {
		return nil
	}
	if err == nil {
		return dberr.ErrTableAlreadyExists
	}
	return err
}

func addCatalogColumn(m *TableMeta, col access.ColumnSchema) error {
	if col.Name == "" {
		return dberr.ErrSchemaMismatch
	}
	if !codec.ValidColumnType(col.Type) {
		return dberr.ErrTypeMismatch
	}
	if columnPosition(m.Columns, col.Name) >= 0 {
		return dberr.ErrColumnAlreadyExist
	}
	if col.PrimaryKey {
		col.NotNull = true
	}
	if col.Default != nil {
		value := *col.Default
		if value.IsNull() {
			if col.NotNull {
				return dberr.ErrNotNullViolation
			}
		} else if value.Type != col.Type {
			return dberr.ErrTypeMismatch
		}
		col.Default = &value
	}
	if m.NextColumnID == math.MaxUint32 {
		return errors.New("column ID space exhausted")
	}
	m.NextColumnID++
	col.ID = m.NextColumnID
	m.Columns = append(m.Columns, col)
	return nil
}

func columnPosition(cols []access.ColumnSchema, name string) int {
	return slices.IndexFunc(cols, func(col access.ColumnSchema) bool {
		return col.Name == name
	})
}

// CreateTable 分配表、列、索引及各自的树根，在当前批次写入目录和系统 Schema 树
func (db *Database) CreateTable(spec *access.TableSchema) (*access.TableSchema, error) {
	if spec == nil || len(spec.Columns) == 0 {
		return nil, dberr.ErrSchemaMismatch
	}
	if err := db.availableName(spec.Name); err != nil {
		return nil, err
	}
	var m TableMeta
	m.Name, m.Version = spec.Name, 1
	var primary []access.ColumnID
	for _, col := range spec.Columns {
		if err := addCatalogColumn(&m, col); err != nil {
			return nil, err
		}
		if col.PrimaryKey {
			primary = append(primary, m.NextColumnID)
		}
	}
	if len(primary) > 0 {
		if err := prepareConstraintIndex(&m, "pk_"+spec.Name, primary, true); err != nil {
			return nil, err
		}
	}
	for i, col := range m.Columns {
		if col.PrimaryKey && len(primary) == 1 {
			m.Columns[i].Unique = true
		} else if col.Unique {
			if err := prepareConstraintIndex(&m, "uq_"+spec.Name+"_"+col.Name, []access.ColumnID{col.ID}, false); err != nil {
				return nil, err
			}
		}
	}
	for _, idx := range spec.Indexes {
		if _, err := prepareCatalogIndex(&m, idx); err != nil {
			return nil, err
		}
	}
	if err := checkTableMetaSize(m); err != nil {
		return nil, err
	}

	id, firstIndexID, err := db.reserveCatalogIDs(true, len(m.Indexes))
	if err != nil {
		return nil, err
	}
	m.ID = id
	for i := range m.Indexes {
		if err := db.buildIndex(id, firstIndexID+access.IndexID(i), &m.Indexes[i], nil); err != nil {
			return nil, err
		}
	}
	data := encodeValidatedTableMeta(m)
	tree, err := btree.CreateBTree(db.arena)
	if err != nil {
		return nil, err
	}
	if err := db.directory.insert(id, tree.RootPageID()); err != nil {
		return nil, err
	}
	if err := db.schemas.AddRaw(tableMetaKey(id), data); err != nil {
		return nil, err
	}
	return new(m.TableSchema()), nil
}

func checkTableMetaSize(m TableMeta) error {
	var w codec.BinaryWriter
	if err := writeTableMeta(&w, m); err != nil {
		return err
	}
	if w.Size > btree.MaxRowSize {
		return fmt.Errorf("schema record length %d exceeds maximum %d: %w", w.Size, btree.MaxRowSize, os.ErrInvalid)
	}
	return nil
}

func (db *Database) dropIndexTree(root, recordRoot physical.PageID) error {
	if root == recordRoot || root == db.schemas.RootPageID() || root == db.directory.root.ID() {
		return fmt.Errorf("index root aliases reserved page %d", root)
	}
	tree, err := btree.OpenIndexTreeForEdit(db.arena, root)
	if err != nil {
		return err
	}
	return tree.Drop()
}

// DropTable 在同一批次释放记录树和索引树，移除目录映射和系统元数据
func (db *Database) DropTable(id access.TableID) error {
	m, err := db.Table(id)
	if err != nil {
		return err
	}
	tree, err := db.TableTree(id)
	if err != nil {
		return err
	}
	for _, index := range m.Indexes {
		if err := db.dropIndexTree(index.Root, tree.RootPageID()); err != nil {
			return err
		}
	}
	if err := tree.Drop(); err != nil {
		return err
	}
	if err := db.directory.remove(id); err != nil {
		return err
	}
	return db.schemas.Delete(tableMetaKey(id))
}

// AlterTable 更新表定义和版本，加删列时按原行键改写现有记录
func (db *Database) AlterTable(id access.TableID, action access.AlterAction) (*access.TableSchema, error) {
	m, err := db.Table(id)
	if err != nil {
		return nil, err
	}
	if m.Version == math.MaxUint64 {
		return nil, dberr.ErrSchemaConflict
	}
	switch a := action.(type) {
	case *access.RenameTableAction:
		if a == nil {
			return nil, dberr.ErrUnsupportedOp
		}
		if m.Name != a.NewName {
			if err := db.availableName(a.NewName); err != nil {
				return nil, err
			}
			m.Name = a.NewName
			if err := checkTableMetaSize(m); err != nil {
				return nil, err
			}
		}
	case *access.RenameColumnAction:
		if a == nil {
			return nil, dberr.ErrUnsupportedOp
		}
		at := columnPosition(m.Columns, a.ColumnName)
		if at < 0 {
			return nil, dberr.ErrColumnNotFound
		}
		if a.NewName == "" {
			return nil, dberr.ErrSchemaMismatch
		}
		if other := columnPosition(m.Columns, a.NewName); other >= 0 && other != at {
			return nil, dberr.ErrColumnAlreadyExist
		}
		m.Columns[at].Name = a.NewName
		if err := checkTableMetaSize(m); err != nil {
			return nil, err
		}
	case *access.AddColumnAction:
		if a == nil {
			return nil, dberr.ErrUnsupportedOp
		}
		if err := db.addTableColumn(&m, a.Column); err != nil {
			return nil, err
		}
	case *access.DropColumnAction:
		if a == nil {
			return nil, dberr.ErrUnsupportedOp
		}
		if err := db.dropTableColumn(&m, a.ColumnName); err != nil {
			return nil, err
		}
	default:
		return nil, dberr.ErrUnsupportedOp
	}
	m.Version++
	if err := db.saveTable(m); err != nil {
		return nil, err
	}
	return new(m.TableSchema()), nil
}

func (db *Database) addTableColumn(m *TableMeta, col access.ColumnSchema) error {
	before := m.TableSchema()
	if err := addCatalogColumn(m, col); err != nil {
		return err
	}
	if col.PrimaryKey && slices.ContainsFunc(before.Columns, func(column access.ColumnSchema) bool {
		return column.PrimaryKey
	}) {
		return dberr.ErrIndexAlreadyExists
	}
	if col.PrimaryKey {
		m.Columns[len(m.Columns)-1].Unique = true
	}
	fill := datum.NullValue()
	if col.Default != nil {
		fill = *col.Default
	}
	constrained := col.PrimaryKey || col.Unique
	var backfill indexBackfill
	if constrained {
		name := "uq_" + m.Name + "_" + col.Name
		if col.PrimaryKey {
			name = "pk_" + m.Name
		}
		if err := prepareConstraintIndex(m, name, []access.ColumnID{m.NextColumnID}, col.PrimaryKey); err != nil {
			return err
		}
		backfill = newIndexBackfill(true)
	}
	if err := checkTableMetaSize(*m); err != nil {
		return err
	}
	tree, err := db.TableTree(m.ID)
	if err != nil {
		return err
	}
	updates, err := prepareTableRows(tree, before, m.TableSchema(), func(key btree.TreeKey, row datum.Row) (datum.Row, error) {
		if constrained {
			if err := backfill.add([]datum.Value{fill}, key); err != nil {
				return nil, err
			}
		}
		return append(row, fill), nil
	})
	if err != nil {
		return err
	}
	if constrained {
		_, indexID, err := db.reserveCatalogIDs(false, 1)
		if err != nil {
			return err
		}
		if err := db.buildIndex(m.ID, indexID, &m.Indexes[len(m.Indexes)-1], backfill.keys); err != nil {
			return err
		}
	}
	return updateTableRows(tree, updates)
}

func (db *Database) dropTableColumn(m *TableMeta, name string) error {
	at := columnPosition(m.Columns, name)
	if at < 0 {
		return dberr.ErrColumnNotFound
	}
	if len(m.Columns) == 1 {
		return dberr.ErrSchemaMismatch
	}
	tree, err := db.TableTree(m.ID)
	if err != nil {
		return err
	}
	before := m.TableSchema()
	id := before.Columns[at].ID
	m.Columns = slices.Delete(slices.Clone(before.Columns), at, at+1)
	if before.Columns[at].PrimaryKey {
		for i := range m.Columns {
			m.Columns[i].PrimaryKey = false
		}
	}
	updates, err := prepareTableRows(tree, before, m.TableSchema(), func(_ btree.TreeKey, row datum.Row) (datum.Row, error) {
		return slices.Delete(row, at, at+1), nil
	})
	if err != nil {
		return err
	}
	if err := updateTableRows(tree, updates); err != nil {
		return err
	}
	for i := len(m.Indexes) - 1; i >= 0; i-- {
		if slices.Contains(m.Indexes[i].Schema.ColumnIDs, id) {
			if err := db.dropIndexTree(m.Indexes[i].Root, tree.RootPageID()); err != nil {
				return err
			}
			m.Indexes = slices.Delete(m.Indexes, i, i+1)
		}
	}
	return nil
}

func prepareTableRows(tree *btree.BTree, before, after access.TableSchema, change func(btree.TreeKey, datum.Row) (datum.Row, error)) ([]btree.Entry, error) {
	var updates []btree.Entry
	for entry, err := range tree.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		row, err := codec.DecodeRow(before, entry.Row)
		if err != nil {
			return nil, err
		}
		row, err = change(entry.Key, row)
		if err != nil {
			return nil, err
		}
		entry.Row, err = codec.EncodeRow(after, row)
		if err != nil {
			return nil, err
		}
		if err := btree.CheckRowSize(entry.Row); err != nil {
			return nil, err
		}
		updates = append(updates, entry)
	}
	return updates, nil
}

func updateTableRows(tree *btree.BTree, updates []btree.Entry) error {
	for _, entry := range updates {
		if err := tree.UpdateRaw(entry.Key, entry.Row); err != nil {
			return err
		}
	}
	return nil
}

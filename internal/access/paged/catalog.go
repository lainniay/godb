package paged

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

type tableIndex struct {
	schema access.IndexSchema
	root   physical.PageID
}

type tableMeta struct {
	id           access.TableID
	name         string
	version      access.SchemaVersion
	columns      []access.ColumnSchema
	indexes      []tableIndex
	nextColumnID access.ColumnID
	nextRowID    uint64
}

func (m tableMeta) tableSchema() access.TableSchema {
	s := access.TableSchema{
		ID:      m.id,
		Name:    m.name,
		Version: m.version,
		Columns: m.columns,
	}
	if len(m.indexes) > 0 {
		s.Indexes = make([]access.IndexSchema, len(m.indexes))
		for i, index := range m.indexes {
			s.Indexes[i] = index.schema
		}
	}
	return s
}

func tableMetaKey(id access.TableID) TreeKey {
	var key TreeKey
	binary.BigEndian.PutUint64(key[:], uint64(id))
	return key
}

func encodeTableMeta(m tableMeta) ([]byte, error) {
	w := binaryWriter{
		data: make([]byte, 0),
	}
	if err := w.tableMeta(m); err != nil {
		return nil, err
	}
	return w.data, nil
}

func (w *binaryWriter) tableMeta(m tableMeta) error {
	if err := w.tableHeader(m.id, m.version, m.name, m.columns, len(m.indexes)); err != nil {
		return err
	}
	for _, index := range m.indexes {
		if err := w.index(index.schema); err != nil {
			return err
		}
	}
	w.uint32(uint32(m.nextColumnID))
	w.uint64(m.nextRowID)
	for _, index := range m.indexes {
		w.uint64(uint64(index.root))
	}
	return nil
}

func decodeTableMeta(key TreeKey, data []byte) (tableMeta, error) {
	var m tableMeta
	r := binaryReader(data)
	schema, err := readTableSchema(&r)
	if err != nil {
		return m, err
	}
	if key != tableMetaKey(schema.ID) {
		return m, fmt.Errorf("schema tree key does not match table %d", schema.ID)
	}
	columnID, err := r.uint32()
	if err != nil {
		return m, err
	}
	rowID, err := r.uint64()
	if err != nil {
		return m, err
	}
	if len(r)%pageIDSize != 0 || len(r)/pageIDSize != len(schema.Indexes) {
		return m, errors.New("index root list length does not match schema")
	}
	m.id = schema.ID
	m.name = schema.Name
	m.version = schema.Version
	m.columns = schema.Columns
	m.nextColumnID = access.ColumnID(columnID)
	m.nextRowID = rowID
	if len(schema.Indexes) > 0 {
		m.indexes = make([]tableIndex, len(schema.Indexes))
	}
	for i, index := range schema.Indexes {
		m.indexes[i] = tableIndex{
			schema: index,
			root:   physical.PageID(binary.BigEndian.Uint64(r)),
		}
		r = r[pageIDSize:]
	}
	return m, m.checkReferences()
}

func (m tableMeta) checkReferences() error {
	if m.id == 0 || m.id > maxTableID || m.version == 0 {
		return fmt.Errorf("invalid table ID %d or version %d", m.id, m.version)
	}
	columns := make(map[access.ColumnID]struct{}, len(m.columns))
	for _, c := range m.columns {
		if _, duplicate := columns[c.ID]; c.ID == 0 || c.ID > m.nextColumnID || duplicate {
			return fmt.Errorf("invalid column ID %d in table %d", c.ID, m.id)
		}
		columns[c.ID] = struct{}{}
	}
	indexes := make(map[access.IndexID]struct{}, len(m.indexes))
	roots := make(map[physical.PageID]struct{}, len(m.indexes))
	for _, entry := range m.indexes {
		index := entry.schema
		if _, duplicate := indexes[index.ID]; index.TableID != m.id || index.ID == 0 || duplicate {
			return fmt.Errorf("invalid index ID %d or owner %d in table %d", index.ID, index.TableID, m.id)
		}
		indexes[index.ID] = struct{}{}
		root := entry.root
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

func (db *readDatabase) table(id access.TableID) (tableMeta, error) {
	key := tableMetaKey(id)
	data, found, err := db.schemas.find(key)
	if err == nil && !found {
		err = dberr.ErrTableNotFound
	}
	if err != nil {
		var empty tableMeta
		return empty, err
	}
	return decodeTableMeta(key, data)
}

func (db *readDatabase) GetTableByID(id access.TableID) (*access.TableSchema, error) {
	m, err := db.table(id)
	if err != nil {
		return nil, err
	}
	return new(m.tableSchema()), nil
}

// GetTableByName 按表名扫描当前视图的系统 Schema 树
func (db *readDatabase) GetTableByName(name string) (*access.TableSchema, error) {
	for entry, err := range db.schemas.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		m, err := decodeTableMeta(entry.Key, entry.Row)
		if err != nil {
			return nil, err
		}
		if m.name == name {
			return new(m.tableSchema()), nil
		}
	}
	return nil, dberr.ErrTableNotFound
}

// ListTables 按 TableID 递增顺序返回当前视图可见的表
func (db *readDatabase) ListTables() ([]*access.TableSchema, error) {
	var tables []*access.TableSchema
	for entry, err := range db.schemas.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		m, err := decodeTableMeta(entry.Key, entry.Row)
		if err != nil {
			return nil, err
		}
		tables = append(tables, new(m.tableSchema()))
	}
	return tables, nil
}

// TableTree 通过两级目录打开表记录树
func (db *Database) TableTree(id access.TableID) (*BTree, error) {
	root, err := db.tableRoot(id)
	if err != nil {
		return nil, err
	}
	return OpenBTree(db.arena, root)
}

func (db *readDatabase) readTableTree(id access.TableID) (*readBTree, error) {
	root, err := db.tableRoot(id)
	if err != nil {
		return nil, err
	}
	return openReadBTree(db.pages, root)
}

func (db *readDatabase) readIndexTree(root physical.PageID) (*readIndexTree, error) {
	return openReadIndexTree(db.pages, root)
}

func (db *readDatabase) tableRoot(id access.TableID) (physical.PageID, error) {
	root, found, err := db.directory.lookup(id)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, dberr.ErrTableNotFound
	}
	return root, nil
}

func (db *Database) saveTable(m tableMeta) error {
	return db.schemas.update(tableMetaKey(m.id), encodeValidatedTableMeta(m))
}

func encodeValidatedTableMeta(m tableMeta) []byte {
	data, err := encodeTableMeta(m)
	if err != nil {
		panic(err)
	}
	return data
}

// AllocateRowKey 从表的持久化计数器签发当前批次的新行键
func (db *Database) AllocateRowKey(id access.TableID) (TreeKey, error) {
	var key TreeKey
	m, err := db.table(id)
	if err != nil {
		return key, err
	}
	return db.allocateRowKey(m)
}

func (db *Database) allocateRowKey(m tableMeta) (TreeKey, error) {
	var key TreeKey
	if m.nextRowID == math.MaxUint64 {
		return key, errors.New("row ID space exhausted")
	}
	m.nextRowID++
	if err := db.saveTable(m); err != nil {
		return key, err
	}
	binary.BigEndian.PutUint64(key[:], m.nextRowID)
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

func addCatalogColumn(m *tableMeta, col access.ColumnSchema) error {
	if col.Name == "" {
		return dberr.ErrSchemaMismatch
	}
	if !validColumnType(col.Type) {
		return dberr.ErrTypeMismatch
	}
	if columnPosition(m.columns, col.Name) >= 0 {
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
	if m.nextColumnID == math.MaxUint32 {
		return errors.New("column ID space exhausted")
	}
	m.nextColumnID++
	col.ID = m.nextColumnID
	m.columns = append(m.columns, col)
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
	var m tableMeta
	m.name, m.version = spec.Name, 1
	var primary []access.ColumnID
	for _, col := range spec.Columns {
		if err := addCatalogColumn(&m, col); err != nil {
			return nil, err
		}
		if col.PrimaryKey {
			primary = append(primary, m.nextColumnID)
		}
	}
	if len(primary) > 0 {
		if err := prepareConstraintIndex(&m, "pk_"+spec.Name, primary, true); err != nil {
			return nil, err
		}
	}
	for i, col := range m.columns {
		if col.PrimaryKey && len(primary) == 1 {
			m.columns[i].Unique = true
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

	id, firstIndexID, err := db.reserveCatalogIDs(true, len(m.indexes))
	if err != nil {
		return nil, err
	}
	m.id = id
	for i := range m.indexes {
		if err := db.buildIndex(id, firstIndexID+access.IndexID(i), &m.indexes[i], nil); err != nil {
			return nil, err
		}
	}
	data := encodeValidatedTableMeta(m)
	tree, err := CreateBTree(db.arena)
	if err != nil {
		return nil, err
	}
	if err := db.directory.insert(id, tree.RootPageID()); err != nil {
		return nil, err
	}
	if err := db.schemas.add(tableMetaKey(id), data); err != nil {
		return nil, err
	}
	return new(m.tableSchema()), nil
}

func checkTableMetaSize(m tableMeta) error {
	var w binaryWriter
	if err := w.tableMeta(m); err != nil {
		return err
	}
	if w.size > leafCapacity-leafEntryOverhead {
		return fmt.Errorf("schema record length %d exceeds maximum %d: %w", w.size, leafCapacity-leafEntryOverhead, os.ErrInvalid)
	}
	return nil
}

func (db *Database) dropIndexTree(root, recordRoot physical.PageID) error {
	if root == recordRoot || root == db.schemas.RootPageID() || root == db.directory.root.ID() {
		return fmt.Errorf("index root aliases reserved page %d", root)
	}
	tree, err := openIndexTreeForEdit(db.arena, root)
	if err != nil {
		return err
	}
	return tree.Drop()
}

// DropTable 在同一批次释放记录树和索引树，移除目录映射和系统元数据
func (db *Database) DropTable(id access.TableID) error {
	m, err := db.table(id)
	if err != nil {
		return err
	}
	tree, err := db.TableTree(id)
	if err != nil {
		return err
	}
	for _, index := range m.indexes {
		if err := db.dropIndexTree(index.root, tree.RootPageID()); err != nil {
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
	m, err := db.table(id)
	if err != nil {
		return nil, err
	}
	if m.version == math.MaxUint64 {
		return nil, dberr.ErrSchemaConflict
	}
	switch a := action.(type) {
	case *access.RenameTableAction:
		if a == nil {
			return nil, dberr.ErrUnsupportedOp
		}
		if m.name != a.NewName {
			if err := db.availableName(a.NewName); err != nil {
				return nil, err
			}
			m.name = a.NewName
			if err := checkTableMetaSize(m); err != nil {
				return nil, err
			}
		}
	case *access.RenameColumnAction:
		if a == nil {
			return nil, dberr.ErrUnsupportedOp
		}
		at := columnPosition(m.columns, a.ColumnName)
		if at < 0 {
			return nil, dberr.ErrColumnNotFound
		}
		if a.NewName == "" {
			return nil, dberr.ErrSchemaMismatch
		}
		if other := columnPosition(m.columns, a.NewName); other >= 0 && other != at {
			return nil, dberr.ErrColumnAlreadyExist
		}
		m.columns[at].Name = a.NewName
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
	m.version++
	if err := db.saveTable(m); err != nil {
		return nil, err
	}
	return new(m.tableSchema()), nil
}

func (db *Database) addTableColumn(m *tableMeta, col access.ColumnSchema) error {
	before := m.tableSchema()
	if err := addCatalogColumn(m, col); err != nil {
		return err
	}
	if col.PrimaryKey && slices.ContainsFunc(before.Columns, func(column access.ColumnSchema) bool {
		return column.PrimaryKey
	}) {
		return dberr.ErrIndexAlreadyExists
	}
	if col.PrimaryKey {
		m.columns[len(m.columns)-1].Unique = true
	}
	fill := datum.NullValue()
	if col.Default != nil {
		fill = *col.Default
	}
	constrained := col.PrimaryKey || col.Unique
	var backfill indexBackfill
	if constrained {
		name := "uq_" + m.name + "_" + col.Name
		if col.PrimaryKey {
			name = "pk_" + m.name
		}
		if err := prepareConstraintIndex(m, name, []access.ColumnID{m.nextColumnID}, col.PrimaryKey); err != nil {
			return err
		}
		backfill = newIndexBackfill(true)
	}
	if err := checkTableMetaSize(*m); err != nil {
		return err
	}
	tree, err := db.TableTree(m.id)
	if err != nil {
		return err
	}
	updates, err := prepareTableRows(tree, before, m.tableSchema(), func(key TreeKey, row datum.Row) (datum.Row, error) {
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
		if err := db.buildIndex(m.id, indexID, &m.indexes[len(m.indexes)-1], backfill.keys); err != nil {
			return err
		}
	}
	return updateTableRows(tree, updates)
}

func (db *Database) dropTableColumn(m *tableMeta, name string) error {
	at := columnPosition(m.columns, name)
	if at < 0 {
		return dberr.ErrColumnNotFound
	}
	if len(m.columns) == 1 {
		return dberr.ErrSchemaMismatch
	}
	tree, err := db.TableTree(m.id)
	if err != nil {
		return err
	}
	before := m.tableSchema()
	id := before.Columns[at].ID
	m.columns = slices.Delete(slices.Clone(before.Columns), at, at+1)
	if before.Columns[at].PrimaryKey {
		for i := range m.columns {
			m.columns[i].PrimaryKey = false
		}
	}
	updates, err := prepareTableRows(tree, before, m.tableSchema(), func(_ TreeKey, row datum.Row) (datum.Row, error) {
		return slices.Delete(row, at, at+1), nil
	})
	if err != nil {
		return err
	}
	if err := updateTableRows(tree, updates); err != nil {
		return err
	}
	for i := len(m.indexes) - 1; i >= 0; i-- {
		if slices.Contains(m.indexes[i].schema.ColumnIDs, id) {
			if err := db.dropIndexTree(m.indexes[i].root, tree.RootPageID()); err != nil {
				return err
			}
			m.indexes = slices.Delete(m.indexes, i, i+1)
		}
	}
	return nil
}

func prepareTableRows(tree *BTree, before, after access.TableSchema, change func(TreeKey, datum.Row) (datum.Row, error)) ([]Entry, error) {
	var updates []Entry
	for entry, err := range tree.Scan(nil, nil) {
		if err != nil {
			return nil, err
		}
		row, err := DecodeRow(before, entry.Row)
		if err != nil {
			return nil, err
		}
		row, err = change(entry.Key, row)
		if err != nil {
			return nil, err
		}
		entry.Row, err = EncodeRow(after, row)
		if err != nil {
			return nil, err
		}
		if err := checkRowSize(entry.Row); err != nil {
			return nil, err
		}
		updates = append(updates, entry)
	}
	return updates, nil
}

func updateTableRows(tree *BTree, updates []Entry) error {
	for _, entry := range updates {
		if err := tree.update(entry.Key, entry.Row); err != nil {
			return err
		}
	}
	return nil
}

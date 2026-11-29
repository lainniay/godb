package codec

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

const (
	columnNotNull byte = 1 << iota
	columnPrimaryKey
	columnUnique
	columnHasDefault
)

const (
	indexPrimary byte = 1 << iota
	indexEquality
	indexRange
	indexOrdered
	indexUnique
)

const (
	minColumnBytes = 4 + 4 + 1 + 1
	minIndexBytes  = 8 + 8 + 4 + 1 + 4
)

// EncodeTableSchema 按声明顺序编码表、列和索引元数据
func EncodeTableSchema(s access.TableSchema) ([]byte, error) {
	w := BinaryWriter{
		Data: make([]byte, 0),
	}
	if err := w.TableHeader(s.ID, s.Version, s.Name, s.Columns, len(s.Indexes)); err != nil {
		return nil, err
	}
	for _, index := range s.Indexes {
		if err := w.Index(index); err != nil {
			return nil, err
		}
	}
	return w.Data, nil
}

// TableHeader 编码表头、全部列定义及索引数量字段
func (w *BinaryWriter) TableHeader(id access.TableID, version access.SchemaVersion, name string, columns []access.ColumnSchema, indexes int) error {
	w.Uint64(uint64(id))
	w.Uint64(uint64(version))
	if err := w.Text(name); err != nil {
		return err
	}
	if err := w.Count(len(columns)); err != nil {
		return err
	}
	for _, column := range columns {
		if err := w.column(column); err != nil {
			return err
		}
	}
	return w.Count(indexes)
}

// DecodeTableSchema 解码完整的表元数据记录
func DecodeTableSchema(data []byte) (access.TableSchema, error) {
	return decodeSchema(data, (*BinaryReader).TableSchema)
}

// EncodeColumnSchema 编码列定义，区分缺省默认值和显式 DEFAULT NULL
func EncodeColumnSchema(column access.ColumnSchema) ([]byte, error) {
	w := BinaryWriter{
		Data: make([]byte, 0),
	}
	if err := w.column(column); err != nil {
		return nil, err
	}
	return w.Data, nil
}

// DecodeColumnSchema 解码完整的列元数据记录
func DecodeColumnSchema(data []byte) (access.ColumnSchema, error) {
	return decodeSchema(data, readColumnSchema)
}

// EncodeIndexSchema 编码索引能力和有序列 ID
func EncodeIndexSchema(index access.IndexSchema) ([]byte, error) {
	w := BinaryWriter{
		Data: make([]byte, 0),
	}
	if err := w.Index(index); err != nil {
		return nil, err
	}
	return w.Data, nil
}

// DecodeIndexSchema 解码完整的索引元数据记录
func DecodeIndexSchema(data []byte) (access.IndexSchema, error) {
	return decodeSchema(data, readIndexSchema)
}

func (w *BinaryWriter) column(column access.ColumnSchema) error {
	if !ValidColumnType(column.Type) {
		return fmt.Errorf("invalid column type %d: %w", column.Type, dberr.ErrTypeMismatch)
	}
	w.Uint32(uint32(column.ID))
	if err := w.Text(column.Name); err != nil {
		return err
	}
	var flags byte
	if column.NotNull {
		flags |= columnNotNull
	}
	if column.PrimaryKey {
		flags |= columnPrimaryKey
	}
	if column.Unique {
		flags |= columnUnique
	}
	if column.Default != nil {
		flags |= columnHasDefault
	}
	w.Byte(byte(column.Type))
	w.Byte(flags)
	if column.Default == nil {
		return nil
	}
	v := *column.Default
	w.Byte(byte(v.Type))
	if v.IsNull() {
		return nil
	}
	if v.Type != column.Type {
		return fmt.Errorf("default type %s for column %q: %w", v.Type, column.Name, dberr.ErrTypeMismatch)
	}
	return w.scalar(v)
}

// Index 编码单个索引的元数据定义
func (w *BinaryWriter) Index(index access.IndexSchema) error {
	w.Uint64(uint64(index.ID))
	w.Uint64(uint64(index.TableID))
	if err := w.Text(index.Name); err != nil {
		return err
	}
	var flags byte
	if index.Primary {
		flags |= indexPrimary
	}
	if index.Capabilities.EqualityLookup {
		flags |= indexEquality
	}
	if index.Capabilities.RangeScan {
		flags |= indexRange
	}
	if index.Capabilities.OrderedScan {
		flags |= indexOrdered
	}
	if index.Capabilities.Unique {
		flags |= indexUnique
	}
	w.Byte(flags)
	if err := w.Count(len(index.ColumnIDs)); err != nil {
		return err
	}
	for _, id := range index.ColumnIDs {
		w.Uint32(uint32(id))
	}
	return nil
}

func decodeSchema[T any](data []byte, read func(*BinaryReader) (T, error)) (T, error) {
	r := BinaryReader(data)
	schema, err := read(&r)
	if err == nil {
		err = r.Finish()
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return schema, nil
}

func (r *BinaryReader) schemaCount(minBytes int) (int, error) {
	count, err := r.Uint32()
	if err != nil {
		return 0, err
	}
	if uint64(count) > uint64(len(*r)/minBytes) {
		return 0, io.ErrUnexpectedEOF
	}
	return int(count), nil
}

// TableSchema 从当前流位置解码一份完整的 TableSchema
func (r *BinaryReader) TableSchema() (access.TableSchema, error) {
	var s access.TableSchema
	id, err := r.Uint64()
	if err != nil {
		return s, err
	}
	s.ID = access.TableID(id)
	version, err := r.Uint64()
	if err != nil {
		return s, err
	}
	s.Version = access.SchemaVersion(version)
	s.Name, err = r.Text()
	if err != nil {
		return s, err
	}
	columns, err := r.schemaCount(minColumnBytes)
	if err != nil {
		return s, err
	}
	if columns > 0 {
		s.Columns = make([]access.ColumnSchema, columns)
	}
	for i := range s.Columns {
		s.Columns[i], err = readColumnSchema(r)
		if err != nil {
			return s, err
		}
	}
	indexes, err := r.schemaCount(minIndexBytes)
	if err != nil {
		return s, err
	}
	if indexes > 0 {
		s.Indexes = make([]access.IndexSchema, indexes)
	}
	for i := range s.Indexes {
		s.Indexes[i], err = readIndexSchema(r)
		if err != nil {
			return s, err
		}
	}
	return s, nil
}

func readColumnSchema(r *BinaryReader) (access.ColumnSchema, error) {
	var column access.ColumnSchema
	id, err := r.Uint32()
	if err != nil {
		return column, err
	}
	column.ID = access.ColumnID(id)
	column.Name, err = r.Text()
	if err != nil {
		return column, err
	}
	header, err := r.Take(2)
	if err != nil {
		return column, err
	}
	column.Type = datum.DataType(header[0])
	if !ValidColumnType(column.Type) {
		return column, fmt.Errorf("invalid column type %d: %w", column.Type, dberr.ErrTypeMismatch)
	}
	flags := header[1]
	if flags & ^(columnNotNull|columnPrimaryKey|columnUnique|columnHasDefault) != 0 {
		return column, fmt.Errorf("unknown column flags %#x", flags)
	}
	column.NotNull = flags&columnNotNull != 0
	column.PrimaryKey = flags&columnPrimaryKey != 0
	column.Unique = flags&columnUnique != 0
	if flags&columnHasDefault == 0 {
		return column, nil
	}
	tag, err := r.Byte()
	if err != nil {
		return column, err
	}
	if datum.DataType(tag) == datum.TypeNull {
		column.Default = new(datum.Value)
		return column, nil
	}
	if datum.DataType(tag) != column.Type {
		return column, fmt.Errorf("invalid default type %d for column %q: %w", tag, column.Name, dberr.ErrTypeMismatch)
	}
	v, err := r.scalar(column.Type)
	if err != nil {
		return column, err
	}
	column.Default = &v
	return column, nil
}

func readIndexSchema(r *BinaryReader) (access.IndexSchema, error) {
	var index access.IndexSchema
	id, err := r.Uint64()
	if err != nil {
		return index, err
	}
	index.ID = access.IndexID(id)
	table, err := r.Uint64()
	if err != nil {
		return index, err
	}
	index.TableID = access.TableID(table)
	index.Name, err = r.Text()
	if err != nil {
		return index, err
	}
	flags, err := r.Byte()
	if err != nil {
		return index, err
	}
	if flags & ^(indexPrimary|indexEquality|indexRange|indexOrdered|indexUnique) != 0 {
		return index, fmt.Errorf("unknown index flags %#x", flags)
	}
	index.Primary = flags&indexPrimary != 0
	index.Capabilities = access.IndexCapabilities{
		EqualityLookup: flags&indexEquality != 0,
		RangeScan:      flags&indexRange != 0,
		OrderedScan:    flags&indexOrdered != 0,
		Unique:         flags&indexUnique != 0,
	}
	count, err := r.schemaCount(4)
	if err != nil {
		return index, err
	}
	if count > 0 {
		index.ColumnIDs = make([]access.ColumnID, count)
	}
	for i := range index.ColumnIDs {
		index.ColumnIDs[i] = access.ColumnID(binary.BigEndian.Uint32(*r))
		*r = (*r)[4:]
	}
	return index, nil
}

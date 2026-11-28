package paged

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

type binaryReader []byte

func (r *binaryReader) take(n int) ([]byte, error) {
	if n < 0 || n > len(*r) {
		return nil, io.ErrUnexpectedEOF
	}
	b := (*r)[:n:n]
	*r = (*r)[n:]
	return b, nil
}

func (r *binaryReader) byte() (byte, error) {
	b, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (r *binaryReader) uint32() (uint32, error) {
	b, err := r.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func (r *binaryReader) uint64() (uint64, error) {
	b, err := r.take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b), nil
}

func (r *binaryReader) text() (string, error) {
	size, err := r.uint32()
	if err != nil {
		return "", err
	}
	b, err := r.take(int(size))
	return string(b), err
}

func (r *binaryReader) finish() error {
	if len(*r) != 0 {
		return fmt.Errorf("unexpected %d trailing bytes", len(*r))
	}
	return nil
}

// data 为 nil 时只计算同一组磁盘字段的总长度
type binaryWriter struct {
	data []byte
	size uint64
}

func (w *binaryWriter) byte(v byte) {
	if w.data == nil {
		w.size++
	} else {
		w.data = append(w.data, v)
	}
}

func (w *binaryWriter) uint32(v uint32) {
	if w.data == nil {
		w.size += 4
	} else {
		w.data = binary.BigEndian.AppendUint32(w.data, v)
	}
}

func (w *binaryWriter) uint64(v uint64) {
	if w.data == nil {
		w.size += 8
	} else {
		w.data = binary.BigEndian.AppendUint64(w.data, v)
	}
}

func (w *binaryWriter) count(n int) error {
	if uint64(n) > math.MaxUint32 {
		return errors.New("length exceeds uint32")
	}
	w.uint32(uint32(n))
	return nil
}

func (w *binaryWriter) text(s string) error {
	if err := w.count(len(s)); err != nil {
		return err
	}
	if w.data == nil {
		w.size += uint64(len(s))
	} else {
		w.data = append(w.data, s...)
	}
	return nil
}

func validColumnType(t datum.DataType) bool {
	return t >= datum.TypeInt && t <= datum.TypeBool
}

func (w *binaryWriter) scalar(v datum.Value) error {
	switch v.Type {
	case datum.TypeInt:
		w.uint64(uint64(v.Int))
	case datum.TypeFloat:
		w.uint64(math.Float64bits(v.Float))
	case datum.TypeText:
		return w.text(v.Text)
	case datum.TypeBool:
		if v.Bool {
			w.byte(1)
		} else {
			w.byte(0)
		}
	default:
		panic(fmt.Sprintf("invalid scalar type %d", v.Type))
	}
	return nil
}

func (r *binaryReader) scalar(t datum.DataType) (datum.Value, error) {
	switch t {
	case datum.TypeInt:
		v, err := r.uint64()
		return datum.IntValue(int64(v)), err
	case datum.TypeFloat:
		v, err := r.uint64()
		return datum.FloatValue(math.Float64frombits(v)), err
	case datum.TypeText:
		v, err := r.text()
		return datum.TextValue(v), err
	case datum.TypeBool:
		v, err := r.byte()
		if err != nil {
			return datum.NullValue(), err
		}
		if v > 1 {
			return datum.NullValue(), fmt.Errorf("invalid BOOL byte %#x", v)
		}
		return datum.BoolValue(v == 1), nil
	default:
		panic(fmt.Sprintf("invalid scalar type %d", t))
	}
}

// EncodeRow 按表的列顺序写入 NULL 位图和非空值，结果可作为 BTree 的记录内容
// 调用方须传入已校验列类型的 Schema
func EncodeRow(schema access.TableSchema, row datum.Row) ([]byte, error) {
	if len(row) != len(schema.Columns) {
		return nil, dberr.ErrSchemaMismatch
	}
	w := binaryWriter{
		data: make([]byte, (len(row)+7)/8),
	}
	for i, value := range row {
		column := schema.Columns[i]
		isNull := value.IsNull()
		if err := checkRowColumn(column, isNull); err != nil {
			return nil, err
		}
		if isNull {
			w.data[i/8] |= 1 << (i % 8)
			continue
		}
		if value.Type != column.Type {
			return nil, fmt.Errorf("column %q expects %s, got %s: %w", column.Name, column.Type, value.Type, dberr.ErrTypeMismatch)
		}
		if err := w.scalar(value); err != nil {
			return nil, err
		}
	}
	return w.data, nil
}

// DecodeRow 使用编码时的列顺序和类型还原一条记录，拒绝截断、非法位图和尾随数据
// 调用方须传入已校验列类型的 Schema
func DecodeRow(schema access.TableSchema, data []byte) (datum.Row, error) {
	r := binaryReader(data)
	count := len(schema.Columns)
	bitmap, err := r.take((count + 7) / 8)
	if err != nil {
		return nil, err
	}
	if used := count % 8; used != 0 && bitmap[len(bitmap)-1]>>used != 0 {
		return nil, fmt.Errorf("nonzero padding in row NULL bitmap: %w", dberr.ErrSchemaMismatch)
	}
	row := make(datum.Row, count)
	for i, column := range schema.Columns {
		isNull := bitmap[i/8]&(1<<(i%8)) != 0
		if err := checkRowColumn(column, isNull); err != nil {
			return nil, err
		}
		if isNull {
			continue
		}
		row[i], err = r.scalar(column.Type)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", column.Name, err)
		}
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return row, nil
}

func checkRowColumn(column access.ColumnSchema, isNull bool) error {
	if isNull && (column.NotNull || column.PrimaryKey) {
		return fmt.Errorf("column %q: %w", column.Name, dberr.ErrNotNullViolation)
	}
	return nil
}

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
	w := binaryWriter{
		data: make([]byte, 0),
	}
	if err := w.tableHeader(s.ID, s.Version, s.Name, s.Columns, len(s.Indexes)); err != nil {
		return nil, err
	}
	for _, index := range s.Indexes {
		if err := w.index(index); err != nil {
			return nil, err
		}
	}
	return w.data, nil
}

func (w *binaryWriter) tableHeader(id access.TableID, version access.SchemaVersion, name string, columns []access.ColumnSchema, indexes int) error {
	w.uint64(uint64(id))
	w.uint64(uint64(version))
	if err := w.text(name); err != nil {
		return err
	}
	if err := w.count(len(columns)); err != nil {
		return err
	}
	for _, column := range columns {
		if err := w.column(column); err != nil {
			return err
		}
	}
	return w.count(indexes)
}

// DecodeTableSchema 解码完整的表元数据记录
func DecodeTableSchema(data []byte) (access.TableSchema, error) {
	return decodeSchema(data, readTableSchema)
}

// EncodeColumnSchema 编码列定义，区分缺省默认值和显式 DEFAULT NULL
func EncodeColumnSchema(column access.ColumnSchema) ([]byte, error) {
	w := binaryWriter{
		data: make([]byte, 0),
	}
	if err := w.column(column); err != nil {
		return nil, err
	}
	return w.data, nil
}

// DecodeColumnSchema 解码完整的列元数据记录
func DecodeColumnSchema(data []byte) (access.ColumnSchema, error) {
	return decodeSchema(data, readColumnSchema)
}

// EncodeIndexSchema 编码索引能力和有序列 ID
func EncodeIndexSchema(index access.IndexSchema) ([]byte, error) {
	w := binaryWriter{
		data: make([]byte, 0),
	}
	if err := w.index(index); err != nil {
		return nil, err
	}
	return w.data, nil
}

// DecodeIndexSchema 解码完整的索引元数据记录
func DecodeIndexSchema(data []byte) (access.IndexSchema, error) {
	return decodeSchema(data, readIndexSchema)
}

func (w *binaryWriter) column(column access.ColumnSchema) error {
	if !validColumnType(column.Type) {
		return fmt.Errorf("invalid column type %d: %w", column.Type, dberr.ErrTypeMismatch)
	}
	w.uint32(uint32(column.ID))
	if err := w.text(column.Name); err != nil {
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
	w.byte(byte(column.Type))
	w.byte(flags)
	if column.Default == nil {
		return nil
	}
	v := *column.Default
	w.byte(byte(v.Type))
	if v.IsNull() {
		return nil
	}
	if v.Type != column.Type {
		return fmt.Errorf("default type %s for column %q: %w", v.Type, column.Name, dberr.ErrTypeMismatch)
	}
	return w.scalar(v)
}

func (w *binaryWriter) index(index access.IndexSchema) error {
	w.uint64(uint64(index.ID))
	w.uint64(uint64(index.TableID))
	if err := w.text(index.Name); err != nil {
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
	w.byte(flags)
	if err := w.count(len(index.ColumnIDs)); err != nil {
		return err
	}
	for _, id := range index.ColumnIDs {
		w.uint32(uint32(id))
	}
	return nil
}

func decodeSchema[T any](data []byte, read func(*binaryReader) (T, error)) (T, error) {
	r := binaryReader(data)
	schema, err := read(&r)
	if err == nil {
		err = r.finish()
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return schema, nil
}

func (r *binaryReader) schemaCount(minBytes int) (int, error) {
	count, err := r.uint32()
	if err != nil {
		return 0, err
	}
	if uint64(count) > uint64(len(*r)/minBytes) {
		return 0, io.ErrUnexpectedEOF
	}
	return int(count), nil
}

func readTableSchema(r *binaryReader) (access.TableSchema, error) {
	var s access.TableSchema
	id, err := r.uint64()
	if err != nil {
		return s, err
	}
	s.ID = access.TableID(id)
	version, err := r.uint64()
	if err != nil {
		return s, err
	}
	s.Version = access.SchemaVersion(version)
	s.Name, err = r.text()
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

func readColumnSchema(r *binaryReader) (access.ColumnSchema, error) {
	var column access.ColumnSchema
	id, err := r.uint32()
	if err != nil {
		return column, err
	}
	column.ID = access.ColumnID(id)
	column.Name, err = r.text()
	if err != nil {
		return column, err
	}
	header, err := r.take(2)
	if err != nil {
		return column, err
	}
	column.Type = datum.DataType(header[0])
	if !validColumnType(column.Type) {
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
	tag, err := r.byte()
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

func readIndexSchema(r *binaryReader) (access.IndexSchema, error) {
	var index access.IndexSchema
	id, err := r.uint64()
	if err != nil {
		return index, err
	}
	index.ID = access.IndexID(id)
	table, err := r.uint64()
	if err != nil {
		return index, err
	}
	index.TableID = access.TableID(table)
	index.Name, err = r.text()
	if err != nil {
		return index, err
	}
	flags, err := r.byte()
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

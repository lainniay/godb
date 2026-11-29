package codec

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

// ValidColumnType 报告列声明数据类型是否受存储编码支持
func ValidColumnType(t datum.DataType) bool {
	return t >= datum.TypeInt && t <= datum.TypeBool
}

// EncodeRow 按表的列顺序写入 NULL 位图和非空值，结果可作为 BTree 的记录内容
// 调用方须传入已校验列类型的 Schema
func EncodeRow(schema access.TableSchema, row datum.Row) ([]byte, error) {
	if len(row) != len(schema.Columns) {
		return nil, dberr.ErrSchemaMismatch
	}
	w := BinaryWriter{
		Data: make([]byte, (len(row)+7)/8),
	}
	for i, value := range row {
		column := schema.Columns[i]
		isNull := value.IsNull()
		if err := checkRowColumn(column, isNull); err != nil {
			return nil, err
		}
		if isNull {
			w.Data[i/8] |= 1 << (i % 8)
			continue
		}
		if value.Type != column.Type {
			return nil, fmt.Errorf("column %q expects %s, got %s: %w", column.Name, column.Type, value.Type, dberr.ErrTypeMismatch)
		}
		if err := w.scalar(value); err != nil {
			return nil, err
		}
	}
	return w.Data, nil
}

// DecodeRow 使用编码时的列顺序和类型还原一条记录，拒绝截断、非法位图和尾随数据
// 调用方须传入已校验列类型的 Schema
func DecodeRow(schema access.TableSchema, data []byte) (datum.Row, error) {
	r := BinaryReader(data)
	count := len(schema.Columns)
	bitmap, err := r.Take((count + 7) / 8)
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
	if err := r.Finish(); err != nil {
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

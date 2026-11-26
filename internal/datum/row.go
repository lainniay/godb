package datum

// Row 表示按表列顺序排列的一行逻辑列值
type Row []Value

func (r Row) Clone() Row {
	if r == nil {
		return nil
	}
	cp := make(Row, len(r))
	copy(cp, r)
	return cp
}

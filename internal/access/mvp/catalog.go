package mvp

import (
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

func (s *Store) GetTableByName(txn access.Txn, name string) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	for _, tbl := range mt.state.tables {
		if tbl.schema.Name == name {
			return cloneTableSchema(tbl.schema), nil
		}
	}
	return nil, dberr.ErrTableNotFound
}

func (s *Store) GetTableByID(txn access.Txn, id access.TableID) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	tbl, ok := mt.state.tables[id]
	if !ok {
		return nil, dberr.ErrTableNotFound
	}
	return cloneTableSchema(tbl.schema), nil
}

func (s *Store) ListTables(txn access.Txn) ([]*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	result := make([]*access.TableSchema, 0, len(mt.state.tables))
	for _, tbl := range mt.state.tables {
		result = append(result, cloneTableSchema(tbl.schema))
	}
	slices.SortFunc(result, func(a, b *access.TableSchema) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	return result, nil
}

func (s *Store) CreateTable(txn access.Txn, schema *access.TableSchema) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	if schema == nil || schema.Name == "" || len(schema.Columns) == 0 {
		return nil, dberr.ErrSchemaMismatch
	}

	for _, existing := range mt.state.tables {
		if existing.schema.Name == schema.Name {
			return nil, dberr.ErrTableAlreadyExists
		}
	}

	seenCols := make(map[string]bool, len(schema.Columns))
	cols := make([]access.ColumnSchema, len(schema.Columns))
	for i, col := range schema.Columns {
		if col.Name == "" {
			return nil, dberr.ErrSchemaMismatch
		}
		if col.Type == datum.TypeNull {
			return nil, dberr.ErrTypeMismatch
		}
		if seenCols[col.Name] {
			return nil, dberr.ErrColumnAlreadyExist
		}
		seenCols[col.Name] = true

		cp := cloneColumnSchema(col)
		cp.ID = access.ColumnID(i + 1)
		if cp.PrimaryKey {
			cp.NotNull = true
			cp.Unique = true
		}
		if err := validateColumnDefault(cp); err != nil {
			return nil, err
		}
		cols[i] = cp
	}

	mt.state.nextTableID++
	created := &access.TableSchema{
		ID:      mt.state.nextTableID,
		Name:    schema.Name,
		Version: 1,
		Columns: cols,
	}

	tbl := &tableData{
		schema:       created,
		nextColumnID: access.ColumnID(len(cols)),
		rows:         make(map[uint64]datum.Row),
		indexes:      make(map[access.IndexID]*indexData),
	}

	var pkColIDs []access.ColumnID
	for _, col := range cols {
		if col.PrimaryKey {
			pkColIDs = append(pkColIDs, col.ID)
		}
	}
	if len(pkColIDs) > 0 {
		if _, err := createIndexOnTable(mt.state, tbl, &access.IndexSchema{
			TableID:   created.ID,
			Name:      "pk_" + created.Name,
			ColumnIDs: pkColIDs,
			Primary:   true,
			Capabilities: access.IndexCapabilities{
				Unique: true,
			},
		}); err != nil {
			return nil, err
		}
	}
	for _, col := range cols {
		if col.Unique && !col.PrimaryKey {
			if _, err := createIndexOnTable(mt.state, tbl, &access.IndexSchema{
				TableID: created.ID,
				Name:    "uq_" + created.Name + "_" + col.Name,
				ColumnIDs: []access.ColumnID{
					col.ID,
				},
				Capabilities: access.IndexCapabilities{
					Unique: true,
				},
			}); err != nil {
				return nil, err
			}
		}
	}

	mt.state.tables[created.ID] = tbl
	return cloneTableSchema(created), nil
}

func (s *Store) DropTable(txn access.Txn, tableID access.TableID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return err
	}

	if _, ok := mt.state.tables[tableID]; !ok {
		return dberr.ErrTableNotFound
	}
	delete(mt.state.tables, tableID)
	return nil
}

func (s *Store) AlterTable(txn access.Txn, tableID access.TableID, action access.AlterAction) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	tbl, ok := mt.state.tables[tableID]
	if !ok {
		return nil, dberr.ErrTableNotFound
	}

	switch action.Kind {
	case access.AlterAddColumn:
		if err := alterAddColumn(mt.state, tbl, action.Column); err != nil {
			return nil, err
		}
	case access.AlterDropColumn:
		if err := alterDropColumn(tbl, action.ColumnName); err != nil {
			return nil, err
		}
	case access.AlterRenameTable:
		if err := alterRenameTable(mt.state, tbl, action.NewName); err != nil {
			return nil, err
		}
	case access.AlterRenameColumn:
		if err := alterRenameColumn(tbl, action.ColumnName, action.NewName); err != nil {
			return nil, err
		}
	default:
		return nil, dberr.ErrUnsupportedOp
	}

	tbl.schema.Version++
	return cloneTableSchema(tbl.schema), nil
}

func validateColumnDefault(col access.ColumnSchema) error {
	if col.Default == nil {
		return nil
	}
	val := *col.Default
	isNull := val.IsNil || val.Type == datum.TypeNull
	if isNull {
		if col.NotNull {
			return dberr.ErrNotNullViolation
		}
		return nil
	}
	if val.Type != col.Type {
		return dberr.ErrTypeMismatch
	}
	return nil
}

func alterAddColumn(st *dbState, tbl *tableData, col *access.ColumnSchema) error {
	if col == nil || col.Name == "" {
		return dberr.ErrSchemaMismatch
	}
	if col.Type == datum.TypeNull {
		return dberr.ErrTypeMismatch
	}
	for _, existing := range tbl.schema.Columns {
		if existing.Name == col.Name {
			return dberr.ErrColumnAlreadyExist
		}
	}

	cp := cloneColumnSchema(*col)
	if cp.PrimaryKey {
		cp.NotNull = true
		cp.Unique = true
	}
	if err := validateColumnDefault(cp); err != nil {
		return err
	}

	fill := datum.NullValue()
	if cp.Default != nil {
		fill = normalizeValue(*cp.Default)
	}
	isNull := fill.IsNil || fill.Type == datum.TypeNull
	if cp.NotNull && isNull && len(tbl.rows) > 0 {
		return dberr.ErrNotNullViolation
	}
	if (cp.PrimaryKey || cp.Unique) && !isNull && len(tbl.rows) > 1 {
		return dberr.ErrDuplicateKey
	}

	tbl.nextColumnID++
	cp.ID = tbl.nextColumnID
	tbl.schema.Columns = append(tbl.schema.Columns, cp)
	for rowID, row := range tbl.rows {
		tbl.rows[rowID] = append(row, fill)
	}
	if cp.PrimaryKey || cp.Unique {
		idxName := "uq_" + tbl.schema.Name + "_" + cp.Name
		if cp.PrimaryKey {
			idxName = "pk_" + tbl.schema.Name
		}
		if _, err := createIndexOnTable(st, tbl, &access.IndexSchema{
			TableID: tbl.schema.ID,
			Name:    idxName,
			ColumnIDs: []access.ColumnID{
				cp.ID,
			},
			Primary: cp.PrimaryKey,
			Capabilities: access.IndexCapabilities{
				Unique: true,
			},
		}); err != nil {
			return err
		}
	}
	return nil
}

func alterDropColumn(tbl *tableData, colName string) error {
	idx := -1
	for i, col := range tbl.schema.Columns {
		if col.Name == colName {
			idx = i
			break
		}
	}
	if idx < 0 {
		return dberr.ErrColumnNotFound
	}
	if len(tbl.schema.Columns) <= 1 {
		return dberr.ErrSchemaMismatch
	}

	droppedColID := tbl.schema.Columns[idx].ID
	dropIndexesReferencingColumn(tbl, droppedColID)
	tbl.schema.Columns = slices.Delete(tbl.schema.Columns, idx, idx+1)
	for rowID, row := range tbl.rows {
		nextRow := make(datum.Row, 0, len(row)-1)
		nextRow = append(nextRow, row[:idx]...)
		nextRow = append(nextRow, row[idx+1:]...)
		tbl.rows[rowID] = nextRow
	}
	return nil
}

func alterRenameTable(st *dbState, tbl *tableData, newName string) error {
	if newName == "" {
		return dberr.ErrSchemaMismatch
	}
	if newName != tbl.schema.Name {
		for _, existing := range st.tables {
			if existing.schema.Name == newName {
				return dberr.ErrTableAlreadyExists
			}
		}
	}
	tbl.schema.Name = newName
	return nil
}

func alterRenameColumn(tbl *tableData, oldName, newName string) error {
	if newName == "" {
		return dberr.ErrSchemaMismatch
	}
	idx := -1
	for i, col := range tbl.schema.Columns {
		if col.Name == oldName {
			idx = i
			break
		}
	}
	if idx < 0 {
		return dberr.ErrColumnNotFound
	}
	if newName != oldName {
		for _, col := range tbl.schema.Columns {
			if col.Name == newName {
				return dberr.ErrColumnAlreadyExist
			}
		}
	}
	tbl.schema.Columns[idx].Name = newName
	return nil
}

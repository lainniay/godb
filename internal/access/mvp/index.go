package mvp

import (
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

type indexEntry struct {
	key   []datum.Value
	rowID uint64
}

type indexData struct {
	schema  access.IndexSchema
	entries []indexEntry
}

type indexIterator struct {
	txn     *mvpTxn
	entries []access.IndexEntry
	pos     int
	closed  bool
}

func (it *indexIterator) Next() (access.IndexEntry, bool, error) {
	var zero access.IndexEntry
	if it.closed {
		return zero, false, nil
	}
	if it.txn == nil || it.txn.closed {
		return zero, false, dberr.ErrTxnClosed
	}
	if it.pos >= len(it.entries) {
		return zero, false, nil
	}
	entry := it.entries[it.pos]
	it.pos++
	return access.IndexEntry{
		IndexKey: cloneValues(entry.IndexKey),
		RowKey:   entry.RowKey.Clone(),
	}, true, nil
}

func (it *indexIterator) Close() error {
	it.closed = true
	it.entries = nil
	return nil
}

func (s *Store) CreateIndex(txn access.Txn, index *access.IndexSchema) (*access.IndexSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	if index == nil || index.Name == "" || len(index.ColumnIDs) == 0 {
		return nil, dberr.ErrSchemaMismatch
	}

	tbl, ok := mt.state.tables[index.TableID]
	if !ok {
		return nil, dberr.ErrTableNotFound
	}

	created, err := createIndexOnTable(mt.state, tbl, index)
	if err != nil {
		return nil, err
	}
	return cloneIndexSchema(&created), nil
}

func (s *Store) DropIndex(txn access.Txn, tableID access.TableID, indexID access.IndexID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return err
	}

	tbl, ok := mt.state.tables[tableID]
	if !ok {
		return dberr.ErrTableNotFound
	}

	idxPos := -1
	for i, idx := range tbl.schema.Indexes {
		if idx.ID == indexID {
			idxPos = i
			break
		}
	}
	if idxPos < 0 {
		return dberr.ErrIndexNotFound
	}

	tbl.schema.Indexes = slices.Delete(tbl.schema.Indexes, idxPos, idxPos+1)
	delete(tbl.indexes, indexID)
	return nil
}

func (s *Store) IndexScan(txn access.Txn, tableID access.TableID, indexID access.IndexID, keyRange access.KeyRange) (access.IndexIterator, error) {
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

	idxData, ok := tbl.indexes[indexID]
	if !ok {
		return nil, dberr.ErrIndexNotFound
	}

	colTypes, err := indexColumnTypes(tbl.schema, idxData.schema.ColumnIDs)
	if err != nil {
		return nil, err
	}
	start, end := keyRange.Start.Key(), keyRange.End.Key()
	if err := validateKeyBound(keyRange.Start, start, colTypes); err != nil {
		return nil, err
	}
	if err := validateKeyBound(keyRange.End, end, colTypes); err != nil {
		return nil, err
	}

	if isEmptyKeyRange(keyRange, start, end) {
		return &indexIterator{
			txn: mt,
		}, nil
	}

	bounded := !keyRange.Start.IsUnbounded() || !keyRange.End.IsUnbounded()
	matched := make([]access.IndexEntry, 0)
	for _, entry := range idxData.entries {
		if bounded && hasNullValue(entry.key) {
			continue
		}
		ok, err := keyInRange(entry.key, keyRange, start, end)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		matched = append(matched, access.IndexEntry{
			IndexKey: cloneValues(entry.key),
			RowKey:   encodeRowKey(entry.rowID),
		})
	}

	return &indexIterator{
		txn:     mt,
		entries: matched,
	}, nil
}

func createIndexOnTable(st *dbState, tbl *tableData, spec *access.IndexSchema) (access.IndexSchema, error) {
	var zero access.IndexSchema
	for _, existing := range tbl.schema.Indexes {
		if existing.Name == spec.Name {
			return zero, dberr.ErrIndexAlreadyExists
		}
	}

	colPositions, err := resolveIndexColumnPositions(tbl.schema, spec.ColumnIDs)
	if err != nil {
		return zero, err
	}

	unique := spec.Capabilities.Unique || spec.Primary
	entries := make([]indexEntry, 0, len(tbl.rows))
	for rowID, row := range tbl.rows {
		key := extractIndexKey(row, colPositions)
		entries = append(entries, indexEntry{
			key:   key,
			rowID: rowID,
		})
	}
	sortIndexEntries(entries)

	if unique {
		for i := 1; i < len(entries); i++ {
			if hasNullValue(entries[i-1].key) || hasNullValue(entries[i].key) {
				continue
			}
			cmp, err := compareKeys(entries[i-1].key, entries[i].key)
			if err != nil {
				return zero, err
			}
			if cmp == 0 {
				return zero, dberr.ErrDuplicateKey
			}
		}
	}

	st.nextIndexID++
	colIDs := make([]access.ColumnID, len(spec.ColumnIDs))
	copy(colIDs, spec.ColumnIDs)
	created := access.IndexSchema{
		ID:        st.nextIndexID,
		TableID:   tbl.schema.ID,
		Name:      spec.Name,
		ColumnIDs: colIDs,
		Primary:   spec.Primary,
		Capabilities: access.IndexCapabilities{
			EqualityLookup: true,
			RangeScan:      true,
			OrderedScan:    true,
			Unique:         unique,
		},
	}

	tbl.schema.Indexes = append(tbl.schema.Indexes, created)
	tbl.indexes[created.ID] = &indexData{
		schema:  *cloneIndexSchema(&created),
		entries: entries,
	}
	return created, nil
}

func validateUniqueIndexes(tbl *tableData, skipRowID uint64, row datum.Row) error {
	for _, idx := range tbl.indexes {
		if !idx.schema.Capabilities.Unique {
			continue
		}
		colPositions, err := resolveIndexColumnPositions(tbl.schema, idx.schema.ColumnIDs)
		if err != nil {
			return err
		}
		key := extractIndexKey(row, colPositions)
		if hasNullValue(key) {
			continue
		}
		for _, entry := range idx.entries {
			if skipRowID != 0 && entry.rowID == skipRowID {
				continue
			}
			if hasNullValue(entry.key) {
				continue
			}
			cmp, err := compareKeys(entry.key, key)
			if err != nil {
				return err
			}
			if cmp == 0 {
				return dberr.ErrDuplicateKey
			}
		}
	}
	return nil
}

func insertIntoIndexes(tbl *tableData, rowID uint64, row datum.Row) {
	for _, idx := range tbl.indexes {
		colPositions, err := resolveIndexColumnPositions(tbl.schema, idx.schema.ColumnIDs)
		if err != nil {
			continue
		}
		idx.entries = append(idx.entries, indexEntry{
			key:   extractIndexKey(row, colPositions),
			rowID: rowID,
		})
		sortIndexEntries(idx.entries)
	}
}

func updateIndexes(tbl *tableData, rowID uint64, newRow datum.Row) {
	deleteFromIndexes(tbl, rowID)
	insertIntoIndexes(tbl, rowID, newRow)
}

func deleteFromIndexes(tbl *tableData, rowID uint64) {
	for _, idx := range tbl.indexes {
		filtered := idx.entries[:0]
		for _, entry := range idx.entries {
			if entry.rowID != rowID {
				filtered = append(filtered, entry)
			}
		}
		idx.entries = filtered
	}
}

func dropIndexesReferencingColumn(tbl *tableData, colID access.ColumnID) {
	kept := make([]access.IndexSchema, 0, len(tbl.schema.Indexes))
	for _, idx := range tbl.schema.Indexes {
		if slices.Contains(idx.ColumnIDs, colID) {
			delete(tbl.indexes, idx.ID)
			continue
		}
		kept = append(kept, idx)
	}
	tbl.schema.Indexes = kept
}

func resolveIndexColumnPositions(schema *access.TableSchema, colIDs []access.ColumnID) ([]int, error) {
	seen := make(map[access.ColumnID]bool, len(colIDs))
	positions := make([]int, len(colIDs))
	for i, colID := range colIDs {
		if seen[colID] {
			return nil, dberr.ErrSchemaMismatch
		}
		seen[colID] = true

		pos := -1
		for j, col := range schema.Columns {
			if col.ID == colID {
				pos = j
				break
			}
		}
		if pos < 0 {
			return nil, dberr.ErrColumnNotFound
		}
		positions[i] = pos
	}
	return positions, nil
}

func indexColumnTypes(schema *access.TableSchema, colIDs []access.ColumnID) ([]datum.DataType, error) {
	positions, err := resolveIndexColumnPositions(schema, colIDs)
	if err != nil {
		return nil, err
	}
	types := make([]datum.DataType, len(positions))
	for i, pos := range positions {
		types[i] = schema.Columns[pos].Type
	}
	return types, nil
}

func extractIndexKey(row datum.Row, colPositions []int) []datum.Value {
	key := make([]datum.Value, len(colPositions))
	for i, pos := range colPositions {
		key[i] = normalizeValue(row[pos])
	}
	return key
}

func validateKeyBound(bound access.KeyBound, key []datum.Value, colTypes []datum.DataType) error {
	if bound.IsUnbounded() {
		return nil
	}
	if len(key) == 0 || len(key) > len(colTypes) {
		return dberr.ErrSchemaMismatch
	}
	for i, val := range key {
		v := normalizeValue(val)
		if v.IsNull() {
			continue
		}
		if v.Type != colTypes[i] {
			return dberr.ErrTypeMismatch
		}
	}
	return nil
}

func isEmptyKeyRange(kr access.KeyRange, start, end []datum.Value) bool {
	if !kr.Start.IsUnbounded() && hasNullValue(start) {
		return true
	}
	if !kr.End.IsUnbounded() && hasNullValue(end) {
		return true
	}
	if kr.Start.IsUnbounded() || kr.End.IsUnbounded() {
		return false
	}
	minLen := len(start)
	if len(end) < minLen {
		minLen = len(end)
	}
	cmp, err := compareKeys(start[:minLen], end[:minLen])
	if err != nil {
		return true
	}
	if cmp > 0 {
		return true
	}
	if cmp == 0 && len(start) == len(end) && (!kr.Start.Inclusive() || !kr.End.Inclusive()) {
		return true
	}
	return false
}

func keyInRange(key []datum.Value, kr access.KeyRange, start, end []datum.Value) (bool, error) {
	if !kr.Start.IsUnbounded() {
		cmp, err := compareKeyPrefix(key, start)
		if err != nil {
			return false, err
		}
		if cmp < 0 || (cmp == 0 && !kr.Start.Inclusive()) {
			return false, nil
		}
	}
	if !kr.End.IsUnbounded() {
		cmp, err := compareKeyPrefix(key, end)
		if err != nil {
			return false, err
		}
		if cmp > 0 || (cmp == 0 && !kr.End.Inclusive()) {
			return false, nil
		}
	}
	return true, nil
}

func compareKeyPrefix(fullKey []datum.Value, boundKey []datum.Value) (int, error) {
	return compareKeys(fullKey[:len(boundKey)], boundKey)
}

func sortIndexEntries(entries []indexEntry) {
	slices.SortFunc(entries, func(a, b indexEntry) int {
		cmp, err := compareKeys(a.key, b.key)
		if err == nil && cmp != 0 {
			return cmp
		}
		if a.rowID < b.rowID {
			return -1
		}
		if a.rowID > b.rowID {
			return 1
		}
		return 0
	})
}

func compareKeys(a, b []datum.Value) (int, error) {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		cmp, err := compareValues(a[i], b[i])
		if err != nil {
			return 0, err
		}
		if cmp != 0 {
			return cmp, nil
		}
	}
	if len(a) < len(b) {
		return -1, nil
	}
	if len(a) > len(b) {
		return 1, nil
	}
	return 0, nil
}

func compareValues(a, b datum.Value) (int, error) {
	av := normalizeValue(a)
	bv := normalizeValue(b)
	aNull := av.IsNull()
	bNull := bv.IsNull()
	if aNull && bNull {
		return 0, nil
	}
	if aNull {
		return 1, nil
	}
	if bNull {
		return -1, nil
	}
	if av.Type != bv.Type {
		return 0, dberr.ErrTypeMismatch
	}
	switch av.Type {
	case datum.TypeInt:
		if av.Int < bv.Int {
			return -1, nil
		}
		if av.Int > bv.Int {
			return 1, nil
		}
		return 0, nil
	case datum.TypeFloat:
		if av.Float < bv.Float {
			return -1, nil
		}
		if av.Float > bv.Float {
			return 1, nil
		}
		return 0, nil
	case datum.TypeText:
		if av.Text < bv.Text {
			return -1, nil
		}
		if av.Text > bv.Text {
			return 1, nil
		}
		return 0, nil
	case datum.TypeBool:
		if av.Bool == bv.Bool {
			return 0, nil
		}
		if !av.Bool && bv.Bool {
			return -1, nil
		}
		return 1, nil
	default:
		return 0, dberr.ErrTypeMismatch
	}
}

func hasNullValue(vals []datum.Value) bool {
	for _, val := range vals {
		if val.IsNull() {
			return true
		}
	}
	return false
}

func cloneValues(vals []datum.Value) []datum.Value {
	if vals == nil {
		return nil
	}
	cp := make([]datum.Value, len(vals))
	copy(cp, vals)
	return cp
}

func cloneIndexSchema(src *access.IndexSchema) *access.IndexSchema {
	if src == nil {
		return nil
	}
	colIDs := make([]access.ColumnID, len(src.ColumnIDs))
	copy(colIDs, src.ColumnIDs)
	return &access.IndexSchema{
		ID:           src.ID,
		TableID:      src.TableID,
		Name:         src.Name,
		ColumnIDs:    colIDs,
		Primary:      src.Primary,
		Capabilities: src.Capabilities,
	}
}

func (idx *indexData) clone() *indexData {
	entries := make([]indexEntry, len(idx.entries))
	for i, e := range idx.entries {
		entries[i] = indexEntry{
			key:   cloneValues(e.key),
			rowID: e.rowID,
		}
	}
	return &indexData{
		schema:  *cloneIndexSchema(&idx.schema),
		entries: entries,
	}
}

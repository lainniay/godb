package e2e_test

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

type oracleAction uint8

const (
	oracleCreateTable oracleAction = iota
	oracleAlterTable
	oracleCreateIndex
	oracleDropIndex
	oracleDropTable
	oracleInsert
	oracleUpdate
	oracleDelete
	oracleGet
	oracleScan
	oracleIndexScan
	oracleCommit
	oracleRollback
)

func (action oracleAction) String() string {
	names := [...]string{
		"CreateTable", "AlterTable", "CreateIndex", "DropIndex", "DropTable", "Insert",
		"Update", "Delete", "Get", "Scan", "IndexScan", "Commit", "Rollback",
	}
	return names[action]
}

type oracleOperation struct {
	action   oracleAction
	table    string
	compound bool
	alter    access.AlterAction
	index    string
	columns  []int
	unique   bool
	row      datum.Row
	target   int
	bounds   access.KeyRange
	wantErr  error
}

type oracleResult struct {
	schema  *access.TableSchema
	index   *access.IndexSchema
	row     datum.Row
	found   bool
	records []access.RecordEntry
	entries []oracleIndexEntry
}

type oracleEngine struct {
	store access.DataAccess
	tx    access.Txn
}

type oracleIndexEntry struct {
	key datum.Row
	tag int64
}

const (
	oracleTagColumn     = 2
	oracleReadingColumn = 3
	oracleNoteColumn    = 5
	oracleBaseColumns   = 6
)

func TestDifferentialOracle(t *testing.T) {
	for _, seed := range []int64{17, 4703, 0x5eed} {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			runDifferentialOracle(t, seed)
		})
	}
}

func runDifferentialOracle(t *testing.T, seed int64) {
	rng := seededRand(seed)
	path := filepath.Join(t.TempDir(), "oracle.db")
	store, err := paged.CreateStore(path)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})

	memory := oracleEngine{store: mvp.NewStore()}
	disk := oracleEngine{store: store}
	step := 0
	check := func(op oracleOperation, exactError bool) bool {
		t.Helper()
		step++
		succeeded, err := compareOracleOperation(memory, disk, op, exactError)
		if err != nil {
			t.Fatalf("seed=%d step=%d %s table=%q index=%q target=%d bounds=%+v alter=%+v wantErr=%v: %v",
				seed, step, op.action, op.table, op.index, op.target, op.bounds, op.alter, op.wantErr, err)
		}
		return succeeded
	}
	checkpoint := func(phase string) {
		t.Helper()
		if err := compareOracleState(memory, disk); err != nil {
			t.Fatalf("seed=%d step=%d %s: %v", seed, step, phase, err)
		}
	}
	begin := func() {
		t.Helper()
		var memoryErr, diskErr error
		memory.tx, memoryErr = memory.store.Begin()
		disk.tx, diskErr = disk.store.Begin()
		if memoryErr != nil || diskErr != nil {
			t.Fatalf("seed=%d step=%d begin: mvp=%v paged=%v", seed, step, memoryErr, diskErr)
		}
	}

	begin()
	for _, op := range oracleCoverage(rng) {
		check(op, true)
		if op.action <= oracleDropTable || op.wantErr != nil {
			checkpoint("after DDL or rejected operation")
		}
	}
	checkpoint("initial state before commit")
	check(oracleOperation{action: oracleCommit}, true)
	begin()
	checkpoint("initial committed state")
	check(oracleOperation{action: oracleAlterTable, table: "single", alter: oracleAddColumn()}, true)
	check(oracleOperation{
		action: oracleInsert, table: "single",
		row: oracleRow(998, 2, 999, datum.FloatValue(5), datum.FloatValue(math.NaN()), datum.NullValue()),
	}, true)
	checkpoint("before rolling back DDL and DML")
	check(oracleOperation{action: oracleRollback}, true)
	begin()
	checkpoint("after rolling back DDL and DML")

	compoundActions := make(map[oracleAction]int)
	tagCollisions := make(map[string]int)
	for batch := range 50 {
		for offset := range 10 {
			op, err := randomOracleOperation(memory, rng, 100+batch*10+offset)
			if err != nil {
				t.Fatalf("seed=%d step=%d prepare random operation: %v", seed, step+1, err)
			}
			succeeded := check(op, op.wantErr != nil)
			if succeeded && op.table == "renamed" {
				compoundActions[op.action]++
			}
			if op.wantErr == dberr.ErrDuplicateKey {
				tagCollisions[op.table]++
				checkpoint("after rejecting random UNIQUE tag collision")
			}
		}
		checkpoint("before transaction end")

		action := oracleCommit
		if rng.Intn(4) == 0 || batch%10 == 4 {
			action = oracleRollback
		}
		check(oracleOperation{action: action}, true)

		if batch%5 == 4 {
			if err := store.Close(); err != nil {
				t.Fatalf("seed=%d step=%d close before reopen: %v", seed, step, err)
			}
			reopened, err := paged.OpenStore(path)
			if err != nil {
				t.Fatalf("seed=%d step=%d reopen: %v", seed, step, err)
			}
			store = reopened
			disk.store = store
		}
		begin()
		checkpoint("after commit/rollback or reopen")
	}
	check(oracleOperation{action: oracleCommit}, true)
	for _, action := range []oracleAction{oracleInsert, oracleUpdate, oracleDelete, oracleGet, oracleScan, oracleIndexScan} {
		if compoundActions[action] == 0 {
			t.Errorf("seed=%d step=%d no successful random %s on renamed", seed, step, action)
		}
	}
	for _, table := range []string{"single", "renamed"} {
		if tagCollisions[table] == 0 {
			t.Errorf("seed=%d step=%d no random UNIQUE tag collision on %s", seed, step, table)
		}
	}
}

func oracleSchema(name string, compound bool) *access.TableSchema {
	defaultTag := datum.IntValue(-1)
	return &access.TableSchema{
		Name: name,
		Columns: []access.ColumnSchema{
			{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
			{Name: "bucket", Type: datum.TypeInt, NotNull: true, PrimaryKey: compound},
			{Name: "tag", Type: datum.TypeInt, NotNull: true, Unique: true, Default: &defaultTag},
			{Name: "reading", Type: datum.TypeFloat},
			{Name: "payload", Type: datum.TypeFloat},
			{Name: "note", Type: datum.TypeText},
		},
	}
}

func oracleCoverage(rng *rand.Rand) []oracleOperation {
	const single, compound = "single", "compound"
	ops := []oracleOperation{
		{action: oracleCreateTable, table: single},
		{action: oracleCreateTable, table: compound, compound: true},
		{action: oracleCreateTable, table: single, wantErr: dberr.ErrTableAlreadyExists},
		{action: oracleCreateIndex, table: single, index: "reading_idx", columns: []int{oracleReadingColumn}},
		{action: oracleCreateIndex, table: compound, index: "bucket_reading", columns: []int{1, oracleReadingColumn}},
	}
	ids := []int64{math.MinInt64, -10, -1, 0, 1, 10, 99, math.MaxInt64}
	readings, payloads := oracleReadings(), oraclePayloads()
	for _, i := range rng.Perm(len(ids)) {
		tag := int64(i + 1)
		row := oracleRow(ids[i], 10, tag, readings[i], payloads[i], oracleNote(i))
		ops = append(ops, oracleOperation{action: oracleInsert, table: single, row: row})

		row = row.Clone()
		row[0] = datum.IntValue(ids[i/2])
		row[1] = datum.IntValue(10 + int64(i%2))
		ops = append(ops, oracleOperation{action: oracleInsert, table: compound, row: row})
	}
	ops = append(ops,
		oracleOperation{action: oracleCreateIndex, table: single, index: "note_uq", columns: []int{oracleNoteColumn}, unique: true},
		oracleOperation{action: oracleCreateIndex, table: compound, index: "note_bucket_uq", columns: []int{oracleNoteColumn, 1}, unique: true},
		oracleOperation{action: oracleCreateIndex, table: single, index: "reading_idx", columns: []int{oracleReadingColumn}, wantErr: dberr.ErrIndexAlreadyExists},
		oracleOperation{action: oracleInsert, table: single, row: oracleRow(math.MinInt64, 98, 90, datum.NullValue(), datum.NullValue(), datum.NullValue()), wantErr: dberr.ErrDuplicateKey},
		oracleOperation{action: oracleInsert, table: compound, row: oracleRow(math.MinInt64, 10, 91, datum.NullValue(), datum.NullValue(), datum.NullValue()), wantErr: dberr.ErrDuplicateKey},
		oracleOperation{action: oracleInsert, table: single, row: oracleRow(500, 10, 1, datum.NullValue(), datum.NullValue(), datum.NullValue()), wantErr: dberr.ErrDuplicateKey},
		oracleOperation{action: oracleInsert, table: single, row: oracleRow(500, 10, 92, datum.NullValue(), datum.NullValue(), oracleNote(1)), wantErr: dberr.ErrDuplicateKey},
		oracleOperation{action: oracleInsert, table: single, row: datum.Row{datum.IntValue(1)}, wantErr: dberr.ErrSchemaMismatch},
	)
	missing := oracleRow(502, 10, 92, datum.NullValue(), datum.NullValue(), datum.NullValue())
	missing[1] = datum.NullValue()
	badType := oracleRow(503, 10, 93, datum.TextValue("wrong type"), datum.NullValue(), datum.NullValue())
	ops = append(ops,
		oracleOperation{action: oracleInsert, table: single, row: missing, wantErr: dberr.ErrNotNullViolation},
		oracleOperation{action: oracleInsert, table: single, row: badType, wantErr: dberr.ErrTypeMismatch},
		oracleOperation{action: oracleUpdate, table: single, target: 0, row: oracleRow(777, 10, 1, datum.FloatValue(math.Copysign(0, -1)), datum.FloatValue(math.NaN()), oracleNote(0))},
		oracleOperation{action: oracleGet, table: single, target: 0},
		oracleOperation{action: oracleGet, table: single, target: -1},
		oracleOperation{action: oracleScan, table: compound},
	)
	for _, bounds := range oracleRanges(datum.FloatValue(0), datum.FloatValue(math.Inf(1))) {
		ops = append(ops, oracleOperation{action: oracleIndexScan, table: single, index: "reading_idx", bounds: bounds})
	}
	for _, bounds := range oracleRanges(datum.IntValue(10), datum.IntValue(11)) {
		ops = append(ops, oracleOperation{action: oracleIndexScan, table: compound, index: "bucket_reading", bounds: bounds})
	}
	ops = append(ops,
		oracleOperation{action: oracleIndexScan, table: single, index: "reading_idx", bounds: access.PointRange(datum.IntValue(0)), wantErr: dberr.ErrTypeMismatch},
		oracleOperation{action: oracleIndexScan, table: single, index: "reading_idx", bounds: access.PointRange(), wantErr: dberr.ErrSchemaMismatch},
		oracleOperation{action: oracleAlterTable, table: compound, alter: oracleAddColumn()},
		oracleOperation{action: oracleScan, table: compound},
		oracleOperation{action: oracleAlterTable, table: compound, alter: &access.RenameColumnAction{ColumnName: "extra", NewName: "flag"}},
		oracleOperation{action: oracleAlterTable, table: compound, alter: &access.RenameTableAction{NewName: "renamed"}},
		oracleOperation{action: oracleScan, table: "compound", wantErr: dberr.ErrTableNotFound},
		oracleOperation{action: oracleScan, table: "renamed"},
		oracleOperation{action: oracleAlterTable, table: "renamed", alter: &access.DropColumnAction{ColumnName: "flag"}},
		oracleOperation{action: oracleDelete, table: "renamed", target: 0},
		oracleOperation{action: oracleDropIndex, table: "renamed", index: "note_bucket_uq"},
		oracleOperation{action: oracleScan, table: "renamed"},
		oracleOperation{action: oracleCreateTable, table: "disposable"},
		oracleOperation{action: oracleInsert, table: "disposable", row: oracleRow(1, 2, 3, datum.NullValue(), datum.NullValue(), datum.NullValue())},
		oracleOperation{action: oracleDropTable, table: "disposable"},
		oracleOperation{action: oracleScan, table: "disposable", wantErr: dberr.ErrTableNotFound},
	)
	return ops
}

func oracleReadings() []datum.Value {
	return []datum.Value{
		datum.FloatValue(math.Inf(-1)), datum.FloatValue(-9), datum.FloatValue(math.Copysign(0, -1)),
		datum.FloatValue(0), datum.FloatValue(8), datum.FloatValue(math.Inf(1)), datum.NullValue(), datum.FloatValue(1),
	}
}

func oraclePayloads() []datum.Value {
	return []datum.Value{
		datum.FloatValue(math.NaN()), datum.FloatValue(math.Float64frombits(0xfff8000000000042)),
		datum.FloatValue(math.Copysign(0, -1)), datum.FloatValue(0), datum.FloatValue(math.Inf(-1)),
		datum.FloatValue(math.Inf(1)), datum.NullValue(), datum.FloatValue(1),
	}
}

func oracleNote(serial int) datum.Value {
	switch serial % 5 {
	case 0:
		return datum.NullValue()
	case 1:
		return datum.TextValue(fmt.Sprintf("%d\x00月", serial))
	case 2:
		return datum.TextValue(fmt.Sprintf("%d\x00%s", serial, strings.Repeat("长文本", 64)))
	default:
		return datum.TextValue(fmt.Sprintf("note-%d", serial))
	}
}

func oracleRow(id, bucket, tag int64, reading, payload, note datum.Value) datum.Row {
	return datum.Row{datum.IntValue(id), datum.IntValue(bucket), datum.IntValue(tag), reading, payload, note}
}

func oracleAddColumn() *access.AddColumnAction {
	value := datum.BoolValue(true)
	return &access.AddColumnAction{
		Column: access.ColumnSchema{Name: "extra", Type: datum.TypeBool, NotNull: true, Default: &value},
	}
}

func oracleRanges(lower, upper datum.Value) []access.KeyRange {
	return []access.KeyRange{
		access.UnboundedRange(),
		{Start: access.InclusiveBound(lower)},
		{Start: access.ExclusiveBound(lower)},
		{End: access.InclusiveBound(upper)},
		{End: access.ExclusiveBound(upper)},
		{Start: access.ExclusiveBound(lower), End: access.InclusiveBound(upper)},
		access.PointRange(lower),
		{Start: access.InclusiveBound(datum.NullValue())},
		{End: access.ExclusiveBound(datum.NullValue())},
		access.PointRange(datum.NullValue()),
	}
}

func randomOracleOperation(memory oracleEngine, rng *rand.Rand, serial int) (oracleOperation, error) {
	tables, err := memory.store.ListTables(memory.tx)
	if err != nil {
		return oracleOperation{}, err
	}
	slices.SortFunc(tables, func(a, b *access.TableSchema) int {
		return cmp.Compare(a.Name, b.Name)
	})
	table := tables[rng.Intn(len(tables))]
	reading := oracleReadings()
	payload := oraclePayloads()
	ids := []int64{int64(serial), int64(serial), math.MinInt64, math.MaxInt64, -1, 0, 1}
	id := ids[rng.Intn(len(ids))]
	op := oracleOperation{
		table: table.Name,
		row: oracleRow(id, int64(rng.Intn(6)), int64(serial), reading[rng.Intn(len(reading))],
			payload[rng.Intn(len(payload))], oracleNote(serial)),
		target: rng.Intn(1000),
	}

	switch rng.Intn(26) {
	case 0, 1, 2, 3, 4, 5:
		op.action = oracleInsert
	case 6, 7, 8, 9:
		op.action = oracleUpdate
	case 10, 11:
		op.action = oracleDelete
	case 12, 13:
		op.action = oracleGet
	case 14:
		op.action = oracleScan
	case 15, 16, 17:
		op.action = oracleIndexScan
		op.index, op.bounds = randomOracleIndexRange(rng, table)
	case 18:
		op.action, op.index, op.unique = oracleCreateIndex, "bucket_tag_uq", true
		op.columns = []int{1, oracleTagColumn}
	case 19:
		op.action, op.index = oracleDropIndex, "bucket_tag_uq"
	case 20:
		op.action, op.alter = oracleAlterTable, oracleAddColumn()
	case 21:
		op.action, op.alter = oracleAlterTable, &access.DropColumnAction{ColumnName: "extra"}
	case 22:
		op.action, op.table, op.compound = oracleCreateTable, "scratch", rng.Intn(2) == 0
	case 23:
		op.action, op.table = oracleDropTable, "scratch"
	case 24, 25:
		op.action = oracleInsert
		rows, err := memory.tableRecords(table.ID)
		if err != nil {
			return oracleOperation{}, err
		}
		if len(rows) > 0 {
			other := rows[rng.Intn(len(rows))].Row
			// 新主键和不同的 bucket 将冲突限定在 tag 的单列 UNIQUE 约束
			op.row[0] = datum.IntValue(int64(serial))
			op.row[1] = datum.IntValue(other[1].Int + 1)
			op.row[oracleTagColumn] = other[oracleTagColumn]
			op.wantErr = dberr.ErrDuplicateKey
		}
	}
	return op, nil
}

func randomOracleIndexRange(rng *rand.Rand, table *access.TableSchema) (string, access.KeyRange) {
	index := table.Indexes[rng.Intn(len(table.Indexes))]
	column := slices.IndexFunc(table.Columns, func(column access.ColumnSchema) bool {
		return column.ID == index.ColumnIDs[0]
	})
	var lower, upper datum.Value
	switch table.Columns[column].Type {
	case datum.TypeInt:
		lower, upper = datum.IntValue(0), datum.IntValue(10)
	case datum.TypeFloat:
		lower, upper = datum.FloatValue(0), datum.FloatValue(8)
	case datum.TypeText:
		lower, upper = datum.TextValue("note-"), datum.TextValue("note-z")
	default:
		panic("unexpected oracle index type")
	}
	ranges := oracleRanges(lower, upper)
	return index.Name, ranges[rng.Intn(len(ranges))]
}

func compareOracleOperation(memory, disk oracleEngine, op oracleOperation, exactError bool) (bool, error) {
	want, memoryErr := memory.apply(op)
	got, diskErr := disk.apply(op)
	if !sameOracleError(memoryErr, diskErr) {
		return false, fmt.Errorf("different errors: mvp=%v paged=%v", memoryErr, diskErr)
	}
	if exactError && !errors.Is(memoryErr, op.wantErr) {
		return false, fmt.Errorf("got %v, want %v", memoryErr, op.wantErr)
	}
	if memoryErr != nil {
		return false, nil
	}
	if !sameOracleSchema(want.schema, got.schema) || !reflect.DeepEqual(want.index, got.index) {
		return false, fmt.Errorf("different returned metadata: mvp=%+v/%+v paged=%+v/%+v", want.schema, want.index, got.schema, got.index)
	}
	if want.found != got.found || !sameRow(want.row, got.row) {
		return false, fmt.Errorf("different Get results: mvp=(%+v, %t) paged=(%+v, %t)", want.row, want.found, got.row, got.found)
	}
	if err := compareOracleRecords(want.records, got.records); err != nil {
		return false, err
	}
	if err := compareOracleEntries(want.entries, got.entries); err != nil {
		return false, err
	}
	switch op.action {
	case oracleGet:
		return want.found, nil
	case oracleScan:
		return len(want.records) > 0, nil
	case oracleIndexScan:
		return len(want.entries) > 0, nil
	default:
		return true, nil
	}
}

func sameOracleError(memory, disk error) bool {
	if memory == nil || disk == nil {
		return memory == nil && disk == nil
	}
	for _, sentinel := range []error{
		dberr.ErrTableNotFound, dberr.ErrTableAlreadyExists, dberr.ErrColumnNotFound,
		dberr.ErrColumnAlreadyExist, dberr.ErrIndexNotFound, dberr.ErrIndexAlreadyExists,
		dberr.ErrRowNotFound, dberr.ErrDuplicateKey, dberr.ErrNotNullViolation,
		dberr.ErrTypeMismatch, dberr.ErrSchemaMismatch, dberr.ErrSchemaConflict,
		dberr.ErrUnsupportedOp, dberr.ErrTxnAborted, dberr.ErrTxnClosed, dberr.ErrTxnConflict,
		dberr.ErrArenaClosed, dberr.ErrInvalidPage, dberr.ErrCommitUncertain,
	} {
		if errors.Is(memory, sentinel) {
			return errors.Is(disk, sentinel)
		}
	}
	return false
}

func (engine oracleEngine) apply(op oracleOperation) (oracleResult, error) {
	var result oracleResult
	var err error
	switch op.action {
	case oracleCommit:
		return result, engine.store.Commit(engine.tx)
	case oracleRollback:
		return result, engine.store.Rollback(engine.tx)
	case oracleCreateTable:
		result.schema, err = engine.store.CreateTable(engine.tx, oracleSchema(op.table, op.compound))
		return result, err
	}

	table, err := engine.store.GetTableByName(engine.tx, op.table)
	if err != nil {
		return result, err
	}
	switch op.action {
	case oracleAlterTable:
		result.schema, err = engine.store.AlterTable(engine.tx, table.ID, op.alter)
	case oracleCreateIndex:
		result.index, err = engine.store.CreateIndex(engine.tx, indexSpec(table, op.index, op.unique, op.columns...))
	case oracleDropIndex:
		err = engine.store.DropIndex(engine.tx, table.ID, oracleIndexID(table, op.index))
	case oracleDropTable:
		err = engine.store.DropTable(engine.tx, table.ID)
	case oracleInsert:
		row := oraclePadRow(table, op.row)
		var key access.RowKey
		key, err = engine.store.Insert(engine.tx, table.ID, row)
		if err == nil {
			err = engine.verifyRowKey(table.ID, key, row, true)
		}
	case oracleGet, oracleUpdate, oracleDelete:
		err = engine.applyRowOperation(table, op, &result)
	case oracleScan:
		result.records, err = engine.tableRecords(table.ID)
	case oracleIndexScan:
		result.entries, err = engine.scanIndex(table.ID, oracleIndexID(table, op.index), op.bounds)
	default:
		panic("unknown oracle action")
	}
	return result, err
}

func oraclePadRow(table *access.TableSchema, row datum.Row) datum.Row {
	if len(row) != oracleBaseColumns || len(table.Columns) == oracleBaseColumns {
		return row
	}
	row = row.Clone()
	for _, column := range table.Columns[oracleBaseColumns:] {
		row = append(row, *column.Default)
	}
	return row
}

func (engine oracleEngine) applyRowOperation(table *access.TableSchema, op oracleOperation, result *oracleResult) error {
	var key access.RowKey
	if op.target >= 0 {
		rows, err := engine.tableRecords(table.ID)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			key = rows[op.target%len(rows)].Key
		}
	}
	switch op.action {
	case oracleGet:
		var err error
		result.row, result.found, err = engine.store.Get(engine.tx, table.ID, key)
		return err
	case oracleUpdate:
		row := oraclePadRow(table, op.row)
		if err := engine.store.Update(engine.tx, table.ID, key, row); err != nil {
			return err
		}
		return engine.verifyRowKey(table.ID, key, row, true)
	case oracleDelete:
		if err := engine.store.Delete(engine.tx, table.ID, key); err != nil {
			return err
		}
		return engine.verifyRowKey(table.ID, key, nil, false)
	default:
		panic("unknown oracle row action")
	}
}

func (engine oracleEngine) verifyRowKey(table access.TableID, key access.RowKey, row datum.Row, exists bool) error {
	got, found, err := engine.store.Get(engine.tx, table, key)
	if err != nil || found != exists || !sameRow(row, got) {
		return fmt.Errorf("Get after mutation for RowKey %x: got (%+v, %t, %v), want (%+v, %t, nil)", key, got, found, err, row, exists)
	}
	return nil
}

func (engine oracleEngine) tableRecords(table access.TableID) ([]access.RecordEntry, error) {
	rows, err := records(engine.store, engine.tx, table)
	slices.SortFunc(rows, func(a, b access.RecordEntry) int {
		return cmp.Compare(a.Row[oracleTagColumn].Int, b.Row[oracleTagColumn].Int)
	})
	return rows, err
}

func oracleIndexID(table *access.TableSchema, name string) access.IndexID {
	for _, index := range table.Indexes {
		if index.Name == name {
			return index.ID
		}
	}
	return 0
}

func (engine oracleEngine) scanIndex(table access.TableID, index access.IndexID, bounds access.KeyRange) ([]oracleIndexEntry, error) {
	entries, err := indexEntries(engine.store, engine.tx, table, index, bounds)
	if err != nil {
		return nil, err
	}
	result := make([]oracleIndexEntry, 0, len(entries))
	for _, entry := range entries {
		row, found, err := engine.store.Get(engine.tx, table, entry.RowKey)
		if err != nil || !found {
			return nil, fmt.Errorf("index %d references missing RowKey %x: %v", index, entry.RowKey, err)
		}
		result = append(result, oracleIndexEntry{key: entry.IndexKey, tag: row[oracleTagColumn].Int})
	}

	// 同一逻辑索引键下的顺序不依赖各引擎分配的 RowKey
	for first := 0; first < len(result); {
		end := first + 1
		for end < len(result) && sameRow(result[first].key, result[end].key) {
			end++
		}
		slices.SortFunc(result[first:end], func(a, b oracleIndexEntry) int {
			return cmp.Compare(a.tag, b.tag)
		})
		first = end
	}
	return result, nil
}

func sameOracleSchema(a, b *access.TableSchema) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if a.ID != b.ID || a.Name != b.Name || a.Version != b.Version || !reflect.DeepEqual(a.Columns, b.Columns) {
		return false
	}
	byID := func(a, b access.IndexSchema) int {
		return cmp.Compare(a.ID, b.ID)
	}
	aIndexes, bIndexes := slices.Clone(a.Indexes), slices.Clone(b.Indexes)
	slices.SortFunc(aIndexes, byID)
	slices.SortFunc(bIndexes, byID)
	return slices.EqualFunc(aIndexes, bIndexes, func(a, b access.IndexSchema) bool {
		return reflect.DeepEqual(a, b)
	})
}

func compareOracleRecords(want, got []access.RecordEntry) error {
	if len(want) != len(got) {
		return fmt.Errorf("Scan row count: mvp=%d paged=%d", len(want), len(got))
	}
	for i := range want {
		if !sameRow(want[i].Row, got[i].Row) {
			return fmt.Errorf("Scan row %d: mvp=%+v paged=%+v", i, want[i].Row, got[i].Row)
		}
	}
	return nil
}

func compareOracleEntries(want, got []oracleIndexEntry) error {
	if len(want) != len(got) {
		return fmt.Errorf("IndexScan row count: mvp=%d paged=%d", len(want), len(got))
	}
	for i := range want {
		if want[i].tag != got[i].tag || !sameRow(want[i].key, got[i].key) {
			return fmt.Errorf("IndexScan entry %d: mvp=%+v paged=%+v", i, want[i], got[i])
		}
	}
	return nil
}

func compareOracleState(memory, disk oracleEngine) error {
	want, memoryErr := memory.store.ListTables(memory.tx)
	got, diskErr := disk.store.ListTables(disk.tx)
	if memoryErr != nil || diskErr != nil {
		return fmt.Errorf("ListTables: mvp=%v paged=%v", memoryErr, diskErr)
	}
	if len(want) != len(got) {
		return fmt.Errorf("ListTables count: mvp=%d paged=%d", len(want), len(got))
	}
	byName := func(a, b *access.TableSchema) int {
		return cmp.Compare(a.Name, b.Name)
	}
	slices.SortFunc(want, byName)
	slices.SortFunc(got, byName)
	for i, table := range want {
		if !sameOracleSchema(table, got[i]) {
			return fmt.Errorf("ListTables schema: mvp=%+v paged=%+v", table, got[i])
		}
		if err := compareOracleTable(memory, disk, table, got[i]); err != nil {
			return fmt.Errorf("table %q: %w", table.Name, err)
		}
	}
	return nil
}

func compareOracleTable(memory, disk oracleEngine, want, got *access.TableSchema) error {
	wantRows, memoryErr := memory.tableRecords(want.ID)
	gotRows, diskErr := disk.tableRecords(got.ID)
	if memoryErr != nil || diskErr != nil {
		return fmt.Errorf("Scan: mvp=%v paged=%v", memoryErr, diskErr)
	}
	if err := compareOracleRecords(wantRows, gotRows); err != nil {
		return err
	}
	if err := assertIndexConsistency(memory.store, memory.tx, want, wantRows); err != nil {
		return fmt.Errorf("mvp: %w", err)
	}
	if err := assertIndexConsistency(disk.store, disk.tx, got, gotRows); err != nil {
		return fmt.Errorf("paged: %w", err)
	}
	for _, index := range want.Indexes {
		wantEntries, memoryErr := memory.scanIndex(want.ID, index.ID, access.UnboundedRange())
		gotEntries, diskErr := disk.scanIndex(got.ID, index.ID, access.UnboundedRange())
		if memoryErr != nil || diskErr != nil {
			return fmt.Errorf("IndexScan %q: mvp=%v paged=%v", index.Name, memoryErr, diskErr)
		}
		if err := compareOracleEntries(wantEntries, gotEntries); err != nil {
			return fmt.Errorf("index %q: %w", index.Name, err)
		}
	}
	return nil
}

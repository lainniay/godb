package e2e_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

func optimizationStore(t *testing.T, path string) *paged.Store {
	t.Helper()
	store, err := paged.CreateStoreWithOptions(path, optimizationOptions())
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})
	return store
}

func optimizationOptions() physical.Options {
	return physical.Options{DisableAutoCheckpoint: true, BufferPoolPages: 512, BufferPoolShards: 1}
}

func pageReads(s physical.Stats) uint64 {
	return s.Hits + s.Misses
}

func TestOptimizationBufferPoolAndSnapshotRoots(t *testing.T) {
	path := filepath.Join(t.TempDir(), "optimization.db")
	store := optimizationStore(t, path)
	var schema *access.TableSchema
	var keys []access.RowKey
	payload := datum.TextValue(strings.Repeat("热点", 60))
	mustOK(t, store.Batch(func(tx access.Txn) error {
		var err error
		schema, err = store.CreateTable(tx, &access.TableSchema{
			Name: "hot_rows",
			Columns: []access.ColumnSchema{
				{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
				{Name: "payload", Type: datum.TypeText, Default: &payload},
			},
		})
		if err != nil {
			return err
		}
		for id := range 240 {
			key, err := store.Insert(tx, schema.ID, datum.Row{datum.IntValue(int64(id)), payload})
			if err != nil {
				return err
			}
			keys = append(keys, key)
		}
		return nil
	}))
	mustOK(t, store.Close())
	store, err := paged.OpenStoreWithOptions(path, optimizationOptions())
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})

	before := pageReads(store.Stats())
	tx, err := store.Begin()
	mustOK(t, err)
	defer store.Rollback(tx)
	opened := pageReads(store.Stats())
	if opened <= before {
		t.Fatal("first snapshot did not read its roots")
	}
	for range 8 {
		other, err := store.Begin()
		mustOK(t, err)
		mustOK(t, store.Commit(other))
	}
	if after := pageReads(store.Stats()); after != opened {
		t.Fatalf("same-LSN snapshot opens read %d additional pages", after-opened)
	}

	fullPass := func() {
		t.Helper()
		rows, err := records(store, tx, schema.ID)
		mustOK(t, err)
		if len(rows) != len(keys) {
			t.Fatalf("scan has %d rows, want %d", len(rows), len(keys))
		}
		for _, i := range []int{0, 120, 239} {
			row, ok, err := store.Get(tx, schema.ID, keys[i])
			mustOK(t, err)
			if !ok || !sameRow(row, datum.Row{datum.IntValue(int64(i)), payload}) {
				t.Fatalf("Get(%d) = %v, found %t", i, row, ok)
			}
		}
	}
	cold := store.Stats()
	fullPass()
	warm := store.Stats()
	for range 3 {
		fullPass()
	}
	hot := store.Stats()
	if warm.Misses <= cold.Misses || hot.Misses != warm.Misses || hot.Hits-warm.Hits < 30 {
		t.Fatalf("hot pages did not stay cached: cold=%+v warm=%+v hot=%+v", cold, warm, hot)
	}
}

func TestOptimizationTransactionMetadataCache(t *testing.T) {
	store := optimizationStore(t, filepath.Join(t.TempDir(), "optimization.db"))
	var schema *access.TableSchema
	var key access.RowKey
	def := datum.TextValue("default")
	mustOK(t, store.Batch(func(tx access.Txn) error {
		var err error
		schema, err = store.CreateTable(tx, &access.TableSchema{
			Name: "cache_rows",
			Columns: []access.ColumnSchema{
				{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
				{Name: "label", Type: datum.TypeText, Default: &def},
			},
		})
		if err != nil {
			return err
		}
		key, err = store.Insert(tx, schema.ID, datum.Row{datum.IntValue(1), def})
		return err
	}))

	tx, err := store.Begin()
	mustOK(t, err)
	view, err := store.GetTableByID(tx, schema.ID)
	mustOK(t, err)
	view.Columns[0].Name = "corrupt"
	*view.Columns[1].Default = datum.TextValue("corrupt")
	view.Indexes[0].ColumnIDs[0] = 0
	point := access.PointRange(datum.IntValue(1))
	warmReaders := func() {
		t.Helper()
		fresh, err := store.GetTableByID(tx, schema.ID)
		mustOK(t, err)
		if fresh.Columns[0].Name != "id" || !sameValue(*fresh.Columns[1].Default, def) || fresh.Indexes[0].ColumnIDs[0] != schema.Columns[0].ID {
			t.Fatalf("cached schema mutated: %+v", fresh)
		}
		row, found, err := store.Get(tx, schema.ID, key)
		mustOK(t, err)
		if !found || !sameRow(row, datum.Row{datum.IntValue(1), def}) {
			t.Fatalf("cached Get = %v, found %t", row, found)
		}
		entries, err := indexEntries(store, tx, schema.ID, schema.Indexes[0].ID, point)
		mustOK(t, err)
		if len(entries) != 1 || !entries[0].RowKey.Equal(key) || !sameRow(entries[0].IndexKey, datum.Row{datum.IntValue(1)}) {
			t.Fatalf("cached index lookup = %v", entries)
		}
	}
	warmReaders()
	baseline := pageReads(store.Stats())
	for range 8 {
		warmReaders()
	}
	if after := pageReads(store.Stats()); after != baseline {
		t.Fatalf("cached leaf lookups read %d additional pages", after-baseline)
	}
	mustOK(t, store.Commit(tx))

	mustOK(t, store.Batch(func(tx access.Txn) error {
		old, err := store.GetTableByID(tx, schema.ID)
		if err != nil {
			return err
		}
		columnDefault := datum.IntValue(7)
		if _, err := store.AlterTable(tx, schema.ID, &access.AddColumnAction{Column: access.ColumnSchema{
			Name: "score", Type: datum.TypeInt, NotNull: true, Default: &columnDefault,
		}}); err != nil {
			return err
		}
		altered, err := store.GetTableByID(tx, schema.ID)
		if err != nil {
			return err
		}
		if altered.Version <= old.Version || len(altered.Columns) != 3 || altered.Columns[2].Name != "score" {
			return fmt.Errorf("stale schema after ALTER: %+v", altered)
		}
		row, found, err := store.Get(tx, schema.ID, key)
		if err != nil {
			return err
		}
		if !found || !sameRow(row, datum.Row{datum.IntValue(1), def, columnDefault}) {
			return fmt.Errorf("existing row after ALTER: %v, found %t", row, found)
		}
		idx, err := store.CreateIndex(tx, indexSpec(altered, "cache_score", false, 2))
		if err != nil {
			return err
		}
		if _, err := store.Insert(tx, schema.ID, datum.Row{datum.IntValue(2), def, columnDefault}); err != nil {
			return err
		}
		entries, err := indexEntries(store, tx, schema.ID, idx.ID, access.PointRange(columnDefault))
		if err != nil {
			return err
		}
		if len(entries) != 2 {
			return fmt.Errorf("new index has %d entries, want 2", len(entries))
		}
		if err := store.DropIndex(tx, schema.ID, idx.ID); err != nil {
			return err
		}
		_, err = indexEntries(store, tx, schema.ID, idx.ID, access.UnboundedRange())
		if !errors.Is(err, dberr.ErrIndexNotFound) {
			return fmt.Errorf("scan dropped index: got %v, want %v", err, dberr.ErrIndexNotFound)
		}
		if err := store.DropTable(tx, schema.ID); err != nil {
			return err
		}
		_, _, err = store.Get(tx, schema.ID, key)
		if !errors.Is(err, dberr.ErrTableNotFound) {
			return fmt.Errorf("read dropped table: got %v, want %v", err, dberr.ErrTableNotFound)
		}
		_, err = store.GetTableByID(tx, schema.ID)
		if !errors.Is(err, dberr.ErrTableNotFound) {
			return fmt.Errorf("lookup dropped table: got %v, want %v", err, dberr.ErrTableNotFound)
		}
		return nil
	}))
}

func TestOptimizationLazyCursorsSeeRootSplit(t *testing.T) {
	store := optimizationStore(t, filepath.Join(t.TempDir(), "optimization.db"))
	mustOK(t, store.Batch(func(tx access.Txn) error {
		schema, err := store.CreateTable(tx, &access.TableSchema{
			Name: "cursor_rows",
			Columns: []access.ColumnSchema{
				{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
				{Name: "label", Type: datum.TypeText},
			},
		})
		if err != nil {
			return err
		}
		idx, err := store.CreateIndex(tx, indexSpec(schema, "cursor_label", false, 1))
		if err != nil {
			return err
		}
		rowFor := func(i int) datum.Row {
			return datum.Row{datum.IntValue(int64(i)), datum.TextValue(fmt.Sprintf("%04d-%s", i, strings.Repeat("x", 180)))}
		}
		keys := make(map[int64]access.RowKey)
		insert := func(i int) error {
			key, err := store.Insert(tx, schema.ID, rowFor(i))
			keys[int64(i)] = key
			return err
		}
		if err := insert(0); err != nil {
			return err
		}
		recordIt, err := store.Scan(tx, schema.ID)
		if err != nil {
			return err
		}
		defer recordIt.Close()
		indexIt, err := store.IndexScan(tx, schema.ID, idx.ID, access.UnboundedRange())
		if err != nil {
			return err
		}
		defer indexIt.Close()
		const count = 180
		for i := 1; i < count; i++ {
			if err := insert(i); err != nil {
				return err
			}
		}
		rows, err := collect(recordIt)
		if err != nil {
			return err
		}
		entries, err := collect(indexIt)
		if err != nil {
			return err
		}
		if len(rows) != count || len(entries) != count {
			return fmt.Errorf("pre-split cursors yielded %d rows and %d entries, want %d each", len(rows), len(entries), count)
		}
		seen := make(map[int64]struct{}, count)
		for _, row := range rows {
			id := row.Row[0].Int
			if _, duplicate := seen[id]; duplicate || !row.Key.Equal(keys[id]) || !sameRow(row.Row, rowFor(int(id))) {
				return fmt.Errorf("unexpected record %v", row)
			}
			seen[id] = struct{}{}
		}
		for i, entry := range entries {
			if !entry.RowKey.Equal(keys[int64(i)]) || !sameRow(entry.IndexKey, rowFor(i)[1:]) {
				return fmt.Errorf("index entry %d = %v", i, entry)
			}
		}
		return nil
	}))
}

func TestOptimizationBoundedCompositeIndexSkipsNullTail(t *testing.T) {
	store := optimizationStore(t, filepath.Join(t.TempDir(), "optimization.db"))
	var schema *access.TableSchema
	var idx *access.IndexSchema
	null := datum.NullValue()
	mustOK(t, store.Batch(func(tx access.Txn) error {
		var err error
		schema, err = store.CreateTable(tx, &access.TableSchema{
			Name: "null_tail",
			Columns: []access.ColumnSchema{
				{Name: "a", Type: datum.TypeInt}, {Name: "b", Type: datum.TypeText},
			},
		})
		if err != nil {
			return err
		}
		idx, err = store.CreateIndex(tx, indexSpec(schema, "null_tail_ab", false, 0, 1))
		if err != nil {
			return err
		}
		for _, row := range []datum.Row{
			{datum.IntValue(9), datum.TextValue("below")}, {datum.IntValue(10), null},
			{datum.IntValue(10), datum.TextValue("edge")}, {datum.IntValue(11), datum.TextValue("above")},
		} {
			if _, err := store.Insert(tx, schema.ID, row); err != nil {
				return err
			}
		}
		for i := range 320 {
			if _, err := store.Insert(tx, schema.ID, datum.Row{null, datum.TextValue(fmt.Sprintf("%04d-%s", i, strings.Repeat("页", 45)))}); err != nil {
				return err
			}
		}
		return nil
	}))
	tx, err := store.Begin()
	mustOK(t, err)
	defer store.Rollback(tx)
	all, err := indexEntries(store, tx, schema.ID, idx.ID, access.UnboundedRange())
	mustOK(t, err)
	if len(all) != 324 {
		t.Fatalf("unbounded scan returned %d entries", len(all))
	}
	for i, entry := range all[4:] {
		want := datum.Row{null, datum.TextValue(fmt.Sprintf("%04d-%s", i, strings.Repeat("页", 45)))}
		if !sameRow(entry.IndexKey, want) {
			t.Fatalf("NULL tail entry %d = %v, want %v", i, entry.IndexKey, want)
		}
	}
	rows, err := records(store, tx, schema.ID)
	mustOK(t, err)
	indexed, err := store.GetTableByID(tx, schema.ID)
	mustOK(t, err)
	mustOK(t, assertIndexConsistency(store, tx, indexed, rows))
	before := pageReads(store.Stats())
	_, err = indexEntries(store, tx, schema.ID, idx.ID, access.UnboundedRange())
	mustOK(t, err)
	afterFull := pageReads(store.Stats())
	bounded, err := indexEntries(store, tx, schema.ID, idx.ID, access.KeyRange{Start: access.InclusiveBound(datum.IntValue(10))})
	mustOK(t, err)
	if len(bounded) != 2 || !sameRow(bounded[0].IndexKey, datum.Row{datum.IntValue(10), datum.TextValue("edge")}) ||
		!sameRow(bounded[1].IndexKey, datum.Row{datum.IntValue(11), datum.TextValue("above")}) {
		t.Fatalf("bounded scan returned %v", bounded)
	}
	if boundedReads, fullReads := pageReads(store.Stats())-afterFull, afterFull-before; boundedReads >= fullReads {
		t.Fatalf("bounded reads = %d, unbounded reads = %d", boundedReads, fullReads)
	}
}

func TestOptimizationSnapshotPageHistoryAndCommitBacklog(t *testing.T) {
	synctest.Test(t, verifySnapshotPageHistoryAndCommitBacklog)
}

func verifySnapshotPageHistoryAndCommitBacklog(t *testing.T) {
	const pageSize = 256
	arena, err := physical.CreateWithOptions(filepath.Join(t.TempDir(), "history.db"), pageSize, physical.Options{
		DisableAutoCheckpoint: true, GroupCommitDelay: 2 * time.Millisecond,
	})
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, arena.Close())
	})
	image := func(value uint64) []byte {
		data := make([]byte, pageSize)
		binary.BigEndian.PutUint64(data, value)
		return data
	}
	var initial [4]physical.Page
	for i := range initial {
		initial[i], err = arena.Alloc()
		mustOK(t, err)
		mustOK(t, initial[i].Write(image(uint64(i+1))))
	}
	mustOK(t, initial[2].Free())
	mustOK(t, arena.Commit())
	old, err := arena.Snapshot()
	mustOK(t, err)
	defer old.Close()

	assertPage := func(snap *physical.Snapshot, id physical.PageID, want uint64) {
		t.Helper()
		p, err := snap.Page(id)
		mustOK(t, err)
		data, err := p.Read()
		mustOK(t, err)
		if !bytes.Equal(data, image(want)) {
			t.Fatalf("snapshot %d, page %d: got image prefix %x, want %d", snap.LSN(), id, data[:8], want)
		}
	}
	assertOld := func() {
		t.Helper()
		assertPage(old, initial[0].ID(), 1)
		assertPage(old, initial[1].ID(), 2)
		assertPage(old, initial[3].ID(), 4)
		for _, id := range []physical.PageID{initial[2].ID(), initial[3].ID() + 1} {
			_, err := old.Page(id)
			expectError(t, err, dberr.ErrInvalidPage)
		}
	}
	assertOld()

	const batches = 240
	pending := make([]<-chan error, 0, batches)
	active := initial[1]
	var tail physical.Page
	freeID := initial[2].ID()
	for i := range batches {
		next, err := arena.Alloc()
		mustOK(t, err)
		if next.ID() != freeID {
			t.Fatalf("batch %d did not reuse page %d, allocated %d", i, freeID, next.ID())
		}
		if i == 0 {
			tail, err = arena.Alloc()
			mustOK(t, err)
		}
		mustOK(t, next.Write(image(uint64(100+i))))
		mustOK(t, tail.Write(image(uint64(1000+i))))
		mustOK(t, active.Free())
		active, freeID = next, active.ID()
		done, err := arena.CommitAsync()
		mustOK(t, err)
		pending = append(pending, done)
		if i == 7 {
			stats := arena.Stats()
			if stats.StagedLSN != old.LSN()+8 || stats.CommittedLSN != old.LSN() {
				t.Fatalf("expected eight queued WAL frames: %+v", stats)
			}
			data, err := tail.Read()
			mustOK(t, err)
			if !bytes.Equal(data, image(1007)) {
				t.Fatalf("writer lost the latest staged page image: %x", data[:8])
			}
		}
		if i%40 == 0 {
			assertOld()
		}
	}
	for _, done := range pending {
		mustOK(t, <-done)
	}
	full := arena.Stats()
	if full.CommittedLSN != old.LSN()+batches || full.StagedLSN != full.CommittedLSN || full.FlushedCommits <= full.FlushBatches {
		t.Fatalf("asynchronous commits did not drain in groups: %+v", full)
	}
	mustOK(t, arena.Checkpoint())
	pinned := arena.Stats()
	if pinned.ActiveReaders != 1 || pinned.CheckpointLSN != old.LSN() || pinned.CheckpointLSN >= pinned.CommittedLSN {
		t.Fatalf("checkpoint ignored the old page snapshot: %+v", pinned)
	}
	assertOld()
	mustOK(t, old.Close())
	mustOK(t, arena.Checkpoint())
	cleared := arena.Stats()
	if cleared.CheckpointLSN != cleared.CommittedLSN || cleared.ActiveReaders != 0 || cleared.WALBytes >= pinned.WALBytes {
		t.Fatalf("checkpoint did not reclaim the backlog: %+v", cleared)
	}
	latest, err := arena.Snapshot()
	mustOK(t, err)
	defer latest.Close()
	assertPage(latest, active.ID(), 100+batches-1)
	assertPage(latest, tail.ID(), 1000+batches-1)
	_, err = latest.Page(freeID)
	expectError(t, err, dberr.ErrInvalidPage)
}

func TestOptimizationUpdateSkipsUnchangedIndexAndConstraintKeys(t *testing.T) {
	store := optimizationStore(t, filepath.Join(t.TempDir(), "optimization.db"))
	var schema *access.TableSchema
	var floatIndex *access.IndexSchema
	var zeroKey, nanKey access.RowKey
	negativeZero := datum.FloatValue(math.Copysign(0, -1))
	positiveZero := datum.FloatValue(0)
	nan := datum.FloatValue(math.NaN())
	otherNaN := datum.FloatValue(math.Float64frombits(0x7ff800000000babe))
	rowFor := func(i int, indexed datum.Value) datum.Row {
		return datum.Row{datum.IntValue(1), datum.IntValue(int64(i)), datum.IntValue(int64(i)), indexed, datum.TextValue(strings.Repeat("p", 140))}
	}
	mustOK(t, store.Batch(func(tx access.Txn) error {
		var err error
		schema, err = store.CreateTable(tx, &access.TableSchema{
			Name: "update_keys",
			Columns: []access.ColumnSchema{
				{Name: "tenant", Type: datum.TypeInt, PrimaryKey: true}, {Name: "id", Type: datum.TypeInt, PrimaryKey: true},
				{Name: "code", Type: datum.TypeInt, Unique: true}, {Name: "score", Type: datum.TypeFloat},
				{Name: "payload", Type: datum.TypeText},
			},
		})
		if err != nil {
			return err
		}
		floatIndex, err = store.CreateIndex(tx, indexSpec(schema, "update_score", true, 3))
		if err != nil {
			return err
		}
		unique := slices.IndexFunc(schema.Indexes, func(idx access.IndexSchema) bool {
			return !idx.Primary && idx.Capabilities.Unique && slices.Equal(idx.ColumnIDs, []access.ColumnID{schema.Columns[2].ID})
		})
		if unique < 0 {
			return fmt.Errorf("automatic code index missing from %+v", schema.Indexes)
		}
		if err := store.DropIndex(tx, schema.ID, schema.Indexes[unique].ID); err != nil {
			return err
		}
		zeroKey, err = store.Insert(tx, schema.ID, rowFor(0, negativeZero))
		if err != nil {
			return err
		}
		nanKey, err = store.Insert(tx, schema.ID, rowFor(1, nan))
		if err != nil {
			return err
		}
		for i := 2; i < 180; i++ {
			if _, err := store.Insert(tx, schema.ID, rowFor(i, datum.FloatValue(float64(i)))); err != nil {
				return err
			}
		}
		return nil
	}))
	mustOK(t, store.Checkpoint())
	measure := func(key access.RowKey, row datum.Row) uint64 {
		t.Helper()
		tx, err := store.Begin()
		mustOK(t, err)
		before := pageReads(store.Stats())
		err = store.Update(tx, schema.ID, key, row)
		after := pageReads(store.Stats())
		mustOK(t, store.Rollback(tx))
		mustOK(t, err)
		return after - before
	}
	plain := rowFor(0, negativeZero)
	plain[4] = datum.TextValue(strings.Repeat("q", 140))
	canonicalZero := plain.Clone()
	canonicalZero[3] = positiveZero
	changedIndex := plain.Clone()
	changedIndex[3] = datum.FloatValue(-1)
	changedUnique := plain.Clone()
	changedUnique[2] = datum.IntValue(-1)
	unchangedReads := measure(zeroKey, plain)
	if zeroReads, changedReads, constraintReads := measure(zeroKey, canonicalZero), measure(zeroKey, changedIndex), measure(zeroKey, changedUnique); zeroReads != unchangedReads || changedReads <= unchangedReads || constraintReads <= unchangedReads {
		t.Fatalf("update reads: plain=%d signed zero=%d changed index=%d changed constraint=%d", unchangedReads, zeroReads, changedReads, constraintReads)
	}
	if sameNaN, changed := measure(nanKey, rowFor(1, otherNaN)), measure(nanKey, rowFor(1, datum.FloatValue(-2))); sameNaN >= changed {
		t.Fatalf("NaN payload change read %d pages, actual key change read %d", sameNaN, changed)
	}

	mustOK(t, store.Batch(func(tx access.Txn) error {
		if err := store.Update(tx, schema.ID, zeroKey, canonicalZero); err != nil {
			return err
		}
		if err := store.Update(tx, schema.ID, nanKey, rowFor(1, otherNaN)); err != nil {
			return err
		}
		duplicateCode := canonicalZero.Clone()
		duplicateCode[2] = datum.IntValue(1)
		if err := store.Update(tx, schema.ID, zeroKey, duplicateCode); !errors.Is(err, dberr.ErrDuplicateKey) {
			return fmt.Errorf("update uncovered unique code: got %v, want %v", err, dberr.ErrDuplicateKey)
		}
		duplicateNaN := canonicalZero.Clone()
		duplicateNaN[3] = nan
		if err := store.Update(tx, schema.ID, zeroKey, duplicateNaN); !errors.Is(err, dberr.ErrDuplicateKey) {
			return fmt.Errorf("update unique NaN: got %v, want %v", err, dberr.ErrDuplicateKey)
		}
		for _, lookup := range []struct {
			value datum.Value
			key   access.RowKey
		}{
			{negativeZero, zeroKey}, {positiveZero, zeroKey}, {nan, nanKey}, {otherNaN, nanKey},
		} {
			entries, err := indexEntries(store, tx, schema.ID, floatIndex.ID, access.PointRange(lookup.value))
			if err != nil {
				return err
			}
			if len(entries) != 1 || !entries[0].RowKey.Equal(lookup.key) || !sameRow(entries[0].IndexKey, datum.Row{lookup.value}) {
				return fmt.Errorf("point lookup %v: %v", lookup.value, entries)
			}
		}
		row, ok, err := store.Get(tx, schema.ID, zeroKey)
		if err != nil {
			return err
		}
		if !ok || !sameRow(row, canonicalZero) {
			return fmt.Errorf("failed update left row %v, found %t", row, ok)
		}
		view, err := store.GetTableByID(tx, schema.ID)
		if err != nil {
			return err
		}
		rows, err := records(store, tx, schema.ID)
		if err != nil {
			return err
		}
		return assertIndexConsistency(store, tx, view, rows)
	}))
}

package e2e_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

type databaseImage []tableImage

type tableImage struct {
	schema  *access.TableSchema
	records []access.RecordEntry
	indexes map[access.IndexID][]access.IndexEntry
}

func captureDatabaseImage(t testing.TB, store access.DataAccess, tx access.Txn) databaseImage {
	t.Helper()
	schemas, err := store.ListTables(tx)
	mustOK(t, err)
	slices.SortFunc(schemas, func(a, b *access.TableSchema) int {
		return strings.Compare(a.Name, b.Name)
	})
	image := make(databaseImage, 0, len(schemas))
	for _, schema := range schemas {
		rows, err := records(store, tx, schema.ID)
		mustOK(t, err)
		slices.SortFunc(rows, func(a, b access.RecordEntry) int {
			return bytes.Compare(a.Key, b.Key)
		})
		mustOK(t, assertIndexConsistency(store, tx, schema, rows))
		table := tableImage{
			schema:  schema,
			records: rows,
			indexes: make(map[access.IndexID][]access.IndexEntry),
		}
		for _, index := range schema.Indexes {
			entries, err := indexEntries(store, tx, schema.ID, index.ID, access.UnboundedRange())
			mustOK(t, err)
			table.indexes[index.ID] = entries
		}
		image = append(image, table)
	}
	return image
}

func assertDatabaseImage(t testing.TB, got, want databaseImage) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("catalog has %d tables, want %d", len(got), len(want))
	}
	for i, expected := range want {
		actual := got[i]
		if !reflect.DeepEqual(actual.schema, expected.schema) {
			t.Fatalf("table %d metadata = %+v, want %+v", i, actual.schema, expected.schema)
		}
		if !slices.EqualFunc(actual.records, expected.records, func(a, b access.RecordEntry) bool {
			return a.Key.Equal(b.Key) && sameRow(a.Row, b.Row)
		}) {
			t.Fatalf("%s: table scan changed (got %d rows, want %d)", expected.schema.Name, len(actual.records), len(expected.records))
		}
		for _, index := range expected.schema.Indexes {
			gotEntries, wantEntries := actual.indexes[index.ID], expected.indexes[index.ID]
			if !slices.EqualFunc(gotEntries, wantEntries, func(a, b access.IndexEntry) bool {
				return a.RowKey.Equal(b.RowKey) && sameRow(a.IndexKey, b.IndexKey)
			}) {
				t.Fatalf("%s.%s: index scan changed (got %d entries, want %d)", expected.schema.Name, index.Name, len(gotEntries), len(wantEntries))
			}
		}
	}
}

func readDatabaseImage(t testing.TB, store access.DataAccess) databaseImage {
	t.Helper()
	tx, err := store.Begin()
	mustOK(t, err)
	defer func() {
		mustOK(t, store.Rollback(tx))
	}()
	return captureDatabaseImage(t, store, tx)
}

var errInsufficientFunds = errors.New("insufficient funds")
var errRollbackBankDDL = errors.New("rollback bank DDL and DML")

type bankOutcome uint8

const (
	transferCommits bankOutcome = iota
	transferOverdraws
	transferConflicts
	transferRollsBackDDL
	bankOutcomes
)

func bankRow(id, owner, balance int64) datum.Row {
	return datum.Row{datum.IntValue(id), datum.IntValue(owner), datum.IntValue(balance)}
}

func TestBankTransferInvariant(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bank.db")
	store, err := paged.CreateStore(path)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})
	keys := make([]access.RowKey, 8)
	balances := make([]int64, len(keys))
	var accounts *access.TableSchema
	mustOK(t, store.Batch(func(tx access.Txn) error {
		var err error
		accounts, err = store.CreateTable(tx, &access.TableSchema{
			Name: "accounts",
			Columns: []access.ColumnSchema{
				{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
				{Name: "owner", Type: datum.TypeInt, Unique: true},
				{Name: "balance", Type: datum.TypeInt, NotNull: true},
			},
		})
		if err != nil {
			return err
		}
		if _, err := store.CreateIndex(tx, indexSpec(accounts, "by_balance", false, 2)); err != nil {
			return err
		}
		for i := range keys {
			balances[i] = 1000
			keys[i], err = store.Insert(tx, accounts.ID, bankRow(int64(i), int64(i+100), balances[i]))
			if err != nil {
				return err
			}
		}
		accounts, err = store.GetTableByID(tx, accounts.ID)
		return err
	}))

	rng := seededRand(175)
	for step := range 48 {
		from := rng.Intn(len(keys))
		to := (from + 1 + rng.Intn(len(keys)-1)) % len(keys)
		amount := int64(1 + rng.Intn(35))
		outcome := bankOutcome(step) % bankOutcomes
		var wantErr error
		switch outcome {
		case transferOverdraws:
			amount = balances[from] + 1
			wantErr = errInsufficientFunds
		case transferConflicts:
			wantErr = dberr.ErrDuplicateKey
		case transferRollsBackDDL:
			wantErr = errRollbackBankDDL
		}
		err := store.Batch(func(tx access.Txn) error {
			return performBankTransfer(store, tx, accounts.ID, keys[from], keys[to], amount, outcome)
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("step %d, transfer %d -> %d: got %v, want %v", step, from, to, err, wantErr)
		}
		if outcome == transferCommits {
			balances[from] -= amount
			balances[to] += amount
		}
		checkBankState(t, store, accounts, keys, balances)
	}
	mustOK(t, store.Close())
	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, reopened.Close())
	})
	checkBankState(t, reopened, accounts, keys, balances)
}

func performBankTransfer(store access.DataAccess, tx access.Txn, table access.TableID, from, to access.RowKey, amount int64, outcome bankOutcome) error {
	debit, found, err := store.Get(tx, table, from)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("missing source account %x", from)
	}
	credit, found, err := store.Get(tx, table, to)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("missing destination account %x", to)
	}
	debit[2].Int -= amount
	if err := store.Update(tx, table, from, debit); err != nil {
		return err
	}
	if debit[2].Int < 0 {
		return errInsufficientFunds
	}
	credit[2].Int += amount
	if outcome == transferConflicts {
		credit[1] = debit[1]
	}
	if err := store.Update(tx, table, to, credit); err != nil {
		return err
	}
	if outcome == transferRollsBackDDL {
		column := access.ColumnSchema{Name: "note", Type: datum.TypeText, Default: new(datum.TextValue("pending"))}
		if _, err := store.AlterTable(tx, table, &access.AddColumnAction{Column: column}); err != nil {
			return err
		}
		journal, err := store.CreateTable(tx, &access.TableSchema{
			Name:    "pending_journal",
			Columns: []access.ColumnSchema{{Name: "amount", Type: datum.TypeInt}},
		})
		if err != nil {
			return err
		}
		if _, err := store.Insert(tx, journal.ID, datum.Row{datum.IntValue(amount)}); err != nil {
			return err
		}
		return errRollbackBankDDL
	}
	return nil
}

func checkBankState(t testing.TB, store access.DataAccess, accounts *access.TableSchema, keys []access.RowKey, balances []int64) {
	t.Helper()
	image := readDatabaseImage(t, store)
	if len(image) != 1 || !reflect.DeepEqual(image[0].schema, accounts) {
		t.Fatalf("bank catalog after transaction: %+v, want only %+v", image, accounts)
	}
	rows := image[0].records
	if len(rows) != len(keys) {
		t.Fatalf("account count = %d, want %d", len(rows), len(keys))
	}
	var total int64
	expected := make(map[string]datum.Row, len(keys))
	for i, key := range keys {
		expected[string(key)] = bankRow(int64(i), int64(i+100), balances[i])
	}
	for _, entry := range rows {
		want := expected[string(entry.Key)]
		if !sameRow(entry.Row, want) {
			t.Fatalf("account at %x = %+v, want %+v", entry.Key, entry.Row, want)
		}
		total += entry.Row[2].Int
	}
	if want := int64(len(keys)) * 1000; total != want {
		t.Fatalf("total balance = %d, want %d", total, want)
	}
}

func conflictRow(id, branch, token int64, note string) datum.Row {
	return datum.Row{datum.IntValue(id), datum.IntValue(branch), datum.IntValue(token), datum.TextValue(note)}
}

func TestConstraintConflictAtomicity(t *testing.T) {
	cases := []struct {
		name          string
		compositePK   bool
		indexedUnique bool
		columnUnique  bool
		collision     datum.Row
	}{
		{name: "single-primary-key", collision: conflictRow(1, 20, 300, "changed")},
		{name: "composite-primary-key", compositePK: true, collision: conflictRow(1, 10, 300, "changed")},
		{name: "unique-index", indexedUnique: true, collision: conflictRow(3, 20, 100, "changed")},
		{name: "uncovered-unique-constraint", columnUnique: true, collision: conflictRow(3, 20, 100, "changed")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "constraints.db")
			store, err := paged.CreateStore(path)
			mustOK(t, err)
			t.Cleanup(func() {
				mustOK(t, store.Close())
			})
			tx, err := store.Begin()
			mustOK(t, err)
			schema, err := store.CreateTable(tx, &access.TableSchema{
				Name: "constraints",
				Columns: []access.ColumnSchema{
					{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
					{Name: "branch", Type: datum.TypeInt, PrimaryKey: tc.compositePK},
					{Name: "token", Type: datum.TypeInt, Unique: tc.columnUnique},
					{Name: "note", Type: datum.TypeText},
				},
			})
			mustOK(t, err)
			if tc.columnUnique {
				unique := slices.IndexFunc(schema.Indexes, func(index access.IndexSchema) bool {
					return index.Capabilities.Unique && !index.Primary
				})
				if unique < 0 {
					t.Fatal("missing automatic unique index for token")
				}
				mustOK(t, store.DropIndex(tx, schema.ID, schema.Indexes[unique].ID))
			}
			_, err = store.CreateIndex(tx, indexSpec(schema, "by_note", false, 3))
			mustOK(t, err)
			_, err = store.CreateIndex(tx, indexSpec(schema, "by_branch_token", false, 1, 2))
			mustOK(t, err)
			if tc.indexedUnique {
				_, err = store.CreateIndex(tx, indexSpec(schema, "by_token", true, 2))
				mustOK(t, err)
			}
			_, err = store.Insert(tx, schema.ID, conflictRow(1, 10, 100, "first"))
			mustOK(t, err)
			secondKey, err := store.Insert(tx, schema.ID, conflictRow(2, 20, 200, "second"))
			mustOK(t, err)
			mustOK(t, store.Commit(tx))

			want := readDatabaseImage(t, store)
			tx, err = store.Begin()
			mustOK(t, err)
			_, err = store.Insert(tx, schema.ID, tc.collision)
			expectError(t, err, dberr.ErrDuplicateKey)
			assertDatabaseImage(t, captureDatabaseImage(t, store, tx), want)
			mustOK(t, store.Rollback(tx))

			tx, err = store.Begin()
			mustOK(t, err)
			expectError(t, store.Update(tx, schema.ID, secondKey, tc.collision), dberr.ErrDuplicateKey)
			assertDatabaseImage(t, captureDatabaseImage(t, store, tx), want)
			mustOK(t, store.Rollback(tx))
			mustOK(t, store.Close())
			reopened, err := paged.OpenStore(path)
			mustOK(t, err)
			t.Cleanup(func() {
				mustOK(t, reopened.Close())
			})
			assertDatabaseImage(t, readDatabaseImage(t, reopened), want)
		})
	}
}

func copyCrashFiles(t testing.TB, source, destination string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(source + suffix)
		mustOK(t, err)
		mustOK(t, os.WriteFile(destination+suffix, data, 0o600))
	}
}

const (
	crashCommitCount = 13
	crashCheckpoint  = 4
	walHeaderSize    = 40
	walFrameSize     = 36
	walPageIDSize    = 8
	walCRCSize       = 4
)

type crashWALFrame struct {
	lsn           uint64
	start, end    int
	imageMiddle   int
	freed, reused []uint64
}

type crashWAL struct {
	baseLSN uint64
	frames  []crashWALFrame
}

func readCrashWAL(t testing.TB, data []byte) crashWAL {
	t.Helper()
	if len(data) < walHeaderSize+walCRCSize || string(data[:4]) != "GWAL" {
		t.Fatal("missing WAL header")
	}
	pageSize := int(binary.BigEndian.Uint64(data[8:16]))
	wal := crashWAL{baseLSN: binary.BigEndian.Uint64(data[16:24])}
	freeCount := int(binary.BigEndian.Uint64(data[32:40]))
	for start := walHeaderSize + freeCount*walPageIDSize + walCRCSize; start < len(data); {
		if len(data)-start < walFrameSize+walCRCSize {
			t.Fatalf("missing frame header at %d", start)
		}
		prefix := data[start : start+walFrameSize]
		length := int(binary.BigEndian.Uint64(prefix[:8]))
		reused := int(binary.BigEndian.Uint32(prefix[24:28]))
		freed := int(binary.BigEndian.Uint32(prefix[28:32]))
		images := int(binary.BigEndian.Uint32(prefix[32:36]))
		if expected := walFrameSize + (reused+freed)*walPageIDSize + images*(walPageIDSize+pageSize) + walCRCSize; length != expected || length > len(data)-start {
			t.Fatalf("invalid frame length %d at %d, expected %d with %d bytes available", length, start, expected, len(data)-start)
		}
		frame := crashWALFrame{
			lsn:   binary.BigEndian.Uint64(prefix[8:16]),
			start: start,
			end:   start + length,
		}
		offset := start + walFrameSize
		for range reused {
			frame.reused = append(frame.reused, binary.BigEndian.Uint64(data[offset:offset+walPageIDSize]))
			offset += walPageIDSize
		}
		for range freed {
			frame.freed = append(frame.freed, binary.BigEndian.Uint64(data[offset:offset+walPageIDSize]))
			offset += walPageIDSize
		}
		if images > 0 {
			frame.imageMiddle = offset + walPageIDSize + pageSize/2
		}
		wal.frames = append(wal.frames, frame)
		start = frame.end
	}
	return wal
}

type crashFixture struct {
	store  *paged.Store
	ledger access.TableID
	keys   []access.RowKey
}

func crashRow(id, phase int64) datum.Row {
	return datum.Row{
		datum.IntValue(id), datum.IntValue(phase),
		datum.TextValue(fmt.Sprintf("%d/%d/", id, phase) + strings.Repeat("页", 150)),
	}
}

func (f *crashFixture) createTable(t testing.TB, name string, count int) *access.TableSchema {
	t.Helper()
	tx, err := f.store.Begin()
	mustOK(t, err)
	table, err := f.store.CreateTable(tx, &access.TableSchema{
		Name: name,
		Columns: []access.ColumnSchema{
			{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
			{Name: "phase", Type: datum.TypeInt},
			{Name: "memo", Type: datum.TypeText, NotNull: true},
		},
	})
	mustOK(t, err)
	_, err = f.store.CreateIndex(tx, indexSpec(table, name+"_phase", false, 1))
	mustOK(t, err)
	for i := range count {
		key, err := f.store.Insert(tx, table.ID, crashRow(int64(i), int64(i%4)))
		mustOK(t, err)
		if name == "ledger" {
			f.keys = append(f.keys, key)
		}
	}
	mustOK(t, f.store.Commit(tx))
	return table
}

func (f *crashFixture) mutateLedger(t testing.TB, commitNumber int) {
	t.Helper()
	tx, err := f.store.Begin()
	mustOK(t, err)
	step := int64(commitNumber)
	mustOK(t, f.store.Delete(tx, f.ledger, f.keys[commitNumber*2]))
	mustOK(t, f.store.Update(tx, f.ledger, f.keys[commitNumber*2+1], crashRow(step+100, step)))
	for offset := range 2 {
		_, err := f.store.Insert(tx, f.ledger, crashRow(step*10+int64(offset)+1000, step))
		mustOK(t, err)
	}
	if commitNumber == crashCommitCount {
		_, err := f.store.AlterTable(tx, f.ledger, &access.AddColumnAction{
			Column: access.ColumnSchema{Name: "tail_marker", Type: datum.TypeInt, Default: new(datum.IntValue(step))},
		})
		mustOK(t, err)
	}
	mustOK(t, f.store.Commit(tx))
}

func TestCrashRecoveryCommittedPrefix(t *testing.T) {
	opts := physical.Options{DisableAutoCheckpoint: true}
	path := filepath.Join(t.TempDir(), "source.db")
	store, err := paged.CreateStoreWithOptions(path, opts)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})
	initial := store.Stats()
	fixture := crashFixture{store: store}
	fixture.ledger = fixture.createTable(t, "ledger", 48).ID
	scratch := fixture.createTable(t, "scratch", 48)
	fixture.createTable(t, "anchor", 8)

	tx, err := store.Begin()
	mustOK(t, err)
	mustOK(t, store.DropTable(tx, scratch.ID))
	mustOK(t, store.Commit(tx))
	oldReader, err := store.Begin()
	mustOK(t, err)

	fixture.createTable(t, "replacement", 24)
	for commitNumber := 6; commitNumber < crashCommitCount; commitNumber++ {
		fixture.mutateLedger(t, commitNumber)
	}
	beforeTail := readDatabaseImage(t, store)
	fixture.mutateLedger(t, crashCommitCount)
	complete := readDatabaseImage(t, store)

	durable := store.Stats()
	if durable.CommittedLSN != initial.CommittedLSN+crashCommitCount || durable.CheckpointLSN != initial.CheckpointLSN {
		t.Fatalf("unexpected uncheckpointed WAL watermarks: initial=%+v durable=%+v", initial, durable)
	}
	raw, err := os.ReadFile(path + "-wal")
	mustOK(t, err)
	wal := readCrashWAL(t, raw)
	verifyCrashPageReuse(t, wal, initial.CommittedLSN+crashCheckpoint)

	t.Run("before-checkpoint", func(t *testing.T) {
		exerciseCrashFaults(t, path, durable.CheckpointLSN, durable.CommittedLSN, beforeTail, complete)
	})
	mustOK(t, store.Checkpoint())
	partial := store.Stats()
	if wantLSN := initial.CommittedLSN + crashCheckpoint; partial.CheckpointLSN != wantLSN || partial.CommittedLSN != durable.CommittedLSN {
		t.Fatalf("partial checkpoint has %+v, want checkpoint=%d committed=%d", partial, wantLSN, durable.CommittedLSN)
	}
	t.Run("after-partial-checkpoint", func(t *testing.T) {
		exerciseCrashFaults(t, path, partial.CheckpointLSN, partial.CommittedLSN, beforeTail, complete)
	})
	mustOK(t, store.Rollback(oldReader))
}

func verifyCrashPageReuse(t testing.TB, wal crashWAL, dropLSN uint64) {
	t.Helper()
	dropIndex := slices.IndexFunc(wal.frames, func(frame crashWALFrame) bool {
		return frame.lsn == dropLSN
	})
	if dropIndex < 0 || dropIndex+1 == len(wal.frames) {
		t.Fatalf("missing drop and allocation frames at LSN %d and %d", dropLSN, dropLSN+1)
	}
	released, allocated := wal.frames[dropIndex].freed, wal.frames[dropIndex+1].reused
	if !slices.ContainsFunc(allocated, func(id uint64) bool {
		return slices.Contains(released, id)
	}) {
		t.Fatalf("scratch pages released=%v reused=%v have no overlap", released, allocated)
	}
}

type crashFault struct {
	name      string
	losesTail bool
	mutate    func([]byte, crashWALFrame) []byte
}

func exerciseCrashFaults(t *testing.T, source string, baseLSN, lastLSN uint64, beforeTail, complete databaseImage) {
	t.Helper()
	faults := []crashFault{
		{name: "intact"},
		{
			name:      "torn-length",
			losesTail: true,
			mutate: func(data []byte, tail crashWALFrame) []byte {
				return data[:tail.start+walPageIDSize/2]
			},
		},
		{
			name:      "torn-page-image",
			losesTail: true,
			mutate: func(data []byte, tail crashWALFrame) []byte {
				return data[:tail.imageMiddle]
			},
		},
		{
			name:      "torn-crc",
			losesTail: true,
			mutate: func(data []byte, tail crashWALFrame) []byte {
				return data[:tail.end-walCRCSize/2]
			},
		},
		{
			name: "appended-garbage",
			mutate: func(data []byte, _ crashWALFrame) []byte {
				rng := seededRand(991)
				for range 73 {
					data = append(data, byte(rng.Intn(256)))
				}
				return data
			},
		},
		{
			name:      "flipped-crc",
			losesTail: true,
			mutate: func(data []byte, tail crashWALFrame) []byte {
				data[tail.end-3] ^= 0x24
				data[tail.end-1] ^= 0x81
				return data
			},
		},
	}
	for _, fault := range faults {
		t.Run(fault.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "recovered.db")
			copyCrashFiles(t, source, path)
			raw, err := os.ReadFile(path + "-wal")
			mustOK(t, err)
			wal := readCrashWAL(t, raw)
			if wal.baseLSN != baseLSN || len(wal.frames) == 0 {
				t.Fatalf("WAL baseline=%d frames=%d, want baseline=%d and pending frames", wal.baseLSN, len(wal.frames), baseLSN)
			}
			tail := wal.frames[len(wal.frames)-1]
			if tail.lsn != lastLSN || tail.imageMiddle == 0 || tail.end != len(raw) {
				t.Fatalf("unexpected WAL tail: %+v, file size=%d, committed LSN=%d", tail, len(raw), lastLSN)
			}
			if fault.mutate != nil {
				mustOK(t, os.WriteFile(path+"-wal", fault.mutate(raw, tail), 0o600))
			}
			if fault.losesTail {
				verifyRecoveredStore(t, path, lastLSN-1, beforeTail)
			} else {
				verifyRecoveredStore(t, path, lastLSN, complete)
			}
		})
	}
}

func verifyRecoveredStore(t testing.TB, path string, recoveredLSN uint64, want databaseImage) {
	t.Helper()
	store, err := paged.OpenStore(path)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})
	if got := store.Stats().CommittedLSN; got != recoveredLSN {
		t.Fatalf("recovered LSN = %d, want %d", got, recoveredLSN)
	}
	assertDatabaseImage(t, readDatabaseImage(t, store), want)

	tx, err := store.Begin()
	mustOK(t, err)
	table, err := store.GetTableByName(tx, "ledger")
	mustOK(t, err)
	next := crashRow(9000, 9000)
	if len(table.Columns) == 4 {
		next = append(next, datum.IntValue(9000))
	}
	key, err := store.Insert(tx, table.ID, next)
	mustOK(t, err)
	mustOK(t, store.Commit(tx))
	continued := readDatabaseImage(t, store)
	ledger := continued[slices.IndexFunc(continued, func(image tableImage) bool {
		return image.schema.ID == table.ID
	})]
	if !slices.ContainsFunc(ledger.records, func(entry access.RecordEntry) bool {
		return entry.Key.Equal(key) && sameRow(entry.Row, next)
	}) {
		t.Fatalf("recovered store lost continued write at row key %x", key)
	}
	mustOK(t, store.Checkpoint())
	if stats := store.Stats(); stats.CheckpointLSN != recoveredLSN+1 || stats.CommittedLSN != stats.CheckpointLSN {
		t.Fatalf("continued write checkpoint=%d committed=%d, want %d", stats.CheckpointLSN, stats.CommittedLSN, recoveredLSN+1)
	}
	mustOK(t, store.Close())

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, reopened.Close())
	})
	assertDatabaseImage(t, readDatabaseImage(t, reopened), continued)
}

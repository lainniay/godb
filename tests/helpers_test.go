package e2e_test

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
)

var godbBinary string

func TestMain(m *testing.M) {
	os.Exit(runSuite(m))
}

func runSuite(m *testing.M) (status int) {
	dir, err := os.MkdirTemp("", "godb-e2e-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
		}
	}()
	godbBinary = filepath.Join(dir, "godb")
	build := exec.Command("go", "build", "-o", godbBinary, "../cmd/godb")
	if output, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build godb: %v\n%s", err, output)
		return 1
	}
	return m.Run()
}

func seededRand(seed int64) *rand.Rand {
	return rand.New(rand.NewSource(seed))
}

func mustOK(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expectError(t testing.TB, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

func sameValue(a, b datum.Value) bool {
	if a.Type != b.Type {
		return false
	}
	switch a.Type {
	case datum.TypeNull:
		return true
	case datum.TypeInt:
		return a.Int == b.Int
	case datum.TypeFloat:
		return a.Float == b.Float || math.IsNaN(a.Float) && math.IsNaN(b.Float)
	case datum.TypeText:
		return a.Text == b.Text
	case datum.TypeBool:
		return a.Bool == b.Bool
	default:
		return false
	}
}

func sameRow(a, b datum.Row) bool {
	return slices.EqualFunc(a, b, sameValue)
}

func indexSpec(table *access.TableSchema, name string, unique bool, columns ...int) *access.IndexSchema {
	ids := make([]access.ColumnID, len(columns))
	for i, pos := range columns {
		ids[i] = table.Columns[pos].ID
	}
	return &access.IndexSchema{
		Name: name, TableID: table.ID, ColumnIDs: ids,
		Capabilities: access.IndexCapabilities{EqualityLookup: true, RangeScan: true, OrderedScan: true, Unique: unique},
	}
}

type scanIterator[T any] interface {
	Next() (T, bool, error)
	Close() error
}

func collect[T any](it scanIterator[T]) (entries []T, err error) {
	defer func() {
		err = errors.Join(err, it.Close())
	}()
	for {
		entry, ok, err := it.Next()
		if err != nil || !ok {
			return entries, err
		}
		entries = append(entries, entry)
	}
}

func records(store access.DataAccess, tx access.Txn, id access.TableID) ([]access.RecordEntry, error) {
	it, err := store.Scan(tx, id)
	if err != nil {
		return nil, err
	}
	return collect(it)
}

func indexEntries(store access.DataAccess, tx access.Txn, id access.TableID, indexID access.IndexID, bounds access.KeyRange) ([]access.IndexEntry, error) {
	it, err := store.IndexScan(tx, id, indexID, bounds)
	if err != nil {
		return nil, err
	}
	return collect(it)
}

func assertIndexConsistency(store access.DataAccess, tx access.Txn, schema *access.TableSchema, rows []access.RecordEntry) error {
	byKey := make(map[string]datum.Row, len(rows))
	for _, row := range rows {
		if _, exists := byKey[string(row.Key)]; exists {
			return fmt.Errorf("table %s repeats row key %x", schema.Name, row.Key)
		}
		byKey[string(row.Key)] = row.Row
	}
	columnPos := make(map[access.ColumnID]int, len(schema.Columns))
	for i, col := range schema.Columns {
		columnPos[col.ID] = i
	}
	for _, index := range schema.Indexes {
		entries, err := indexEntries(store, tx, schema.ID, index.ID, access.UnboundedRange())
		if err != nil {
			return fmt.Errorf("index %s: %w", index.Name, err)
		}
		if len(entries) != len(rows) {
			return fmt.Errorf("index %s has %d entries for %d rows", index.Name, len(entries), len(rows))
		}
		seen := make(map[string]struct{}, len(rows))
		for _, entry := range entries {
			key := string(entry.RowKey)
			row, ok := byKey[key]
			_, duplicate := seen[key]
			if !ok || duplicate {
				return fmt.Errorf("index %s has dangling or duplicate row key %x", index.Name, entry.RowKey)
			}
			seen[key] = struct{}{}
			want := make(datum.Row, len(index.ColumnIDs))
			for i, id := range index.ColumnIDs {
				want[i] = row[columnPos[id]]
			}
			if !sameRow(entry.IndexKey, want) {
				return fmt.Errorf("index %s row %x: key %v, want %v", index.Name, entry.RowKey, entry.IndexKey, want)
			}
		}
	}
	return nil
}

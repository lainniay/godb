package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

func newTestBTree(t *testing.T) (string, *physical.Arena, *btree.BTree) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "codec.db")
	arena, err := physical.Create(path, btree.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = arena.Close()
	})
	tree, err := btree.CreateBTree(arena)
	if err != nil {
		t.Fatal(err)
	}
	return path, arena, tree
}

func rowTestSchema(types ...datum.DataType) access.TableSchema {
	schema := access.TableSchema{
		Columns: make([]access.ColumnSchema, len(types)),
	}
	for i, typ := range types {
		schema.Columns[i].Type = typ
	}
	return schema
}

func TestRowBinaryLayout(t *testing.T) {
	schema := rowTestSchema(datum.TypeText, datum.TypeInt, datum.TypeFloat, datum.TypeText,
		datum.TypeBool, datum.TypeBool, datum.TypeText, datum.TypeInt, datum.TypeBool)
	row := datum.Row{
		datum.NullValue(), datum.IntValue(-2), datum.FloatValue(math.Copysign(0, -1)),
		datum.TextValue("表\x00"), datum.BoolValue(true), datum.BoolValue(false),
		datum.TextValue(""), datum.NullValue(), datum.NullValue(),
	}
	want := []byte{
		0x81, 0x01,
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe,
		0x80, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 4, 0xe8, 0xa1, 0xa8, 0,
		1, 0, 0, 0, 0, 0,
	}
	data, err := EncodeRow(schema, row)
	if err != nil || !bytes.Equal(data, want) {
		t.Fatalf("encoded %x, want %x, error %v", data, want, err)
	}
	got, err := DecodeRow(schema, want)
	if err != nil || !slices.Equal(got, row) || !math.Signbit(got[2].Float) {
		t.Fatalf("decoded %#v, error %v", got, err)
	}
	for end := range len(want) {
		if _, err := DecodeRow(schema, want[:end]); err == nil {
			t.Fatalf("accepted row truncated at %d", end)
		}
	}
	for _, cols := range []int{0, 7, 8, 9} {
		types := slices.Repeat([]datum.DataType{datum.TypeText}, cols)
		schema := rowTestSchema(types...)
		nulls := make(datum.Row, cols)
		data, err := EncodeRow(schema, nulls)
		if err != nil || len(data) != (cols+7)/8 {
			t.Fatalf("%d NULLs encoded as %x, error %v", cols, data, err)
		}
		got, err := DecodeRow(schema, data)
		if err != nil || !slices.Equal(got, nulls) {
			t.Fatalf("%d NULLs decoded as %#v, error %v", cols, got, err)
		}
	}
}

func TestRowCodecRejectsInvalidValues(t *testing.T) {
	schema := rowTestSchema(datum.TypeInt)
	if _, err := EncodeRow(schema, nil); !errors.Is(err, dberr.ErrSchemaMismatch) {
		t.Fatalf("wrong width: %v", err)
	}
	if _, err := EncodeRow(schema, datum.Row{datum.BoolValue(false)}); !errors.Is(err, dberr.ErrTypeMismatch) {
		t.Fatalf("wrong type: %v", err)
	}
	for _, constraint := range []access.ColumnSchema{
		{
			Type:    datum.TypeInt,
			NotNull: true,
		},
		{
			Type:       datum.TypeInt,
			PrimaryKey: true,
		},
	} {
		schema.Columns[0] = constraint
		if _, err := EncodeRow(schema, datum.Row{datum.NullValue()}); !errors.Is(err, dberr.ErrNotNullViolation) {
			t.Fatalf("encoded NULL for %+v: %v", constraint, err)
		}
		if _, err := DecodeRow(schema, []byte{1}); !errors.Is(err, dberr.ErrNotNullViolation) {
			t.Fatalf("decoded NULL for %+v: %v", constraint, err)
		}
	}
	for _, data := range [][]byte{{2, 0}, {0, 2}, {1, 0}} {
		if _, err := DecodeRow(rowTestSchema(datum.TypeBool), data); err == nil {
			t.Fatalf("accepted corrupt BOOL row %x", data)
		}
	}
	if _, err := DecodeRow(rowTestSchema(datum.TypeText), []byte{0, 0xff, 0xff, 0xff, 0xff}); err == nil {
		t.Fatal("accepted oversized TEXT length")
	}
}

func TestRowCodecBTreeReopen(t *testing.T) {
	path, arena, tree := newTestBTree(t)
	root := tree.RootPageID()
	key := testTreeKey(1)
	schema := rowTestSchema(datum.TypeFloat, datum.TypeInt, datum.TypeText)
	const nanBits = 0x7ff8000000004321
	row := datum.Row{datum.FloatValue(math.Float64frombits(nanBits)), datum.IntValue(math.MinInt64), datum.NullValue()}
	data, err := EncodeRow(schema, row)
	if err != nil {
		t.Fatal(err)
	}
	if err := tree.Add(key, data); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := physical.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	tree, err = btree.OpenBTree(reopened, root)
	if err != nil {
		t.Fatal(err)
	}
	data, found, err := tree.Find(key)
	if err != nil || !found {
		t.Fatalf("Find: found %v, error %v", found, err)
	}
	got, err := DecodeRow(schema, data)
	if err != nil || len(got) != len(row) || got[0].Type != datum.TypeFloat ||
		math.Float64bits(got[0].Float) != nanBits || !slices.Equal(got[1:], row[1:]) {
		t.Fatalf("decoded %#v, error %v", got, err)
	}
}

func TestSchemaCodecPersistence(t *testing.T) {
	const tableID = math.MaxUint64 - 1
	want := access.TableSchema{
		ID:      tableID,
		Name:    "观测记录",
		Version: math.MaxUint64,
		Columns: []access.ColumnSchema{
			{
				ID:         math.MaxUint32,
				Name:       "id",
				Type:       datum.TypeInt,
				NotNull:    true,
				PrimaryKey: true,
				Unique:     true,
			},
			{
				ID:      7,
				Name:    "name",
				Type:    datum.TypeText,
				Default: new(datum.NullValue()),
			},
			{
				ID:      9,
				Name:    "enabled",
				Type:    datum.TypeBool,
				Default: new(datum.BoolValue(false)),
			},
			{
				ID:      4,
				Name:    "ratio",
				Type:    datum.TypeFloat,
				Default: new(datum.FloatValue(-1.25)),
			},
			{
				ID:      18,
				Name:    "message",
				Type:    datum.TypeText,
				Default: new(datum.TextValue("文本\x00")),
			},
			{
				ID:      16,
				Name:    "count",
				Type:    datum.TypeInt,
				Default: new(datum.IntValue(math.MinInt64)),
			},
		},
		Indexes: []access.IndexSchema{
			{
				ID:        math.MaxUint64,
				TableID:   tableID,
				Name:      "主键",
				ColumnIDs: []access.ColumnID{math.MaxUint32},
				Primary:   true,
				Capabilities: access.IndexCapabilities{
					EqualityLookup: true,
					Unique:         true,
				},
			},
			{
				ID:        42,
				TableID:   tableID,
				Name:      "复合索引",
				ColumnIDs: []access.ColumnID{18, 7, 16},
				Capabilities: access.IndexCapabilities{
					RangeScan:   true,
					OrderedScan: true,
				},
			},
		},
	}
	for _, column := range want.Columns {
		checkSchemaCodec(t, column, EncodeColumnSchema, DecodeColumnSchema)
	}
	for _, index := range want.Indexes {
		checkSchemaCodec(t, index, EncodeIndexSchema, DecodeIndexSchema)
	}
	data := checkSchemaCodec(t, want, EncodeTableSchema, DecodeTableSchema)
	path, arena, tree := newTestBTree(t)
	root := tree.RootPageID()
	var key btree.TreeKey
	binary.BigEndian.PutUint64(key[:], uint64(want.ID))
	if err := tree.Add(key, data); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := physical.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	tree, err = btree.OpenBTree(reopened, root)
	if err != nil {
		t.Fatal(err)
	}
	data, found, err := tree.Find(key)
	if !found || err != nil {
		t.Fatalf("Find schema: found=%v, err=%v", found, err)
	}
	got, err := DecodeTableSchema(data)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("reopened schema = %#v, want %#v, err=%v", got, want, err)
	}
}

func checkSchemaCodec[T any](t *testing.T, want T, encode func(T) ([]byte, error), decode func([]byte) (T, error)) []byte {
	t.Helper()
	data, err := encode(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decode(data)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded %T = %#v, want %#v, err=%v", want, got, want, err)
	}
	for n := range len(data) {
		if _, err := decode(data[:n]); err == nil {
			t.Fatalf("%T accepted %d of %d bytes", want, n, len(data))
		}
	}
	if _, err := decode(append(bytes.Clone(data), 0)); err == nil {
		t.Fatalf("%T accepted trailing byte", want)
	}
	return data
}

func TestColumnSchemaLayout(t *testing.T) {
	column := access.ColumnSchema{
		ID:      0x12345678,
		Name:    "例",
		Type:    datum.TypeBool,
		NotNull: true,
		Unique:  true,
		Default: new(datum.BoolValue(true)),
	}
	want := []byte("\x12\x34\x56\x78\x00\x00\x00\x03例\x04\x0d\x04\x01")
	got, err := EncodeColumnSchema(column)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("encoded column = %x, want %x, err=%v", got, want, err)
	}
}

func TestSchemaCodecRejectsCorruption(t *testing.T) {
	table := make([]byte, 28)
	column := []byte{0, 0, 0, 1, 0, 0, 0, 0, byte(datum.TypeBool), 8, byte(datum.TypeBool), 1}
	index := make([]byte, 25)
	badCount := []byte{0xff, 0xff, 0xff, 0xff}
	rejectSchemaField(t, DecodeTableSchema, table, 16, badCount)
	rejectSchemaField(t, DecodeTableSchema, table, 20, badCount)
	rejectSchemaField(t, DecodeTableSchema, table, 24, badCount)
	rejectSchemaField(t, DecodeColumnSchema, column, 4, badCount)
	rejectSchemaField(t, DecodeColumnSchema, column, 8, []byte{0xff})
	rejectSchemaField(t, DecodeColumnSchema, column, 9, []byte{0x88})
	rejectSchemaField(t, DecodeColumnSchema, column, 10, []byte{0xff})
	rejectSchemaField(t, DecodeColumnSchema, column, 11, []byte{2})
	rejectSchemaField(t, DecodeIndexSchema, index, 16, badCount)
	rejectSchemaField(t, DecodeIndexSchema, index, 20, []byte{0x80})
	rejectSchemaField(t, DecodeIndexSchema, index, 21, badCount)
}

func TestSchemaCodecRejectsInvalidColumnTypes(t *testing.T) {
	for _, column := range []access.ColumnSchema{
		{
			Type: datum.TypeNull,
		},
		{
			Type:    datum.TypeText,
			Default: new(datum.IntValue(3)),
		},
	} {
		if _, err := EncodeColumnSchema(column); !errors.Is(err, dberr.ErrTypeMismatch) {
			t.Fatalf("encoding invalid column %#v: %v", column, err)
		}
	}
}

func rejectSchemaField[T any](t *testing.T, decode func([]byte) (T, error), src []byte, offset int, replacement []byte) {
	t.Helper()
	data := bytes.Clone(src)
	copy(data[offset:], replacement)
	if decoded, err := decode(data); err == nil {
		t.Fatalf("%T accepted invalid field at byte %d: %x", decoded, offset, replacement)
	}
}

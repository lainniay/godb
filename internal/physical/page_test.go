package physical

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/lainniay/godb/internal/dberr"
)

func readPage(t *testing.T, page Page, want string) []byte {
	t.Helper()
	got, err := page.Read()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("page %d: got %q, want %q", page.ID(), got, want)
	}
	return got
}

func TestPageAllocationAndWrites(t *testing.T) {
	arena, err := Create(filepath.Join(t.TempDir(), "pages.db"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	first, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	second, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if first.ID() != 0 || second.ID() != 1 {
		t.Fatalf("first two page IDs: got %d and %d", first.ID(), second.ID())
	}
	readPage(t, first, "\x00\x00\x00\x00")
	readPage(t, second, "\x00\x00\x00\x00")

	if err := first.Write([]byte("abcd")); err != nil {
		t.Fatal(err)
	}
	if err := second.Write([]byte("wxyz")); err != nil {
		t.Fatal(err)
	}
	input := []byte("hi")
	if err := first.Write(input); err != nil {
		t.Fatal(err)
	}
	input[0] = 'x'
	snapshot := readPage(t, first, "hi\x00\x00")
	snapshot[0] = 'y'
	if err := first.Write([]byte("12345")); err == nil {
		t.Fatal("oversized write succeeded")
	}
	readPage(t, first, "hi\x00\x00")
	readPage(t, second, "wxyz")

	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := arena.Alloc(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Error("allocation after close succeeded")
	}
	if _, err := first.Read(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Error("read after close succeeded")
	}
	if err := second.Write(nil); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Error("write after close succeeded")
	}
}

func TestExistingPagesAndUncommittedChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "existing.db")
	header := encodeHeader(4, 0)
	original := append(header[:], "leftlast"...)
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	arena, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	last, err := arena.Page(1)
	if err != nil {
		t.Fatal(err)
	}
	readPage(t, last, "last")
	if err := last.Write([]byte("edit")); err != nil {
		t.Fatal(err)
	}
	readPage(t, last, "edit")
	next, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if next.ID() != 2 {
		t.Fatalf("next page ID = %d, want 2", next.ID())
	}
	readPage(t, next, "\x00\x00\x00\x00")
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, original) {
		t.Fatalf("closing with uncommitted changes altered file: got %x, want %x", got, original)
	}
}

func TestOpenRejectsPartialPage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "partial.db")
	header := encodeHeader(4, 0)
	if err := os.WriteFile(path, append(header[:], 1), 0o600); err != nil {
		t.Fatal(err)
	}
	if arena, err := Open(path); err == nil {
		arena.Close()
		t.Fatal("opened database with a partial page")
	}
}

func TestZeroPage(t *testing.T) {
	var page Page
	checkDiscardedPage(t, page)
}

func TestPageReferenceAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tree.db")
	arena, err := Create(path, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	parent := allocPage(t, arena)
	child := allocPage(t, arena)
	if err := parent.Write(binary.BigEndian.AppendUint64(nil, uint64(child.ID()))); err != nil {
		t.Fatal(err)
	}
	if err := child.Write([]byte("leafdata")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	root, err := reopened.Page(0)
	if err != nil {
		t.Fatal(err)
	}
	data, err := root.Read()
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := reopened.Page(PageID(binary.BigEndian.Uint64(data)))
	if err != nil {
		t.Fatal(err)
	}
	readPage(t, leaf, "leafdata")
}

func TestPageLookupAcrossRollback(t *testing.T) {
	arena, err := Create(filepath.Join(t.TempDir(), "pages.db"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	first := allocPage(t, arena)
	if err := first.Write([]byte("keep")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}

	second := allocPage(t, arena)
	existing, err := arena.Page(first.ID())
	if err != nil {
		t.Fatal(err)
	}
	pending, err := arena.Page(second.ID())
	if err != nil {
		t.Fatal(err)
	}
	if err := pending.Write([]byte("temp")); err != nil {
		t.Fatal(err)
	}
	readPage(t, second, "temp")
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	readPage(t, existing, "keep")
	if _, err := arena.Page(second.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("lookup after rollback: got %v, want invalid page", err)
	}

	reused := allocPage(t, arena)
	if reused.ID() != second.ID() {
		t.Fatalf("replacement ID = %d, want %d", reused.ID(), second.ID())
	}
	checkDiscardedPage(t, pending)
	lookup, err := arena.Page(reused.ID())
	if err != nil {
		t.Fatal(err)
	}
	readPage(t, lookup, "\x00\x00\x00\x00")
}

func TestPageLookupBoundsAndClose(t *testing.T) {
	arena, err := Create(filepath.Join(t.TempDir(), "pages.db"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	allocPage(t, arena)
	for _, id := range []PageID{1, math.MaxUint64} {
		if _, err := arena.Page(id); !errors.Is(err, dberr.ErrInvalidPage) {
			t.Fatalf("lookup of %d: got %v, want invalid page", id, err)
		}
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := arena.Page(0); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("lookup after close: got %v, want closed", err)
	}
}

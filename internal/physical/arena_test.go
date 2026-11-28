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

func TestArenaReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	const pageSize = 8192
	arena, err := Create(path, pageSize)
	if err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	wantHeader := []byte("GODB\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x20\x00\x00\x00\x00\x00\x00\x00\x00\x00")
	if !bytes.Equal(contents, wantHeader) {
		t.Fatalf("unexpected file header, want %x", wantHeader)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.PageSize() != pageSize {
		t.Errorf("reopened page size = %d, want %d", reopened.PageSize(), pageSize)
	}
}

func TestCreatePreservesExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "existing.db")
	want := []byte("existing database contents")
	if err := os.WriteFile(path, want, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(path, 4096); !errors.Is(err, os.ErrExist) {
		t.Fatalf("Create error = %v, want file already exists", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("existing file changed: got %q, want %q", got, want)
	}
}

func TestCreateRejectsInvalidPageSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "invalid.db")
	for _, size := range []uint64{0, math.MaxInt + 1} {
		if _, err := Create(path, size); !errors.Is(err, os.ErrInvalid) {
			t.Fatalf("Create with page size %d: got %v, want invalid argument", size, err)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stat after invalid page size %d: got %v, want missing file", size, err)
		}
	}
}

func TestOpenMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	if _, err := Open(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open error = %v, want missing file", err)
	}
}

func TestOpenRejectsInvalidHeader(t *testing.T) {
	const zeroCount = "\x00\x00\x00\x00\x00\x00\x00\x00"
	tests := map[string]string{
		"truncated": "GODB\x00\x00\x00\x01",
		"magic":     "XXXX\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x10\x00" + zeroCount,
		"version 2": "GODB\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x10\x00" + zeroCount,
		"version 3": "GODB\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x10\x00" + zeroCount,
		"zero size": "GODB\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00" + zeroCount,
		"oversized": "GODB\x00\x00\x00\x01\xff\xff\xff\xff\xff\xff\xff\xff" + zeroCount,
	}
	for name, header := range tests {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "invalid.db")
			if err := os.WriteFile(path, []byte(header), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(path); err == nil {
				t.Fatal("Open accepted invalid header")
			}
		})
	}
}

func TestArenaFreeRollbackAndReuse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "free.db")
	arena, err := Create(path, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	first, middle, last := allocPage(t, arena), allocPage(t, arena), allocPage(t, arena)
	if err := middle.Write([]byte("orig")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := middle.Free(); err != nil {
		t.Fatal(err)
	}
	checkDiscardedPage(t, middle)
	if _, err := arena.Page(middle.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("lookup after free: %v", err)
	}
	if err := middle.Free(); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("double free: %v", err)
	}
	reused := allocPage(t, arena)
	if reused.ID() != middle.ID() {
		t.Fatalf("reused %d, want %d", reused.ID(), middle.ID())
	}
	checkDiscardedPage(t, middle)
	readPage(t, reused, "\x00\x00\x00\x00")
	if err := reused.Write([]byte("temp")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	readPage(t, middle, "orig")
	checkDiscardedPage(t, reused)

	if err := middle.Free(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	checkDiscardedPage(t, middle)
	if err := last.Free(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	readPage(t, last, "\x00\x00\x00\x00")
	if _, err := arena.Page(middle.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("rollback lost committed free slot: %v", err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Free(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("free after close: %v", err)
	}
	arena, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	if _, err := arena.Page(middle.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("lookup after reopen: %v", err)
	}
	if p := allocPage(t, arena); p.ID() != middle.ID() {
		t.Fatalf("reopen allocated %d, want %d", p.ID(), middle.ID())
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	last, err = arena.Page(last.ID())
	if err != nil {
		t.Fatal(err)
	}
	if err := last.Free(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() != headerSize+4 {
		t.Fatalf("expected one remaining page: %v, %v", info, err)
	}
	checkCommittedPages(t, path, "\x00\x00\x00\x00")
}

func TestArenaFreeListSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.db")
	arena, err := Create(path, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	first, second := allocPage(t, arena), allocPage(t, arena)
	if err := first.Write([]byte("old1")); err != nil {
		t.Fatal(err)
	}
	if err := second.Write([]byte("old2")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := first.Free(); err != nil {
		t.Fatal(err)
	}
	if err := second.Write([]byte("new2")); err != nil {
		t.Fatal(err)
	}
	snapshot, err := os.CreateTemp(dir, "staged-*")
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if err := arena.writeSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, path, "old1", "old2")
	staged, err := Open(snapshot.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Close()
	if _, err := staged.Page(first.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("snapshot has released page: %v", err)
	}
	p, err := staged.Page(second.ID())
	if err != nil {
		t.Fatal(err)
	}
	readPage(t, p, "new2")
	replacement := allocPage(t, staged)
	if replacement.ID() != first.ID() {
		t.Fatal("did not reuse committed hole")
	}
	readPage(t, replacement, "\x00\x00\x00\x00")
	if err := replacement.Write([]byte("new1")); err != nil {
		t.Fatal(err)
	}
	if err := staged.Commit(); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, snapshot.Name(), "new1", "new2")
}

func TestArenaFreeListLayout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "layout.db")
	arena, err := Create(path, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	first, second, last := allocPage(t, arena), allocPage(t, arena), allocPage(t, arena)
	if err := last.Write([]byte("last")); err != nil {
		t.Fatal(err)
	}
	if err := second.Free(); err != nil {
		t.Fatal(err)
	}
	if err := first.Free(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := binary.BigEndian.AppendUint32([]byte("GODB"), 1)
	want = binary.BigEndian.AppendUint64(want, 4)
	want = binary.BigEndian.AppendUint64(want, 2)
	want = append(want, make([]byte, 8)...)
	want = append(want, "last"...)
	want = binary.BigEndian.AppendUint64(want, 0)
	want = binary.BigEndian.AppendUint64(want, 1)
	if !bytes.Equal(got, want) {
		t.Fatalf("arena layout: got %x, want %x", got, want)
	}
}

func TestOpenRejectsCorruptFreeList(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count uint64
		ids   []uint64
	}{
		{
			name: "exceeds file length", count: math.MaxUint64,
		},
		{
			name: "exceeds page count", count: 3, ids: []uint64{0, 1, 2},
		},
		{
			name: "duplicate", count: 2, ids: []uint64{0, 0},
		},
		{
			name: "invalid page", count: 1, ids: []uint64{2},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := encodeHeader(4, tc.count)
			data := append(header[:], "leftrght"...)
			for _, val := range tc.ids {
				data = binary.BigEndian.AppendUint64(data, val)
			}
			path := filepath.Join(t.TempDir(), "corrupt.db")
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			if a, err := Open(path); err == nil {
				a.Close()
				t.Fatal("accepted corrupt arena free list")
			}
		})
	}
}

func TestArenaCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	arena, err := Create(path, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()

	var pages []Page
	for _, content := range []string{"left", "keep"} {
		page, err := arena.Alloc()
		if err != nil {
			t.Fatal(err)
		}
		if err := page.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
		pages = append(pages, page)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	readPage(t, pages[0], "left")

	if err := pages[0].Write([]byte("up")); err != nil {
		t.Fatal(err)
	}
	if _, err := arena.Alloc(); err != nil {
		t.Fatal(err)
	}
	last, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if err := last.Write([]byte("last")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatalf("empty commit: %v", err)
	}
	if err := pages[0].Write([]byte("drop")); err != nil {
		t.Fatal(err)
	}
	if _, err := arena.Alloc(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("commit after close: got %v, want closed", err)
	}

	checkCommittedPages(t, path, "up\x00\x00", "keep", "\x00\x00\x00\x00", "last")
}

func TestOpenAfterInterruptedSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.db")
	header := encodeHeader(4, 0)
	if err := os.WriteFile(path, append(header[:], "leftlast"...), 0o600); err != nil {
		t.Fatal(err)
	}
	arena, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	for id, content := range []string{"new1", "new2"} {
		page, err := arena.Page(PageID(id))
		if err != nil {
			t.Fatal(err)
		}
		if err := page.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := arena.Alloc(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := os.CreateTemp(dir, "snapshot-*")
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if err := arena.writeSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, snapshot.Name(), "new1", "new2", "\x00\x00\x00\x00")
	checkCommittedPages(t, path, "left", "last")
}

func TestArenaCommitRetry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.db")
	header := encodeHeader(4, 0)
	if err := os.WriteFile(path, append(header[:], "old1old2"...), 0o600); err != nil {
		t.Fatal(err)
	}
	arena, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	for id, content := range []string{"new1", "new2"} {
		page, err := arena.Page(PageID(id))
		if err != nil {
			t.Fatal(err)
		}
		if err := page.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	moved := filepath.Join(dir, "moved.db")
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err == nil || errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("commit with missing target: got %v, want a definite failure", err)
	}
	checkCommittedPages(t, moved, "old1", "old2")
	if err := os.Rename(moved, path); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatalf("retry after restoring target: %v", err)
	}
	checkCommittedPages(t, path, "new1", "new2")
}

func checkCommittedPages(t *testing.T, path string, want ...string) {
	t.Helper()
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.pageCount != uint64(len(want)) {
		t.Fatalf("%s: page count = %d, want %d", path, reopened.pageCount, len(want))
	}
	for id, content := range want {
		page, err := reopened.Page(PageID(id))
		if err != nil {
			t.Fatal(err)
		}
		readPage(t, page, content)
	}
}

func TestArenaRollback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	arena, err := Create(path, 4)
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
	if err := first.Write([]byte("edit")); err != nil {
		t.Fatal(err)
	}
	discarded := allocPage(t, arena)
	discardedCopy := discarded
	if err := discarded.Write([]byte("drop")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	readPage(t, first, "keep")
	checkDiscardedPage(t, discarded)

	reused := allocPage(t, arena)
	if reused.ID() != discarded.ID() {
		t.Fatalf("reallocated page ID = %d, want %d", reused.ID(), discarded.ID())
	}
	checkDiscardedPage(t, discardedCopy)
	readPage(t, reused, "\x00\x00\x00\x00")
	if err := reused.Write([]byte("next")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	checkDiscardedPage(t, discarded)
	if err := reused.Write(nil); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	readPage(t, first, "keep")
	readPage(t, reused, "next")
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("rollback after close: got %v, want closed", err)
	}
	checkCommittedPages(t, path, "keep", "next")
}

func TestArenaRollbackAfterOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "existing.db")
	header := encodeHeader(4, 0)
	if err := os.WriteFile(path, append(header[:], "orig"...), 0o600); err != nil {
		t.Fatal(err)
	}
	arena, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	allocPage(t, arena)
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatalf("empty rollback: %v", err)
	}
	next := allocPage(t, arena)
	if next.ID() != 1 {
		t.Fatalf("allocated page ID = %d, want 1", next.ID())
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, path, "orig", "\x00\x00\x00\x00")
}

func allocPage(t *testing.T, arena *Arena) Page {
	t.Helper()
	page, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	return page
}

func checkDiscardedPage(t *testing.T, page Page) {
	t.Helper()
	if _, err := page.Read(); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatal("read succeeded on rolled-back allocation")
	}
	if err := page.Free(); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("free on discarded page: %v", err)
	}
	if err := page.Write([]byte("oops")); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatal("write succeeded on rolled-back allocation")
	}
}

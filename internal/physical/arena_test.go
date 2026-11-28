package physical

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

func TestArenaOwnsWALPathExclusively(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	a, err := Create(path, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if another, err := Open(path); err == nil {
		another.Close()
		t.Fatal("opened a second Arena for the same file")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(filepath.Dir(path), "alias.db")
	if err := os.Link(path, alias); err != nil {
		t.Fatal(err)
	}
	if another, err := Open(alias); !errors.Is(err, os.ErrInvalid) {
		if another != nil {
			another.Close()
		}
		t.Fatalf("opened hard-link alias without its WAL: %v", err)
	}
}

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
	if len(contents) != headerSize {
		t.Fatalf("empty arena has %d bytes, want %d", len(contents), headerSize)
	}
	for i := range 2 {
		slot := contents[i*superblockSize:][:superblockSize]
		if string(slot[:8]) != "GODB\x00\x00\x00\x01" || binary.BigEndian.Uint64(slot[8:16]) != pageSize {
			t.Fatalf("unexpected superblock %d: %x", i, slot)
		}
		if crc32.ChecksumIEEE(slot[:60]) != binary.BigEndian.Uint32(slot[60:]) {
			t.Fatalf("invalid CRC in superblock %d", i)
		}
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

func TestArenaRejectsNegativeOptions(t *testing.T) {
	for _, test := range []struct {
		name string
		opts Options
	}{
		{
			name: "cache capacity",
			opts: Options{
				BufferPoolPages: -1,
			},
		},
		{
			name: "shard count",
			opts: Options{
				BufferPoolShards: -1,
			},
		},
		{
			name: "WAL threshold",
			opts: Options{
				WALCheckpointBytes: -1,
			},
		},
		{
			name: "timer interval",
			opts: Options{
				CheckpointInterval: -time.Second,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "invalid-options.db")
			if arena, err := CreateWithOptions(path, 4, test.opts); !errors.Is(err, os.ErrInvalid) {
				if arena != nil {
					arena.Close()
				}
				t.Fatalf("CreateWithOptions = %v, want invalid argument", err)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid options left database file: %v", err)
			}
			arena, err := Create(path, 4)
			if err != nil {
				t.Fatal(err)
			}
			if err := arena.Close(); err != nil {
				t.Fatal(err)
			}
			if arena, err := OpenWithOptions(path, test.opts); !errors.Is(err, os.ErrInvalid) {
				if arena != nil {
					arena.Close()
				}
				t.Fatalf("OpenWithOptions = %v, want invalid argument", err)
			}
		})
	}
}

func TestArenaExplicitOptions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "disabled.db")
	synctest.Test(t, func(t *testing.T) {
		arena, err := CreateWithOptions(path, 4, Options{
			BufferPoolPages:        1,
			CheckpointInterval:     time.Millisecond,
			DisableBufferPool:      true,
			DisableTimerCheckpoint: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer arena.Close()
		page := allocPage(t, arena)
		if err := page.Write([]byte("test")); err != nil {
			t.Fatal(err)
		}
		if err := arena.Commit(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Millisecond)
		synctest.Wait()
		readPage(t, page, "test")
		readPage(t, page, "test")
		if stats := arena.Stats(); stats.Hits != 0 || stats.Misses != 2 || stats.CheckpointLSN != 0 {
			t.Fatalf("disabled cache and timer stats: %+v", stats)
		}
		if err := arena.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if stats := arena.Stats(); stats.CheckpointLSN != stats.CommittedLSN {
			t.Fatalf("explicit checkpoint did not keep up with commit: %+v", stats)
		}
	})
}

func TestOpenMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	if _, err := Open(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open error = %v, want missing file", err)
	}
}

func TestOpenRejectsInvalidHeader(t *testing.T) {
	base := arenaFixture(4, 0, 0, nil)
	for _, test := range []struct {
		name string
		edit func([]byte)
	}{
		{
			name: "magic",
			edit: func(slot []byte) {
				copy(slot, "XXXX")
			},
		},
		{
			name: "version 2",
			edit: func(slot []byte) {
				binary.BigEndian.PutUint32(slot[4:8], 2)
			},
		},
		{
			name: "version 3",
			edit: func(slot []byte) {
				binary.BigEndian.PutUint32(slot[4:8], 3)
			},
		},
		{
			name: "zero size",
			edit: func(slot []byte) {
				binary.BigEndian.PutUint64(slot[8:16], 0)
			},
		},
		{
			name: "oversized page",
			edit: func(slot []byte) {
				binary.BigEndian.PutUint64(slot[8:16], math.MaxUint64)
			},
		},
		{
			name: "oversized count",
			edit: func(slot []byte) {
				binary.BigEndian.PutUint64(slot[16:24], math.MaxUint64)
			},
		},
		{
			name: "zero generation",
			edit: func(slot []byte) {
				binary.BigEndian.PutUint64(slot[40:48], 0)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			header := bytes.Clone(base)
			for i := range 2 {
				slot := header[i*superblockSize:][:superblockSize]
				test.edit(slot)
				binary.BigEndian.PutUint32(slot[60:], crc32.ChecksumIEEE(slot[:60]))
			}
			rejectArenaFile(t, header)
		})
	}
	t.Run("truncated", func(t *testing.T) {
		rejectArenaFile(t, base[:headerSize-1])
	})
	t.Run("invalid checksums", func(t *testing.T) {
		header := bytes.Clone(base)
		header[60] ^= 1
		header[superblockSize+60] ^= 1
		rejectArenaFile(t, header)
	})
	t.Run("swapped slots", func(t *testing.T) {
		header := append(bytes.Clone(base[superblockSize:]), base[:superblockSize]...)
		rejectArenaFile(t, header)
	})
}

func rejectArenaFile(t *testing.T, data []byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "invalid.db")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if arena, err := Open(path); err == nil {
		arena.Close()
		t.Fatal("Open accepted invalid arena file")
	}
}

func arenaFixture(size, count, freeCount uint64, body []byte) []byte {
	block := superblock{
		pageSize:   size,
		pageCount:  count,
		freeCount:  freeCount,
		generation: 2,
	}
	first := encodeSuperblock(block)
	block.generation--
	second := encodeSuperblock(block)
	return append(append(first[:], second[:]...), body...)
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
	if err := arena.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() != headerSize+4 {
		t.Fatalf("expected one remaining page: %v, %v", info, err)
	}
	checkMainPages(t, path, "\x00\x00\x00\x00")
}

func TestArenaCheckpointExcludesUncommittedChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.db")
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
	if err := arena.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkMainPages(t, path, "old1", "old2")
	readPage(t, second, "new2")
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
	if _, err := reopened.Page(first.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("checkpoint has released page: %v", err)
	}
	p, err := reopened.Page(second.ID())
	if err != nil {
		t.Fatal(err)
	}
	readPage(t, p, "new2")
	replacement := allocPage(t, reopened)
	if replacement.ID() != first.ID() {
		t.Fatal("did not reuse committed hole")
	}
	readPage(t, replacement, "\x00\x00\x00\x00")
	if err := replacement.Write([]byte("new1")); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, path, "new1", "new2")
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
	if err := arena.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 8)
	want = append(want, "last"...)
	want = binary.BigEndian.AppendUint64(want, 0)
	want = binary.BigEndian.AppendUint64(want, 1)
	if len(got) < headerSize || !bytes.Equal(got[headerSize:], want) {
		t.Fatalf("arena file: got %x, want data and free list %x", got, want)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	block, err := readSuperblock(file)
	if err != nil || block.pageSize != 4 || block.pageCount != 3 || block.freeCount != 2 || block.checkpointLSN != 1 {
		t.Fatalf("checkpoint superblock: %+v, err %v", block, err)
	}
}

func TestOpenRejectsCorruptFreeList(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count uint64
		ids   []uint64
	}{
		{
			name: "exceeds file length", count: 2, ids: []uint64{0},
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
		{
			name: "unsorted", count: 2, ids: []uint64{1, 0},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte("leftrght")
			for _, val := range tc.ids {
				data = binary.BigEndian.AppendUint64(data, val)
			}
			rejectArenaFile(t, arenaFixture(4, 2, tc.count, data))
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

func TestOpenIgnoresIncompleteWALRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	if err := os.WriteFile(path, arenaFixture(4, 2, 0, []byte("leftlast")), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"-wal.next", []byte("GWAL"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, path, "left", "last")
}

func TestOpenFallsBackToOtherSuperblock(t *testing.T) {
	data := arenaFixture(4, 1, 0, []byte("page"))
	data[60] ^= 1
	path := filepath.Join(t.TempDir(), "superblock.db")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, path, "page")
}

func TestArenaCommitRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	if err := os.WriteFile(path, arenaFixture(4, 2, 0, []byte("old1old2")), 0o600); err != nil {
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
	unblock := blockWALTemp(t, path)
	if err := arena.Commit(); err == nil || errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("commit with blocked WAL creation: got %v, want a definite failure", err)
	}
	checkMainPages(t, path, "old1", "old2")
	if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed commit created WAL: %v", err)
	}
	for id, content := range []string{"new1", "new2"} {
		page, err := arena.Page(PageID(id))
		if err != nil {
			t.Fatal(err)
		}
		readPage(t, page, content)
	}
	unblock()
	if err := arena.Commit(); err != nil {
		t.Fatalf("commit retry after unblocking WAL creation: %v", err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, path, "new1", "new2")
}

func blockWALTemp(t *testing.T, path string) func() {
	t.Helper()
	temp := path + "-wal.next"
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(temp, "blocker")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if err := os.Remove(blocker); err != nil {
			t.Fatal(err)
		}
	}
}

func checkMainPages(t *testing.T, path string, want ...string) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	block, err := readSuperblock(file)
	if err != nil {
		t.Fatal(err)
	}
	if block.pageCount != uint64(len(want)) {
		t.Fatalf("%s: page count = %d, want %d", path, block.pageCount, len(want))
	}
	page := make([]byte, block.pageSize)
	for id, content := range want {
		if _, err := file.ReadAt(page, pageOffset(PageID(id), block.pageSize)); err != nil {
			t.Fatal(err)
		}
		if string(page) != content {
			t.Fatalf("page %d: got %q, want %q", id, page, content)
		}
	}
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
	if err := os.WriteFile(path, arenaFixture(4, 1, 0, []byte("orig")), 0o600); err != nil {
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
	if err := arena.Close(); err != nil {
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

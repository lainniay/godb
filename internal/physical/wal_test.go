package physical

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
)

func newWALTestFile(t *testing.T, base walBase) *os.File {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		file.Close()
	})
	end, err := writeWALHeader(file, 4, base)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(walHeaderPrefix + len(base.free)*walPageIDSize + walChecksumSize); end != want {
		t.Fatalf("WAL header size = %d, want %d", end, want)
	}
	return file
}

func appendTestWALFrame(t *testing.T, file *os.File, state walState, count uint64, removed, added []PageID, dirty map[PageID][]byte) (map[PageID]int64, int64) {
	t.Helper()
	offsets, end, err := appendWALFrame(file, 4, state, count, removed, added, dirty)
	if err != nil {
		t.Fatal(err)
	}
	return offsets, end
}

func TestWALFrameReplay(t *testing.T) {
	var base walState
	file := newWALTestFile(t, base.walBase)
	base.end = walHeaderPrefix + walChecksumSize
	first, end1 := appendTestWALFrame(t, file, base, 3, nil, nil, map[PageID][]byte{
		0: []byte("0a"),
		1: nil,
		2: []byte("2old"),
	})
	_, end2 := appendTestWALFrame(t, file, walState{
		walBase: walBase{
			lsn:       1,
			pageCount: 3,
		},
		end: end1,
	}, 2, nil, []PageID{0}, nil)
	last, end3 := appendTestWALFrame(t, file, walState{
		walBase: walBase{
			lsn:       2,
			pageCount: 2,
		},
		end: end2,
	}, 3, []PageID{0}, nil, map[PageID][]byte{
		0: []byte("0new"),
		2: []byte("2n"),
	})
	replayed, stats, err := scanWAL(file, superblock{
		pageSize:      4,
		pageCount:     2,
		freeCount:     1,
		checkpointLSN: 2,
		generation:    3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !stats.walFound || stats.replayedFrames != 3 || stats.ignoredTailBytes != 0 {
		t.Fatalf("WAL recovery stats = %+v", stats)
	}
	if replayed.lsn != 3 || replayed.pageCount != 3 || replayed.end != end3 || len(replayed.free) != 0 {
		t.Fatalf("WAL state = %+v", replayed)
	}
	index := map[PageID]int64{
		0: last[0],
		1: first[1],
		2: last[2],
	}
	if !reflect.DeepEqual(replayed.index, index) {
		t.Fatalf("WAL index = %v, want %v", replayed.index, index)
	}
	for id, want := range []string{"0new", "\x00\x00\x00\x00", "2n\x00\x00"} {
		var image [4]byte
		_, err := file.ReadAt(image[:], replayed.index[PageID(id)])
		if err != nil || string(image[:]) != want {
			t.Fatalf("image %d = %q, %v, want %q", id, image[:], err, want)
		}
	}
}

func TestWALStopsAtTornTail(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(t *testing.T, file *os.File, before, end int64)
	}{
		{
			name: "truncated frame",
			mutate: func(t *testing.T, file *os.File, before, end int64) {
				if err := file.Truncate(end - 2); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "invalid tail checksum",
			mutate: func(t *testing.T, file *os.File, before, end int64) {
				flipWALByte(t, file, end-1)
			},
		},
		{
			name: "incomplete frame header",
			mutate: func(t *testing.T, file *os.File, before, end int64) {
				if err := file.Truncate(before + 3); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "zero frame length",
			mutate: func(t *testing.T, file *os.File, before, end int64) {
				var length [8]byte
				if _, err := file.WriteAt(length[:], before); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "invalid frame length and counts",
			mutate: func(t *testing.T, file *os.File, before, end int64) {
				var prefix [walFramePrefix]byte
				binary.BigEndian.PutUint64(prefix[:8], math.MaxUint64)
				if _, err := file.WriteAt(prefix[:], before); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var base walState
			file := newWALTestFile(t, base.walBase)
			base.end = walHeaderPrefix + walChecksumSize
			first, end1 := appendTestWALFrame(t, file, base, 1, nil, nil, map[PageID][]byte{
				0: []byte("old"),
			})
			_, end2 := appendTestWALFrame(t, file, walState{
				walBase: walBase{
					lsn:       1,
					pageCount: 1,
				},
				end: end1,
			}, 1, nil, nil, map[PageID][]byte{
				0: []byte("new"),
			})
			test.mutate(t, file, end1, end2)
			sb := superblock{
				pageSize:   4,
				generation: 1,
			}
			replayed, stats, err := scanWAL(file, sb)
			if err != nil || replayed.end != end1 || replayed.lsn != 1 || !reflect.DeepEqual(replayed.index, first) {
				t.Fatalf("WAL state = %+v, %v, want first frame", replayed, err)
			}
			if stats.replayedFrames != 1 || stats.ignoredTailBytes <= 0 {
				t.Fatalf("WAL recovery stats = %+v", stats)
			}
			sb.pageCount, sb.checkpointLSN = 1, 2
			if _, _, err := scanWAL(file, sb); err == nil {
				t.Fatal("accepted WAL with damage in checkpointed prefix")
			}
		})
	}
}

func flipWALByte(t *testing.T, file *os.File, offset int64) {
	t.Helper()
	var value [1]byte
	if _, err := file.ReadAt(value[:], offset); err != nil {
		t.Fatal(err)
	}
	value[0] ^= 1
	if _, err := file.WriteAt(value[:], offset); err != nil {
		t.Fatal(err)
	}
}

func TestWALRejectsCorruptionBeforeTail(t *testing.T) {
	for _, test := range []struct {
		name   string
		offset func(firstEnd, secondEnd int64) int64
	}{
		{
			name: "WAL base checksum",
			offset: func(firstEnd, secondEnd int64) int64 {
				return firstEnd - walMinFrame - walPageIDSize - 4 - 1
			},
		},
		{
			name: "checksum followed by another frame",
			offset: func(firstEnd, secondEnd int64) int64 {
				return firstEnd - 1
			},
		},
		{
			name: "frame length before another frame",
			offset: func(firstEnd, secondEnd int64) int64 {
				return walHeaderPrefix + walChecksumSize
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var base walState
			file := newWALTestFile(t, base.walBase)
			base.end = walHeaderPrefix + walChecksumSize
			_, end1 := appendTestWALFrame(t, file, base, 1, nil, nil, map[PageID][]byte{
				0: []byte("one"),
			})
			_, end2 := appendTestWALFrame(t, file, walState{
				walBase: walBase{
					lsn:       1,
					pageCount: 1,
				},
				end: end1,
			}, 1, nil, nil, map[PageID][]byte{
				0: []byte("two"),
			})
			flipWALByte(t, file, test.offset(end1, end2))
			if _, _, err := scanWAL(file, superblock{
				pageSize: 4,
			}); err == nil {
				t.Fatal("WAL accepted a damaged header or middle frame")
			}
		})
	}
}

func TestWALRejectsMissingAllocationImage(t *testing.T) {
	for _, test := range []struct {
		name    string
		base    walBase
		next    uint64
		removed []PageID
	}{
		{
			name: "reused hole",
			base: walBase{
				pageCount: 2,
				free: pageSet{
					0: {},
				},
			},
			next:    2,
			removed: []PageID{0},
		},
		{
			name: "new tail page",
			next: 1,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			base := walState{
				walBase: test.base,
				end:     walHeaderPrefix + int64(len(test.base.free))*walPageIDSize + walChecksumSize,
			}
			file := newWALTestFile(t, base.walBase)
			appendTestWALFrame(t, file, base, test.next, test.removed, nil, nil)
			if _, _, err := scanWAL(file, superblock{
				pageSize:  4,
				pageCount: base.pageCount,
				freeCount: uint64(len(base.free)),
			}); err == nil {
				t.Fatal("accepted newly active page without an image")
			}
		})
	}
}

func TestWALRejectsFrameLengthThatHidesNextFrame(t *testing.T) {
	base := walState{
		end: walHeaderPrefix + walChecksumSize,
	}
	file := newWALTestFile(t, base.walBase)
	_, beginSecond := appendTestWALFrame(t, file, base, 1, nil, nil, map[PageID][]byte{
		0: []byte("one"),
	})
	_, end := appendTestWALFrame(t, file, walState{
		walBase: walBase{
			lsn:       1,
			pageCount: 1,
		},
		end: beginSecond,
	}, 1, nil, nil, map[PageID][]byte{
		0: []byte("two"),
	})
	var badLength [8]byte
	binary.BigEndian.PutUint64(badLength[:], uint64(end-base.end))
	if _, err := file.WriteAt(badLength[:], base.end); err != nil {
		t.Fatal(err)
	}
	if _, _, err := scanWAL(file, superblock{
		pageSize: 4,
	}); err == nil {
		t.Fatal("accepted a corrupted frame length that hides a later valid frame")
	}
}

func TestWALFrameSizeLimit(t *testing.T) {
	if _, err := walFrameSize(math.MaxInt64, 0, 0, 1); err == nil {
		t.Fatal("oversized page image accepted")
	}
}

func TestEmptyCommitAndRollbackDoNotAppendWAL(t *testing.T) {
	arena, err := CreateWithOptions(filepath.Join(t.TempDir(), "store.db"), 4, Options{
		DisableAutoCheckpoint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if stats := arena.Stats(); stats.WALBytes != 0 || stats.CommittedLSN != 0 {
		t.Fatalf("empty commit changed WAL: %+v", stats)
	}
	first, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Write([]byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	before := arena.Stats()
	if err := first.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if stats := arena.Stats(); stats.WALBytes != before.WALBytes || stats.CommittedLSN != before.CommittedLSN {
		t.Fatalf("rollback followed by empty commit changed WAL: %+v -> %+v", before, stats)
	}
	checkWALPage(t, arena, first.ID(), "old\x00")
}

func TestWALRecoveryAfterProcessExit(t *testing.T) {
	const childPath = "GODB_TEST_WAL_CRASH_PATH"
	if path := os.Getenv(childPath); path != "" {
		runWALCrashWriter(t, path)
		os.Exit(0)
	}
	path := filepath.Join(t.TempDir(), "crash.db")
	child := exec.Command(os.Args[0], "-test.run=^TestWALRecoveryAfterProcessExit$")
	child.Env = append(os.Environ(), childPath+"="+path)
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatalf("crash helper: %v\n%s", err, output)
	}
	walPath := path + "-wal"
	wal, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	var partial [walFramePrefix]byte
	binary.BigEndian.PutUint64(partial[:8], 64)
	if _, err := wal.Write(partial[:]); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	main, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := main.WriteAt([]byte("to"), pageOffset(0, 4)); err != nil {
		t.Fatal(err)
	}
	if err := main.Truncate(pageOffset(2, 4)); err != nil {
		t.Fatal(err)
	}
	if err := main.Close(); err != nil {
		t.Fatal(err)
	}
	arena, err := OpenWithOptions(path, Options{
		DisableAutoCheckpoint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	checkWALPage(t, arena, 0, "reus")
	checkWALPage(t, arena, 1, "keep")
	if _, err := arena.Page(2); err == nil {
		t.Fatal("truncated page remained allocated")
	}
}

func runWALCrashWriter(t *testing.T, path string) {
	t.Helper()
	arena, err := CreateWithOptions(path, 4, Options{
		DisableAutoCheckpoint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	second, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	last, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Write([]byte("base")); err != nil {
		t.Fatal(err)
	}
	if err := second.Write([]byte("keep")); err != nil {
		t.Fatal(err)
	}
	if err := last.Write([]byte("last")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := first.Free(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	reused, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if reused.ID() != first.ID() {
		t.Fatalf("allocated page %d, want %d", reused.ID(), first.ID())
	}
	if err := reused.Write([]byte("reus")); err != nil {
		t.Fatal(err)
	}
	if err := last.Free(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := second.Write([]byte("lost")); err != nil {
		t.Fatal(err)
	}
}

func checkWALPage(t *testing.T, arena *Arena, id PageID, want string) {
	t.Helper()
	page, err := arena.Page(id)
	if err != nil {
		t.Fatal(err)
	}
	data, err := page.Read()
	if err != nil || !bytes.Equal(data, []byte(want)) {
		t.Fatalf("page %d = %q, %v, want %q", id, data, err, want)
	}
}

package physical

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

func checkpointArena(t *testing.T, opts Options) (*Arena, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "checkpoint.db")
	a, err := CreateWithOptions(path, 4, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	return a, path
}

func TestCheckpointSignals(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts Options
	}{
		{
			name: "threshold",
			opts: Options{
				WALCheckpointBytes:     1,
				DisableTimerCheckpoint: true,
			},
		},
		{
			name: "timer",
			opts: Options{
				CheckpointInterval: 5 * time.Millisecond,
			},
		},
		{
			name: "request",
			opts: Options{
				DisableAutoCheckpoint: true,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, path := checkpointArena(t, tc.opts)
			p := allocPage(t, a)
			if err := p.Write([]byte("data")); err != nil {
				t.Fatal(err)
			}
			if err := a.Commit(); err != nil {
				t.Fatal(err)
			}
			if tc.opts.DisableAutoCheckpoint {
				if s := a.Stats(); s.CheckpointLSN != 0 || s.CommittedLSN != 1 {
					t.Fatalf("unexpected state before request: %+v", s)
				}
				if err := a.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
			deadline := time.Now().Add(3 * time.Second)
			for a.Stats().CheckpointLSN != 1 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if s := a.Stats(); s.CheckpointLSN != 1 {
				t.Fatalf("checkpoint did not run: %+v", s)
			}
			if err := p.Write([]byte("lost")); err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("WAL after Close: %v", err)
			}
			if err := a.Checkpoint(); !errors.Is(err, dberr.ErrArenaClosed) {
				t.Fatalf("checkpoint after Close: %v", err)
			}
			checkCommittedPages(t, path, "data")
		})
	}
}

func TestCheckpointRotatesWithNewerCommit(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
		DisableBufferPool:     true,
	})
	first, second := allocPage(t, a), allocPage(t, a)
	if err := first.Write([]byte("old1")); err != nil {
		t.Fatal(err)
	}
	if err := second.Write([]byte("old2")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	snap, needed, err := a.snapshotCheckpoint(false)
	if err != nil || !needed {
		t.Fatalf("checkpoint snapshot needed=%v: %v", needed, err)
	}
	commitDone := make(chan error, 1)
	go func() {
		if err := first.Free(); err != nil {
			commitDone <- err
			return
		}
		reused, err := a.Alloc()
		if err != nil {
			commitDone <- err
			return
		}
		if reused.ID() != first.ID() {
			commitDone <- fmt.Errorf("expected reused slot %d, got %d", first.ID(), reused.ID())
			return
		}
		if err := reused.Write([]byte("new1")); err != nil {
			commitDone <- err
			return
		}
		commitDone <- a.Commit()
	}()
	if err := a.flushSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := a.rotateCheckpoint(snap); err != nil {
		t.Fatal(err)
	}
	if s := a.Stats(); s.CheckpointLSN != 1 || s.CommittedLSN != 2 {
		t.Fatalf("unexpected state after rotation: %+v", s)
	}
	reused, err := a.Page(first.ID())
	if err != nil {
		t.Fatal(err)
	}
	readPage(t, reused, "new1")
	readPage(t, second, "old2")
	clone := copyDatabaseFiles(t, path)
	checkCommittedPages(t, clone, "new1", "old2")
}

func copyDatabaseFiles(t *testing.T, path string) string {
	t.Helper()
	clone := filepath.Join(t.TempDir(), "crashed.db")
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(path + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(clone+suffix, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return clone
}

func TestCheckpointConcurrentCommitAndRead(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		BufferPoolPages:    2,
		WALCheckpointBytes: 128,
	})
	pages := make([]Page, 64)
	for i := range pages {
		pages[i] = allocPage(t, a)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	wg.Go(func() {
		for i := uint32(1); i <= 100; i++ {
			var data [4]byte
			binary.BigEndian.PutUint32(data[:], i)
			if err := pages[i%64].Write(data[:]); err != nil {
				errs <- err
				return
			}
			if err := a.Commit(); err != nil {
				errs <- err
				return
			}
		}
	})
	wg.Go(func() {
		for range 30 {
			if err := a.Checkpoint(); err != nil {
				errs <- err
				return
			}
		}
	})
	wg.Go(func() {
		for i := range 1000 {
			id := i % len(pages)
			data, err := pages[id].Read()
			if err != nil {
				errs <- err
				return
			}
			value := binary.BigEndian.Uint32(data)
			if value != 0 && int(value)%len(pages) != id {
				errs <- fmt.Errorf("read page %d containing %d", id, value)
				return
			}
		}
	})
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var expected [4]byte
	binary.BigEndian.PutUint32(expected[:], 100)
	if data, err := pages[36].Read(); err != nil || !bytes.Equal(data, expected[:]) {
		t.Fatalf("last commit read = %x, %v", data, err)
	}
}

func TestCheckpointRecoveryRepairsPartialMainWrite(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	p := allocPage(t, a)
	if err := p.Write([]byte("orig")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := a.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := p.Write([]byte("next")); err != nil {
		t.Fatal(err)
	}
	newPage := allocPage(t, a)
	if err := newPage.Write([]byte("more")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	clone := copyDatabaseFiles(t, path)
	main, err := os.OpenFile(clone, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := main.WriteAt([]byte("nex!"), pageOffset(p.ID(), 4)); err != nil {
		t.Fatal(err)
	}
	sb, err := readSuperblock(main)
	if err != nil {
		t.Fatal(err)
	}
	damagedSlot := (sb.generation + 1) % 2
	if _, err := main.WriteAt([]byte("bad!"), int64(damagedSlot)*64); err != nil {
		t.Fatal(err)
	}
	if err := main.Close(); err != nil {
		t.Fatal(err)
	}
	checkCommittedPages(t, clone, "next", "more")
}

func TestCheckpointRotationRetryAlternatesSuperblock(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	allocPage(t, a)
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	initial, err := readSuperblock(a.file)
	if err != nil {
		t.Fatal(err)
	}
	unblock := blockWALTemp(t, path)
	if err := a.Checkpoint(); err == nil {
		t.Fatal("rotation succeeded with a blocked temporary WAL path")
	}
	first, err := readSuperblock(a.file)
	if err != nil || first.generation != initial.generation+1 || first.checkpointLSN != 1 {
		t.Fatalf("disk state after failed rotation: %+v, %v", first, err)
	}
	if got := a.Stats().CheckpointLSN; got != initial.checkpointLSN {
		t.Fatalf("failed rotation advanced checkpoint LSN to %d", got)
	}

	unblock()
	if err := a.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	second, err := readSuperblock(a.file)
	if err != nil || second.generation != first.generation+1 || second.checkpointLSN != first.checkpointLSN {
		t.Fatalf("disk state after retry: %+v, %v", second, err)
	}
	var oldSlot [superblockSize]byte
	if _, err := a.file.ReadAt(oldSlot[:], int64(first.generation%2)*superblockSize); err != nil {
		t.Fatal(err)
	}
	if oldSlot != encodeSuperblock(first) {
		t.Fatal("retry overwrote the slot published before rotation failed")
	}
	if got := a.Stats().CheckpointLSN; got != first.checkpointLSN {
		t.Fatalf("retry checkpoint LSN = %d, want %d", got, first.checkpointLSN)
	}
}

func TestWALRecoveryRejectsMissingUnmodifiedPage(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	first, second := allocPage(t, a), allocPage(t, a)
	if err := second.Write([]byte("keep")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := a.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := first.Write([]byte("redo")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}

	clone := copyDatabaseFiles(t, path)
	if err := os.Truncate(clone, pageOffset(second.ID(), 4)+2); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(clone)
	if err == nil {
		reopened.Close()
		t.Fatal("recovered a truncated live page that had no WAL image")
	}
	if !strings.Contains(err.Error(), "live page 1 without a WAL image") {
		t.Fatalf("unexpected recovery error: %v", err)
	}
}

func TestClosedArenaRecoversWithEitherSuperblock(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	p := allocPage(t, a)
	if err := p.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for slot := range 2 {
		damaged := bytes.Clone(raw)
		damaged[slot*superblockSize] ^= 1
		clone := filepath.Join(t.TempDir(), "damaged.db")
		if err := os.WriteFile(clone, damaged, 0o600); err != nil {
			t.Fatal(err)
		}
		checkCommittedPages(t, clone, "data")
	}
}

func TestCloseReportsBackgroundRotationFailure(t *testing.T) {
	logger, records := captureArenaLogs()
	a, path := checkpointArena(t, Options{
		Logger:                logger,
		DisableAutoCheckpoint: true,
	})
	page := allocPage(t, a)
	commitSnapshotPage(t, a, page, "data")
	walPath := path + "-wal"
	if err := os.Rename(walPath, walPath+".original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(walPath, 0o700); err != nil {
		t.Fatal(err)
	}
	a.trigger <- struct{}{}
	for deadline := time.Now().Add(5 * time.Second); a.wal.failure.Load() == nil; {
		if time.Now().After(deadline) {
			t.Fatal("background rotation did not report a fatal WAL error")
		}
		time.Sleep(time.Millisecond)
	}
	if err := os.Remove(walPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(walPath+".original", walPath); err != nil {
		t.Fatal(err)
	}
	err := a.Close()
	var renameErr *os.LinkError
	if !errors.Is(err, dberr.ErrCommitUncertain) || !errors.As(err, &renameErr) || renameErr.Op != "rename" {
		t.Fatalf("Close lost the rotation error: %v", err)
	}
	walFailures, backgroundFailures := 0, 0
	for len(records) != 0 {
		record := <-records
		attrs := recordAttrs(record)
		switch {
		case record.Message == "WAL marked broken" && record.Level == slog.LevelError:
			walFailures++
		case record.Message == "checkpoint failed" && record.Level == slog.LevelWarn &&
			attrs["closing"].Equal(slog.BoolValue(false)):
			backgroundFailures++
		}
	}
	if walFailures != 1 || backgroundFailures != 1 {
		t.Fatalf("logged %d WAL failures and %d background checkpoint failures", walFailures, backgroundFailures)
	}
	if _, err := os.Stat(walPath); err != nil {
		t.Fatalf("original WAL unavailable for recovery: %v", err)
	}
	checkCommittedPages(t, path, "data")
}

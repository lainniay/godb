package physical

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

func openSnapshot(t *testing.T, a *Arena, lsn uint64) *Snapshot {
	t.Helper()
	snap, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := snap.Close(); err != nil {
			t.Error(err)
		}
	})
	if got := snap.LSN(); got != lsn {
		t.Fatalf("snapshot LSN = %d, want %d", got, lsn)
	}
	if got := snap.PageSize(); got != a.PageSize() {
		t.Fatalf("snapshot page size = %d, want %d", got, a.PageSize())
	}
	return snap
}

func closeSnapshot(t *testing.T, snap *Snapshot) {
	t.Helper()
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
}

func readSnapshotPage(t *testing.T, snap *Snapshot, id PageID, want string) []byte {
	t.Helper()
	page, err := snap.Page(id)
	if err != nil {
		t.Fatal(err)
	}
	data, err := page.Read()
	if err != nil || string(data) != want || page.ID() != id {
		t.Fatalf("snapshot LSN %d page %d: got %q (id %d, error %v), want %q", snap.LSN(), id, data, page.ID(), err, want)
	}
	return data
}

func commitSnapshotPage(t *testing.T, a *Arena, p Page, data string) {
	t.Helper()
	if err := p.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotIsolatesCommitsAndRollback(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	page := allocPage(t, a)
	commitSnapshotPage(t, a, page, "one!")
	first := openSnapshot(t, a, 1)
	commitSnapshotPage(t, a, page, "two!")
	second := openSnapshot(t, a, 2)
	if err := page.Write([]byte("undo")); err != nil {
		t.Fatal(err)
	}
	readPage(t, page, "undo")
	readSnapshotPage(t, first, page.ID(), "one!")
	readSnapshotPage(t, second, page.ID(), "two!")
	if err := a.Rollback(); err != nil {
		t.Fatal(err)
	}
	readPage(t, page, "two!")
	commitSnapshotPage(t, a, page, "last")
	third := openSnapshot(t, a, 3)
	readSnapshotPage(t, first, page.ID(), "one!")[0] = 'X'
	readSnapshotPage(t, first, page.ID(), "one!")
	readSnapshotPage(t, second, page.ID(), "two!")
	readSnapshotPage(t, third, page.ID(), "last")

	pageAtFirst, err := first.Page(page.ID())
	if err != nil {
		t.Fatal(err)
	}
	closeSnapshot(t, first)
	closeSnapshot(t, first)
	if got := a.Stats().ActiveReaders; got != 2 {
		t.Fatalf("active readers = %d, want 2", got)
	}
	if _, err := first.Page(page.ID()); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("closed snapshot Page: %v", err)
	}
	if _, err := pageAtFirst.Read(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("closed snapshot page Read: %v", err)
	}
}

func TestSnapshotTracksFreeAndReusedPages(t *testing.T) {
	for _, tc := range []struct {
		name    string
		addTail bool
	}{
		{
			name:    "interior hole",
			addTail: true,
		},
		{
			name: "truncated tail",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := checkpointArena(t, Options{
				DisableAutoCheckpoint: true,
				BufferPoolPages:       1,
			})
			page := allocPage(t, a)
			if tc.addTail {
				allocPage(t, a)
			}
			commitSnapshotPage(t, a, page, "old!")
			original := openSnapshot(t, a, 1)
			if err := page.Free(); err != nil {
				t.Fatal(err)
			}
			if err := a.Commit(); err != nil {
				t.Fatal(err)
			}
			released := openSnapshot(t, a, 2)
			reusedPage := allocPage(t, a)
			if reusedPage.ID() != page.ID() {
				t.Fatalf("reused page %d, want %d", reusedPage.ID(), page.ID())
			}
			commitSnapshotPage(t, a, reusedPage, "new!")
			reused := openSnapshot(t, a, 3)
			if err := a.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			readSnapshotPage(t, original, page.ID(), "old!")
			if _, err := released.Page(page.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
				t.Fatalf("freed page appears in snapshot: %v", err)
			}
			readSnapshotPage(t, reused, page.ID(), "new!")
			closeSnapshot(t, original)
			if err := a.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if _, err := released.Page(page.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
				t.Fatalf("freed page appears after partial checkpoint: %v", err)
			}
			readSnapshotPage(t, reused, page.ID(), "new!")
		})
	}
}

func TestSnapshotLimitsCheckpointWaterline(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		WALCheckpointBytes:     1,
		DisableTimerCheckpoint: true,
	})
	initial := openSnapshot(t, a, 0)
	page := allocPage(t, a)
	commitSnapshotPage(t, a, page, "one!")
	first := openSnapshot(t, a, 1)
	secondAtFirst := openSnapshot(t, a, 1)
	commitSnapshotPage(t, a, page, "two!")
	second := openSnapshot(t, a, 2)
	commitSnapshotPage(t, a, page, "last")

	checkWaterline := func(want uint64) {
		t.Helper()
		if err := a.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got := a.Stats().CheckpointLSN; got != want {
			t.Fatalf("checkpoint LSN = %d, want %d", got, want)
		}
	}
	checkWaterline(0)
	closeSnapshot(t, initial)
	checkWaterline(1)
	readSnapshotPage(t, first, page.ID(), "one!")
	readSnapshotPage(t, second, page.ID(), "two!")
	closeSnapshot(t, first)
	checkWaterline(1)
	closeSnapshot(t, secondAtFirst)
	checkWaterline(2)
	readSnapshotPage(t, second, page.ID(), "two!")
	readPage(t, page, "last")
	closeSnapshot(t, second)

	deadline := time.Now().Add(3 * time.Second)
	for a.Stats().CheckpointLSN != 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := a.Stats(); got.CheckpointLSN != 3 || got.ActiveReaders != 0 {
		t.Fatalf("closing last snapshot did not complete checkpoint: %+v", got)
	}
	readPage(t, page, "last")
}

func TestSnapshotDoesNotTakeWriteLocks(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
		DisableBufferPool:     true,
	})
	page := allocPage(t, a)
	commitSnapshotPage(t, a, page, "data")

	a.mu.Lock()
	a.wal.writeMu.Lock()
	results := make(chan error, 1)
	go func() {
		results <- checkSnapshotContent(a, page.ID(), "data")
	}()
	var err error
	select {
	case err = <-results:
	case <-time.After(3 * time.Second):
		err = errors.New("snapshot waited for writer locks")
	}
	a.wal.writeMu.Unlock()
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

func checkSnapshotContent(a *Arena, id PageID, want string) error {
	snap, err := a.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	page, err := snap.Page(id)
	if err != nil {
		return err
	}
	data, err := page.Read()
	if err != nil {
		return err
	}
	if string(data) != want {
		return fmt.Errorf("read %q, want %q", data, want)
	}
	return nil
}

func TestArenaCloseInvalidatesActiveSnapshots(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	page := allocPage(t, a)
	commitSnapshotPage(t, a, page, "data")
	snap := openSnapshot(t, a, 1)
	snapshotPage, err := snap.Page(page.ID())
	if err != nil {
		t.Fatal(err)
	}
	var readers sync.WaitGroup
	started := make(chan struct{}, 16)
	failures := make(chan error, 16)
	for range 16 {
		readers.Go(func() {
			data, err := snapshotPage.Read()
			if err != nil || string(data) != "data" {
				failures <- fmt.Errorf("initial read = %q, %v", data, err)
				started <- struct{}{}
				return
			}
			started <- struct{}{}
			for {
				data, err := snapshotPage.Read()
				if errors.Is(err, dberr.ErrArenaClosed) {
					return
				}
				if err != nil || string(data) != "data" {
					failures <- fmt.Errorf("concurrent read = %q, %v", data, err)
					return
				}
			}
		})
	}
	for range 16 {
		<-started
	}
	if err := a.Close(); err != nil {
		t.Error(err)
	}
	readers.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if _, err := a.Snapshot(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Errorf("snapshot on closed Arena: %v", err)
	}
	if _, err := snap.Page(page.ID()); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Errorf("page on closed Arena's snapshot: %v", err)
	}
	if readers := a.Stats().ActiveReaders; readers != 0 {
		t.Errorf("active readers after Arena.Close = %d, want 0", readers)
	}
	closeSnapshot(t, snap)

	var zeroArena Arena
	if _, err := zeroArena.Snapshot(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Errorf("snapshot on uninitialized Arena: %v", err)
	}
	var zeroPage SnapshotPage
	if _, err := zeroPage.Read(); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Errorf("zero snapshot page Read: %v", err)
	}
}

func TestSnapshotConcurrentReadersAndWriter(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		BufferPoolPages:        2,
		WALCheckpointBytes:     160,
		DisableTimerCheckpoint: true,
	})
	first, second := allocPage(t, a), allocPage(t, a)
	if err := writeSnapshotPair(a, first, second, 1); err != nil {
		t.Fatal(err)
	}
	const writersLastLSN = 41
	var snapshots sync.WaitGroup
	started := make(chan struct{}, 16)
	done := make(chan struct{})
	errs := make(chan error, 16)
	for range 16 {
		snapshots.Go(func() {
			started <- struct{}{}
			for {
				err := checkSnapshotPair(a, first.ID(), second.ID())
				if err != nil {
					errs <- err
					return
				}
				select {
				case <-done:
					return
				default:
				}
			}
		})
	}
	for range 16 {
		<-started
	}
	for lsn := uint32(2); lsn <= writersLastLSN; lsn++ {
		if err := writeSnapshotPair(a, first, second, lsn); err != nil {
			t.Error(err)
			break
		}
	}
	close(done)
	snapshots.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if err := a.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if got := a.Stats(); got.CommittedLSN != writersLastLSN || got.CheckpointLSN != writersLastLSN || got.ActiveReaders != 0 {
		t.Fatalf("unexpected final Arena state: %+v", got)
	}
}

func writeSnapshotPair(a *Arena, first, second Page, lsn uint32) error {
	var payload [4]byte
	binary.BigEndian.PutUint32(payload[:], lsn)
	if err := first.Write(payload[:]); err != nil {
		return err
	}
	if err := second.Write(payload[:]); err != nil {
		return err
	}
	return a.Commit()
}

func checkSnapshotPair(a *Arena, first, second PageID) error {
	snap, err := a.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	for _, id := range [2]PageID{first, second} {
		page, err := snap.Page(id)
		if err != nil {
			return err
		}
		data, err := page.Read()
		if err != nil {
			return err
		}
		if value := binary.BigEndian.Uint32(data); uint64(value) != snap.LSN() {
			return fmt.Errorf("snapshot LSN %d read page %d at LSN %d", snap.LSN(), id, value)
		}
	}
	return nil
}

func TestSnapshotFreeHistoryAcrossRepeatedPageReuse(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	page := allocPage(t, a)
	allocPage(t, a)
	id := page.ID()
	var snapshots []*Snapshot
	for n := range 4 {
		if n > 0 {
			page = allocPage(t, a)
			if page.ID() != id {
				t.Fatalf("reused page %d, want %d", page.ID(), id)
			}
		}
		commitSnapshotPage(t, a, page, fmt.Sprintf("%04d", n))
		snapshots = append(snapshots, openSnapshot(t, a, uint64(2*n+1)))
		if err := page.Free(); err != nil {
			t.Fatal(err)
		}
		if err := a.Commit(); err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, openSnapshot(t, a, uint64(2*n+2)))
	}
	for i, oldest := range snapshots {
		if err := a.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		for j, snapshot := range snapshots[i:] {
			n := i + j
			if n%2 == 0 {
				readSnapshotPage(t, snapshot, id, fmt.Sprintf("%04d", n/2))
			} else if _, err := snapshot.Page(id); !errors.Is(err, dberr.ErrInvalidPage) {
				t.Fatalf("LSN %d lost free state at checkpoint %d: %v", snapshot.LSN(), oldest.LSN(), err)
			}
		}
		closeSnapshot(t, oldest)
	}
}

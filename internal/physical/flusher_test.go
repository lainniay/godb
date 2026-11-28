package physical

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

func receiveFlusherTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for WAL flusher")
		var zero T
		return zero
	}
}

func queueFlusherTest(t *testing.T, a *Arena) <-chan error {
	t.Helper()
	done, err := a.CommitAsync()
	if err != nil {
		t.Fatal(err)
	}
	return done
}

func waitFlusherCommit(t *testing.T, done <-chan error) {
	t.Helper()
	if err := receiveFlusherTest(t, done); err != nil {
		t.Fatal(err)
	}
}

func blockFlusherSync(a *Arena, nextSync func(*os.File) error) (<-chan struct{}, func()) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	a.wal.writeMu.Lock()
	syncWAL := a.syncWAL
	a.syncWAL = func(file *os.File) error {
		a.syncWAL = nextSync
		close(entered)
		<-release
		return syncWAL(file)
	}
	a.wal.writeMu.Unlock()
	return entered, func() {
		once.Do(func() {
			close(release)
		})
	}
}

func TestGroupCommitCoalescesQueuedWriters(t *testing.T) {
	const commits, maxBatch = 32, 8
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
		GroupCommitMaxBatch:   maxBatch,
	})
	shared := allocPage(t, a)
	entered, release := blockFlusherSync(a, (*os.File).Sync)
	defer release()
	first := queueFlusherTest(t, a)
	receiveFlusherTest(t, entered)

	type staged struct {
		id   PageID
		want string
		done <-chan error
		err  error
	}
	queued := make(chan staged, commits-1)
	var writer sync.Mutex
	var last string
	for i := 1; i < commits; i++ {
		go func() {
			writer.Lock()
			defer writer.Unlock()
			result := staged{
				want: fmt.Sprintf("%04d", i),
			}
			page, err := a.Alloc()
			if err == nil {
				err = page.Write([]byte(result.want))
			}
			if err == nil {
				err = shared.Write([]byte(result.want))
			}
			if err == nil {
				result.done, err = a.CommitAsync()
			}
			result.id = page.ID()
			result.err = err
			last = result.want
			queued <- result
		}()
	}
	pending := make([]staged, commits-1)
	for i := range pending {
		pending[i] = receiveFlusherTest(t, queued)
		if pending[i].err != nil {
			t.Fatal(pending[i].err)
		}
	}
	release()
	waitFlusherCommit(t, first)
	for _, result := range pending {
		waitFlusherCommit(t, result.done)
	}
	stats := a.Stats()
	if want := uint64(1 + (commits-1+maxBatch-1)/maxBatch); stats.FlushBatches != want || stats.FlushedCommits != commits {
		t.Fatalf("flushed %d commits in %d batches, want %d commits in %d batches", stats.FlushedCommits, stats.FlushBatches, commits, want)
	}
	snap := openSnapshot(t, a, commits)
	readSnapshotPage(t, snap, shared.ID(), last)
	for _, result := range pending {
		readSnapshotPage(t, snap, result.id, result.want)
	}
}

func TestGroupCommitStagesWritesWithoutPublishingSnapshots(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
		DisableBufferPool:     true,
	})
	page := allocPage(t, a)
	commitSnapshotPage(t, a, page, "old!")
	entered, release := blockFlusherSync(a, (*os.File).Sync)
	defer release()
	if err := page.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	stagedPage := allocPage(t, a)
	done := queueFlusherTest(t, a)
	receiveFlusherTest(t, entered)

	old := openSnapshot(t, a, 1)
	readSnapshotPage(t, old, page.ID(), "old!")
	if _, err := old.Page(stagedPage.ID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("lookup of staged allocation: %v", err)
	}
	staged := readPage(t, page, "new\x00")
	staged[0] = 'x'
	readPage(t, page, "new\x00")
	readPage(t, stagedPage, "\x00\x00\x00\x00")
	if err := page.Write([]byte("undo")); err != nil {
		t.Fatal(err)
	}
	readPage(t, page, "undo")
	if err := stagedPage.Free(); err != nil {
		t.Fatal(err)
	}
	reused := allocPage(t, a)
	if reused.ID() != stagedPage.ID() {
		t.Fatalf("reused page = %d, want %d", reused.ID(), stagedPage.ID())
	}
	if err := a.Rollback(); err != nil {
		t.Fatal(err)
	}
	checkDiscardedPage(t, reused)
	readPage(t, page, "new\x00")
	readPage(t, stagedPage, "\x00\x00\x00\x00")

	release()
	waitFlusherCommit(t, done)
	latest := openSnapshot(t, a, 2)
	readSnapshotPage(t, latest, page.ID(), "new\x00")
	readSnapshotPage(t, latest, stagedPage.ID(), "\x00\x00\x00\x00")
	readSnapshotPage(t, old, page.ID(), "old!")
}

func TestGroupCommitCloseDrainsQueue(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
		GroupCommitMaxBatch:   2,
	})
	first := allocPage(t, a)
	entered, release := blockFlusherSync(a, (*os.File).Sync)
	defer release()
	queued := []<-chan error{
		queueFlusherTest(t, a),
	}
	receiveFlusherTest(t, entered)

	want := []string{"\x00\x00\x00\x00"}
	for i := 0; i < 7; i++ {
		page := allocPage(t, a)
		data := fmt.Sprintf("%04d", i)
		if err := page.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		want = append(want, data)
		queued = append(queued, queueFlusherTest(t, a))
	}
	if err := first.Write([]byte("undo")); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() {
		closed <- a.Close()
	}()
	receiveFlusherTest(t, a.flushStop)
	select {
	case err := <-closed:
		t.Fatalf("Close returned before WAL sync: %v", err)
	default:
	}
	release()
	waitFlusherCommit(t, closed)
	for _, done := range queued {
		waitFlusherCommit(t, done)
	}
	if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("WAL after Close: %v", err)
	}
	checkCommittedPages(t, path, want...)
}

func TestGroupCommitSyncFailureRejectsGroupAndQueuedSuccessors(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
		GroupCommitMaxBatch:   2,
	})
	page := allocPage(t, a)
	failure := errors.New("injected WAL sync failure")
	entered, release := blockFlusherSync(a, func(_ *os.File) error {
		return failure
	})
	defer release()
	first := queueFlusherTest(t, a)
	receiveFlusherTest(t, entered)

	queued := make([]<-chan error, 5)
	for i := range queued {
		if err := page.Write([]byte(fmt.Sprintf("%04d", i))); err != nil {
			t.Fatal(err)
		}
		queued[i] = queueFlusherTest(t, a)
	}
	release()
	waitFlusherCommit(t, first)
	for i, done := range queued {
		err := receiveFlusherTest(t, done)
		if !errors.Is(err, dberr.ErrCommitUncertain) || i < 2 && !errors.Is(err, failure) {
			t.Errorf("commit %d: %v", i, err)
		}
	}
	stats := a.Stats()
	if stats.FlushedCommits != 1 || stats.CommittedLSN != 1 {
		t.Fatalf("sync failure changed durable state: %+v", stats)
	}
	readSnapshotPage(t, openSnapshot(t, a, 1), page.ID(), "\x00\x00\x00\x00")
	if err := a.Close(); !errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("Close after sync failure: %v", err)
	}
}

func TestGroupCommitAppendFailureClosesSynchronousWriter(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	page := allocPage(t, a)
	commitSnapshotPage(t, a, page, "base")
	readOnly, err := os.Open(path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	a.wal.writeMu.Lock()
	a.wal.mu.Lock()
	writable := a.wal.file
	a.wal.file = readOnly
	a.wal.mu.Unlock()
	a.wal.writeMu.Unlock()
	if err := writable.Close(); err != nil {
		t.Fatal(err)
	}
	if err := page.Write([]byte("fail")); err != nil {
		t.Fatal(err)
	}
	commit := make(chan error, 1)
	go func() {
		commit <- a.Commit()
	}()
	if err := receiveFlusherTest(t, commit); !errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("Commit after append failure: %v", err)
	}
	if _, err := page.Read(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("read after uncertain commit: %v", err)
	}
	checkCommittedPages(t, path, "base")
}

func TestGroupCommitOptionsAndEmptyBatch(t *testing.T) {
	for _, opts := range []Options{
		{
			GroupCommitMaxBatch: -1,
		},
		{
			GroupCommitDelay: -time.Millisecond,
		},
	} {
		if _, err := normalizeOptions(opts); !errors.Is(err, os.ErrInvalid) {
			t.Fatalf("normalizeOptions(%+v): %v", opts, err)
		}
	}
	a, path := checkpointArena(t, Options{})
	if a.opts.GroupCommitMaxBatch != 64 || a.opts.GroupCommitDelay != 0 {
		t.Fatalf("unexpected default group commit options: %+v", a.opts)
	}
	waitFlusherCommit(t, queueFlusherTest(t, a))
	page := allocPage(t, a)
	if err := page.Free(); err != nil {
		t.Fatal(err)
	}
	waitFlusherCommit(t, queueFlusherTest(t, a))
	stats := a.Stats()
	if stats.FlushBatches != 0 || stats.FlushedCommits != 0 || stats.CommittedLSN != 0 {
		t.Fatalf("empty commits changed WAL: %+v", stats)
	}
	if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("WAL after empty commits: %v", err)
	}
}

func TestGroupCommitDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = time.Second
		a, _ := checkpointArena(t, Options{
			DisableAutoCheckpoint: true,
			GroupCommitMaxBatch:   2,
			GroupCommitDelay:      delay,
		})
		page := allocPage(t, a)
		start := time.Now()
		first := queueFlusherTest(t, a)
		synctest.Wait()
		select {
		case err := <-first:
			t.Fatalf("flush before the batch filled or timer elapsed: %v", err)
		default:
		}
		if err := page.Write([]byte("full")); err != nil {
			t.Fatal(err)
		}
		second := queueFlusherTest(t, a)
		waitFlusherCommit(t, first)
		waitFlusherCommit(t, second)
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("full batch waited %v", elapsed)
		}
		if err := page.Write([]byte("solo")); err != nil {
			t.Fatal(err)
		}
		waitFlusherCommit(t, queueFlusherTest(t, a))
		if elapsed := time.Since(start); elapsed != delay {
			t.Fatalf("single commit waited %v, want %v", elapsed, delay)
		}
		if err := page.Write([]byte("last")); err != nil {
			t.Fatal(err)
		}
		last := queueFlusherTest(t, a)
		synctest.Wait()
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		waitFlusherCommit(t, last)
		if elapsed := time.Since(start); elapsed != delay {
			t.Fatalf("Close waited for the group commit delay: total wait %v", elapsed)
		}
	})
}

func TestGroupCommitRecoversWALBeforeClose(t *testing.T) {
	a, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	first, middle, tail := allocPage(t, a), allocPage(t, a), allocPage(t, a)
	entered, release := blockFlusherSync(a, (*os.File).Sync)
	defer release()
	seed := queueFlusherTest(t, a)
	receiveFlusherTest(t, entered)
	if err := middle.Free(); err != nil {
		t.Fatal(err)
	}
	freed := queueFlusherTest(t, a)
	reused := allocPage(t, a)
	if reused.ID() != middle.ID() {
		t.Fatalf("reused page %d, want %d", reused.ID(), middle.ID())
	}
	if err := reused.Write([]byte("next")); err != nil {
		t.Fatal(err)
	}
	allocated := queueFlusherTest(t, a)
	if err := tail.Free(); err != nil {
		t.Fatal(err)
	}
	if err := first.Write([]byte("last")); err != nil {
		t.Fatal(err)
	}
	shrunk := queueFlusherTest(t, a)
	release()
	for _, done := range []<-chan error{seed, freed, allocated, shrunk} {
		waitFlusherCommit(t, done)
	}
	stats := a.Stats()
	if stats.FlushBatches != 2 || stats.CommittedLSN != 4 || stats.CheckpointLSN != 0 {
		t.Fatalf("expected two sync groups with no checkpoint: %+v", stats)
	}
	checkCommittedPages(t, copyDatabaseFiles(t, path), "last", "next")
}

func TestStagedPageReleasedAtItsOwnDurableLSN(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
		GroupCommitMaxBatch:   1,
	})
	page := allocPage(t, a)
	secondSync := make(chan struct{})
	releaseSecond := sync.OnceFunc(func() {
		close(secondSync)
	})
	firstSync, releaseFirst := blockFlusherSync(a, func(file *os.File) error {
		<-secondSync
		return file.Sync()
	})
	defer releaseFirst()
	defer releaseSecond()
	first := queueFlusherTest(t, a)
	receiveFlusherTest(t, firstSync)
	if err := page.Write([]byte("next")); err != nil {
		t.Fatal(err)
	}
	second := queueFlusherTest(t, a)
	releaseFirst()
	waitFlusherCommit(t, first)
	readPage(t, page, "next")
	releaseSecond()
	waitFlusherCommit(t, second)
	a.stagedMu.RLock()
	count := len(a.stagedPages)
	a.stagedMu.RUnlock()
	if count != 0 {
		t.Fatalf("last commit retained %d staged page images", count)
	}
}

func TestFullFlushQueueDrainsWhileWriterHoldsArenaLock(t *testing.T) {
	a, _ := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	page := allocPage(t, a)
	entered, release := blockFlusherSync(a, (*os.File).Sync)
	defer release()
	done := []<-chan error{queueFlusherTest(t, a)}
	receiveFlusherTest(t, entered)
	for range cap(a.flushCh) {
		if err := page.Write([]byte("fill")); err != nil {
			t.Fatal(err)
		}
		done = append(done, queueFlusherTest(t, a))
	}
	if err := page.Write([]byte("last")); err != nil {
		t.Fatal(err)
	}
	last := make(chan error, 1)
	go func() {
		result, err := a.CommitAsync()
		if err == nil {
			err = <-result
		}
		last <- err
	}()
	for deadline := time.Now().Add(5 * time.Second); a.mu.TryLock(); {
		a.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("writer did not block on the full flush queue")
		}
		time.Sleep(time.Millisecond)
	}
	release()
	for _, result := range done {
		waitFlusherCommit(t, result)
	}
	waitFlusherCommit(t, last)
	readPage(t, page, "last")
}

package physical

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

const benchmarkPageSize = 4096

func seedBenchmarkArena(b *testing.B, pageCount int, opts Options) (*Arena, []Page, string) {
	b.Helper()
	path := filepath.Join(b.TempDir(), "bench.db")
	arena, err := CreateWithOptions(path, benchmarkPageSize, opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := arena.Close(); err != nil {
			b.Error(err)
		}
	})
	pages := make([]Page, pageCount)
	for i := range pages {
		pages[i], err = arena.Alloc()
		if err != nil {
			b.Fatal(err)
		}
	}
	if err := arena.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := arena.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	return arena, pages, path
}

func BenchmarkArenaSinglePageCommit(b *testing.B) {
	for _, count := range []int{1000, 4000} {
		b.Run(fmt.Sprintf("%d-pages/WAL", count), func(b *testing.B) {
			arena, pages, _ := seedBenchmarkArena(b, count, Options{
				DisableAutoCheckpoint: true,
			})
			page := pages[count/2]
			data := bytes.Repeat([]byte{1}, benchmarkPageSize)
			b.ReportAllocs()
			for b.Loop() {
				data[0]++
				if err := page.Write(data); err != nil {
					b.Fatal(err)
				}
				if err := arena.Commit(); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("%d-pages/FullSnapshot", count), func(b *testing.B) {
			arena, pages, path := seedBenchmarkArena(b, count, Options{
				DisableAutoCheckpoint: true,
			})
			offset := pageOffset(pages[count/2].ID(), benchmarkPageSize)
			data := bytes.Repeat([]byte{1}, benchmarkPageSize)
			if err := arena.Close(); err != nil {
				b.Fatal(err)
			}
			file, err := os.Open(path)
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				file.Close()
			}()
			b.ReportAllocs()
			for b.Loop() {
				data[0]++
				next, err := benchmarkFullSnapshot(file, path, offset, data)
				if err != nil {
					b.Fatal(err)
				}
				file.Close()
				file = next
			}
		})
	}
}

func BenchmarkArenaGroupCommit(b *testing.B) {
	for _, workers := range []int{1, 8, 32, 64} {
		b.Run(fmt.Sprintf("%dWriters", workers), func(b *testing.B) {
			a, pages, _ := seedBenchmarkArena(b, 1000, Options{
				DisableAutoCheckpoint: true,
			})
			before := a.Stats()
			var writer sync.Mutex
			var wg sync.WaitGroup
			b.ReportAllocs()
			b.ResetTimer()
			for worker := range workers {
				wg.Go(func() {
					page := pages[worker]
					data := make([]byte, benchmarkPageSize)
					for i := worker; i < b.N; i += workers {
						data[0]++
						writer.Lock()
						if err := page.Write(data); err != nil {
							writer.Unlock()
							b.Error(err)
							return
						}
						done, err := a.CommitAsync()
						writer.Unlock()
						if err != nil {
							b.Error(err)
							return
						}
						if err := <-done; err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			b.StopTimer()
			after := a.Stats()
			commits := after.FlushedCommits - before.FlushedCommits
			batches := after.FlushBatches - before.FlushBatches
			if commits != uint64(b.N) || batches == 0 {
				b.Fatalf("flushed %d commits in %d batches, want %d commits", commits, batches, b.N)
			}
			b.ReportMetric(float64(commits)/b.Elapsed().Seconds(), "commits/s")
			b.ReportMetric(float64(commits)/float64(batches), "commits/fsync")
		})
	}
}

func benchmarkFullSnapshot(file *os.File, path string, offset int64, data []byte) (*os.File, error) {
	dir := filepath.Dir(path)
	next, err := os.CreateTemp(dir, "snapshot-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(next.Name())
	if err := copyBenchmarkSnapshot(file, next, offset, data); err != nil {
		next.Close()
		return nil, err
	}
	if err := os.Rename(next.Name(), path); err != nil {
		next.Close()
		return nil, err
	}
	if err := syncDirectory(dir); err != nil {
		next.Close()
		return nil, err
	}
	return next, nil
}

func copyBenchmarkSnapshot(source, destination *os.File, offset int64, data []byte) error {
	info, err := source.Stat()
	if err != nil {
		return err
	}
	if _, err := io.Copy(destination, io.NewSectionReader(source, 0, offset)); err != nil {
		return err
	}
	if _, err := destination.Write(data); err != nil {
		return err
	}
	end := offset + int64(len(data))
	if _, err := io.Copy(destination, io.NewSectionReader(source, end, info.Size()-end)); err != nil {
		return err
	}
	return destination.Sync()
}

func BenchmarkArenaBufferPoolRead(b *testing.B) {
	for _, tc := range []struct {
		name     string
		shards   int
		disabled bool
	}{
		{
			name:     "Disabled",
			shards:   1,
			disabled: true,
		},
		{
			name:   "1Shard",
			shards: 1,
		},
		{
			name:   "16Shards",
			shards: 16,
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			arena, pages, _ := seedBenchmarkArena(b, 256, Options{
				BufferPoolShards:      tc.shards,
				DisableBufferPool:     tc.disabled,
				DisableAutoCheckpoint: true,
			})
			before := arena.Stats()
			var workers atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				cursor := workers.Add(1)
				for pb.Next() {
					page := pages[cursor%uint64(len(pages))]
					cursor += 97
					data, err := page.Read()
					if err != nil || len(data) != benchmarkPageSize || data[0] != 0 {
						b.Errorf("read page %d: got %d bytes, err %v", page.ID(), len(data), err)
						return
					}
				}
			})
			b.StopTimer()
			after := arena.Stats()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/s")
			b.ReportMetric(100*float64(after.Hits-before.Hits)/float64(b.N), "hit%")
		})
	}
}

func BenchmarkBufferPoolRead(b *testing.B) {
	const pageCount = 256
	// 小页保留 get 的复制成本，同时让结果更能反映分片锁的开销
	const pageSize = 64
	for _, shards := range []int{1, 16} {
		name := "1Shard"
		if shards == 16 {
			name = "16Shards"
		}
		b.Run(name, func(b *testing.B) {
			pool := newBufferPool(pageCount, shards)
			var data [pageSize]byte
			for id := range pageCount {
				data[0] = byte(id)
				pool.put(cacheKey{
					id: PageID(id),
				}, data[:])
			}

			var workers atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				cursor := workers.Add(1)
				for pb.Next() {
					id := PageID(cursor % pageCount)
					cursor += 97
					got, ok := pool.get(cacheKey{
						id: id,
					})
					if !ok || len(got) != pageSize || got[0] != byte(id) {
						b.Errorf("read page %d: hit=%v, data=%x", id, ok, got)
						return
					}
				}
			})
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/s")
		})
	}
}

func BenchmarkArenaSnapshotRead(b *testing.B) {
	for _, config := range []struct {
		name       string
		withWriter bool
	}{
		{
			name: "Readers",
		},
		{
			name:       "ReadersWithWriter",
			withWriter: true,
		},
	} {
		b.Run(config.name, func(b *testing.B) {
			a, pages, _ := seedBenchmarkArena(b, 256, Options{
				WALCheckpointBytes:     256 * 1024,
				DisableTimerCheckpoint: true,
			})
			stop := make(chan struct{})
			var writer sync.WaitGroup
			var workerIDs, commits atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			if config.withWriter {
				writer.Go(func() {
					page := pages[0]
					data := make([]byte, benchmarkPageSize)
					for {
						select {
						case <-stop:
							return
						default:
						}
						data[0]++
						if err := page.Write(data); err != nil {
							b.Error(err)
							return
						}
						if err := a.Commit(); err != nil {
							b.Error(err)
							return
						}
						commits.Add(1)
					}
				})
			}
			b.RunParallel(func(pb *testing.PB) {
				cursor := workerIDs.Add(1)
				var snap *Snapshot
				defer func() {
					if snap != nil {
						if err := snap.Close(); err != nil {
							b.Error(err)
						}
					}
				}()
				for reads := 0; pb.Next(); reads++ {
					if reads%128 == 0 {
						if snap != nil {
							if err := snap.Close(); err != nil {
								b.Error(err)
								return
							}
						}
						var err error
						snap, err = a.Snapshot()
						if err != nil {
							b.Error(err)
							return
						}
					}
					id := pages[cursor%uint64(len(pages))].ID()
					cursor += 97
					page, err := snap.Page(id)
					if err != nil {
						b.Error(err)
						return
					}
					data, err := page.Read()
					if err != nil || len(data) != benchmarkPageSize {
						b.Errorf("snapshot read page %d: got %d bytes, err %v", id, len(data), err)
						return
					}
				}
			})
			b.StopTimer()
			close(stop)
			writer.Wait()
			elapsed := b.Elapsed().Seconds()
			b.ReportMetric(float64(b.N)/elapsed, "reads/s")
			if config.withWriter {
				b.ReportMetric(float64(commits.Load())/elapsed, "commits/s")
			}
		})
	}
}

func BenchmarkSnapshotPageHistory(b *testing.B) {
	for _, count := range []int{1, 128, 1024} {
		b.Run(fmt.Sprintf("%dFrames", count), func(b *testing.B) {
			a, pages, _ := seedBenchmarkArena(b, 2, Options{
				DisableAutoCheckpoint: true,
			})
			snapshot, err := a.Snapshot()
			if err != nil {
				b.Fatal(err)
			}
			defer snapshot.Close()
			done := make([]<-chan error, count)
			for i := range count {
				if err := pages[1].Write([]byte{byte(i)}); err != nil {
					b.Fatal(err)
				}
				done[i], err = a.CommitAsync()
				if err != nil {
					b.Fatal(err)
				}
			}
			for _, result := range done {
				if err := <-result; err != nil {
					b.Fatal(err)
				}
			}
			id := pages[0].ID()
			b.ReportAllocs()
			for b.Loop() {
				if _, err := snapshot.Page(id); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkCommitAsyncBacklog(b *testing.B) {
	for _, count := range []int{1, 128, 1024} {
		b.Run(fmt.Sprintf("%dStagedPages", count), func(b *testing.B) {
			a, pages, _ := seedBenchmarkArena(b, count, Options{
				DisableAutoCheckpoint: true,
			})
			for _, page := range pages {
				if err := page.Write([]byte{1}); err != nil {
					b.Fatal(err)
				}
			}
			a.wal.writeMu.Lock()
			done, err := a.CommitAsync()
			if err != nil {
				a.wal.writeMu.Unlock()
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := a.CommitAsync(); err != nil {
					a.wal.writeMu.Unlock()
					b.Fatal(err)
				}
			}
			a.wal.writeMu.Unlock()
			if err := <-done; err != nil {
				b.Fatal(err)
			}
		})
	}
}

func BenchmarkCommitAsyncDirtyPageBacklog(b *testing.B) {
	const pageSize = 4096
	for _, count := range []int{1, 128, 1024} {
		b.Run(fmt.Sprintf("%dUnrelatedPages", count), func(b *testing.B) {
			arena := &Arena{
				pageSize:    pageSize,
				pageCount:   uint64(count + 1),
				pending:     make(map[PageID][]byte),
				stagedPages: make(map[PageID]stagedPage),
				stop:        make(chan struct{}),
				flushCh:     make(chan *flushRequest, 1),
			}
			// 只测一张已准备页的入队成本。手动取走请求，使持久化水位和暂存页数固定
			arena.walReady.Store(true)
			image := make([]byte, pageSize)
			for id := range arena.pageCount {
				arena.pending[PageID(id)] = image
			}
			if _, err := arena.CommitAsync(); err != nil {
				b.Fatal(err)
			}
			<-arena.flushCh

			var req *flushRequest
			b.ReportAllocs()
			for b.Loop() {
				arena.pending[0] = image
				if _, err := arena.CommitAsync(); err != nil {
					b.Fatal(err)
				}
				req = <-arena.flushCh
			}
			if len(req.dirty) != 1 || len(req.dirty[0]) != pageSize || len(arena.stagedPages) != count+1 {
				b.Fatal("unexpected dirty or staged page count")
			}
		})
	}
}

package physical

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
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
				pool.put(PageID(id), data[:])
			}

			var workers atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				cursor := workers.Add(1)
				for pb.Next() {
					id := PageID(cursor % pageCount)
					cursor += 97
					got, ok := pool.get(id)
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

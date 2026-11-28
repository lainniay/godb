package physical

import (
	"fmt"
	"testing"
)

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

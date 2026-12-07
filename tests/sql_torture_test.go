package e2e_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
	"github.com/lainniay/godb/internal/physical"
)

func tortureScale(t *testing.T) int {
	t.Helper()
	if testing.Short() {
		return 1
	}
	raw := strings.TrimSpace(os.Getenv("GODB_TORTURE_SCALE"))
	if raw == "" {
		return 1
	}
	scale, err := strconv.Atoi(raw)
	if err != nil || scale < 1 {
		return 1
	}
	if scale > 10 {
		return 10
	}
	return scale
}

func startWireServerWithArgs(t *testing.T, path string, extraArgs ...string) (string, *exec.Cmd) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	args := append([]string{"serve", path, "-listen", "127.0.0.1:0"}, extraArgs...)
	cmd := exec.CommandContext(ctx, godbBinary, args...)
	stderr, err := cmd.StderrPipe()
	mustOK(t, err)
	mustOK(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	reader := bufio.NewReader(stderr)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("waiting for listen address: %v", err)
		}
		if strings.Contains(line, "server listening") {
			for _, field := range strings.Fields(line) {
				if addr, ok := strings.CutPrefix(field, "addr="); ok {
					go io.Copy(io.Discard, reader)
					return addr, cmd
				}
			}
		}
	}
}

func TestSQLTortureHotspotDisconnectStormAndPinnedSnapshots(t *testing.T) {
	scale := tortureScale(t)
	accounts := 200
	hotAccounts := 10
	hotWriters := 10
	transfersPerWriter := 12 * scale
	bullies := 6
	pinnedReaders := 4
	fastReaders := 6
	if testing.Short() {
		hotWriters = 6
		transfersPerWriter = 6
		bullies = 3
		pinnedReaders = 2
		fastReaders = 3
	}

	path := filepath.Join(t.TempDir(), "torture_hotspot.db")
	wantTotal := seedBankDatabase(t, path, accounts, 1000)
	wantTotalStr := strconv.FormatInt(wantTotal, 10)
	wantCountStr := strconv.Itoa(accounts)

	addr, cmd := startWireServerWithArgs(t, path, "-max-conns", "128")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		writersWG    sync.WaitGroup
		auxWG        sync.WaitGroup
		errCh        = make(chan error, hotWriters+bullies+pinnedReaders+fastReaders)
		nextSeq      atomic.Int64
		commits      atomic.Int64
		conflicts    atomic.Int64
		abruptDrops  atomic.Int64
		pinnedChecks atomic.Int64
		fastChecks   atomic.Int64
	)
	recordErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}

	// 恶霸断连协程：开启写事务拿锁后直接强断 TCP，验证服务端及时回滚并释放写锁不死锁
	for b := range bullies {
		auxWG.Go(func() {
			rng := seededRand(int64(7000 + b*19))
			for ctx.Err() == nil {
				conn, err := dialWireErr(addr, 10*time.Second)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					recordErr(fmt.Errorf("bully %d dial: %w", b, err))
					return
				}
				target := rng.Intn(hotAccounts) + 1
				sql := fmt.Sprintf("BEGIN; UPDATE accounts SET balance = -999999 WHERE id = %d", target)
				_, _ = queryWireRowsErr(conn, sql)
				_ = conn.Close()
				abruptDrops.Add(1)
				time.Sleep(2 * time.Millisecond)
			}
		})
	}

	// 长快照钉子户：在写风暴期间长时间固定旧快照，断言账本计数与余额总和完全可重复读
	for p := range pinnedReaders {
		auxWG.Go(func() {
			conn, err := dialWireErr(addr, 30*time.Second)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				recordErr(fmt.Errorf("pinned %d dial: %w", p, err))
				return
			}
			defer conn.Close()

			for ctx.Err() == nil {
				if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
					recordErr(err)
					return
				}
				if res, err := queryWireRowsErr(conn, "BEGIN"); err != nil || res.code != "" || res.state != "T" {
					recordErr(fmt.Errorf("pinned %d BEGIN: res=%+v err=%v", p, res, err))
					return
				}
				s1, err := queryWireRowsErr(conn, "SELECT SUM(balance), COUNT(*) FROM accounts")
				if err != nil || s1.code != "" || len(s1.rows) != 1 || s1.rows[0][0] != wantTotalStr || s1.rows[0][1] != wantCountStr {
					recordErr(fmt.Errorf("pinned %d snapshot1: res=%+v err=%v", p, s1, err))
					return
				}
				l1, err := queryWireRowsErr(conn, "SELECT COUNT(*) FROM ledger")
				if err != nil || l1.code != "" || len(l1.rows) != 1 {
					recordErr(fmt.Errorf("pinned %d ledger1: res=%+v err=%v", p, l1, err))
					return
				}

				// 在固定快照上执行分析查询并跨越多笔外部提交
				if jRes, err := queryWireRowsErr(conn, "SELECT a.group_id, COUNT(*), SUM(a.balance) FROM accounts a GROUP BY a.group_id ORDER BY a.group_id"); err != nil || jRes.code != "" {
					recordErr(fmt.Errorf("pinned %d group by: res=%+v err=%v", p, jRes, err))
					return
				}
				time.Sleep(5 * time.Millisecond)

				s2, err := queryWireRowsErr(conn, "SELECT SUM(balance), COUNT(*) FROM accounts")
				if err != nil || s2.code != "" || len(s2.rows) != 1 || s2.rows[0][0] != wantTotalStr || s2.rows[0][1] != wantCountStr {
					recordErr(fmt.Errorf("pinned %d snapshot2: res=%+v err=%v", p, s2, err))
					return
				}
				l2, err := queryWireRowsErr(conn, "SELECT COUNT(*) FROM ledger")
				if err != nil || l2.code != "" || len(l2.rows) != 1 || l2.rows[0][0] != l1.rows[0][0] {
					recordErr(fmt.Errorf("pinned %d phantom read: before=%+v after=%+v err=%v", p, l1.rows, l2.rows, err))
					return
				}
				if fin, err := queryWireRowsErr(conn, "COMMIT"); err != nil || fin.code != "" || fin.state != "I" {
					recordErr(fmt.Errorf("pinned %d COMMIT: res=%+v err=%v", p, fin, err))
					return
				}
				pinnedChecks.Add(1)
			}
		})
	}

	for r := range fastReaders {
		auxWG.Go(func() {
			conn, err := dialWireErr(addr, 30*time.Second)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				recordErr(fmt.Errorf("fast %d dial: %w", r, err))
				return
			}
			defer conn.Close()

			for ctx.Err() == nil {
				if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
					recordErr(err)
					return
				}
				res, err := queryWireRowsErr(conn, "SELECT SUM(balance), COUNT(*) FROM accounts")
				if err != nil || res.code != "" || len(res.rows) != 1 || res.rows[0][0] != wantTotalStr || res.rows[0][1] != wantCountStr {
					recordErr(fmt.Errorf("fast %d conservation mismatch: res=%+v err=%v", r, res, err))
					return
				}
				fastChecks.Add(1)
			}
		})
	}

	// 10 个热点写协程集中争抢 1..10 号热点账户
	for w := range hotWriters {
		writersWG.Go(func() {
			conn, err := dialWireErr(addr, 30*time.Second)
			if err != nil {
				recordErr(fmt.Errorf("hot writer %d dial: %w", w, err))
				return
			}
			defer conn.Close()

			rng := seededRand(int64(3000 + w*41))
			done := 0
			for done < transfersPerWriter && ctx.Err() == nil {
				if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
					recordErr(err)
					return
				}
				src := rng.Intn(hotAccounts) + 1
				dst := rng.Intn(hotAccounts) + 1
				if src == dst {
					dst = (dst % hotAccounts) + 1
				}
				delta := int64(rng.Intn(15) + 1)
				seq := nextSeq.Add(1)

				sql := fmt.Sprintf(
					"BEGIN; UPDATE accounts SET balance = balance - %d, rev = rev + 1 WHERE id = %d; "+
						"UPDATE accounts SET balance = balance + %d, rev = rev + 1 WHERE id = %d; "+
						"INSERT INTO ledger VALUES (%d, %d, %d, %d); COMMIT",
					delta, src, delta, dst, seq, src, dst, delta,
				)
				res, err := queryWireRowsErr(conn, sql)
				if err != nil {
					recordErr(fmt.Errorf("hot writer %d query: %w", w, err))
					return
				}
				if res.code == "40001" {
					conflicts.Add(1)
					if rb, err := queryWireRowsErr(conn, "ROLLBACK"); err != nil || rb.code != "" || rb.state != "I" {
						recordErr(fmt.Errorf("hot writer %d rollback: res=%+v err=%v", w, rb, err))
						return
					}
					continue
				}
				if res.code != "" || res.state != "I" {
					recordErr(fmt.Errorf("hot writer %d unexpected: %+v", w, res))
					return
				}
				commits.Add(1)
				done++
			}
		})
	}

	writersWG.Wait()
	cancel()
	auxWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	wantCommits := int64(hotWriters * transfersPerWriter)
	if commits.Load() != wantCommits {
		t.Fatalf("hotspot commits = %d, want %d", commits.Load(), wantCommits)
	}
	if abruptDrops.Load() == 0 || pinnedChecks.Load() == 0 || fastChecks.Load() == 0 {
		t.Fatalf("insufficient chaos activity: drops=%d pinned=%d fast=%d", abruptDrops.Load(), pinnedChecks.Load(), fastChecks.Load())
	}
	t.Logf("hotspot chaos: commits=%d conflicts=%d abrupt_drops=%d pinned_snapshots=%d fast_reads=%d",
		commits.Load(), conflicts.Load(), abruptDrops.Load(), pinnedChecks.Load(), fastChecks.Load())

	mustOK(t, cmd.Process.Signal(syscall.SIGTERM))
	mustOK(t, cmd.Wait())

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()
	auditSQLBankAndIndexes(t, reopened, accounts, wantTotal, wantCommits)
}

func TestSQLTortureTinyBufferPoolThrashing(t *testing.T) {
	scale := tortureScale(t)
	seedRows := 1500 * scale
	writers := 8
	opsPerWriter := 25 * scale
	readers := 12
	if testing.Short() {
		seedRows = 600
		writers = 4
		opsPerWriter = 10
		readers = 6
	}

	path := filepath.Join(t.TempDir(), "torture_tiny_pool.db")
	// 极小缓存：仅 24 页分 8 片（每片 3 页），强迫高并发读写持续发生跨分片淘汰与重载
	store, err := paged.CreateStoreWithOptions(path, physical.Options{
		BufferPoolPages:       24,
		BufferPoolShards:      8,
		GroupCommitDelay:      time.Millisecond,
		GroupCommitMaxBatch:   32,
		DisableAutoCheckpoint: true,
	})
	mustOK(t, err)
	defer func() {
		if store != nil {
			mustOK(t, store.Close())
		}
	}()

	setupEng := newSQLEngine(store, true)
	for _, ddl := range []string{
		"CREATE TABLE docs (id INT PRIMARY KEY, group_id INT NOT NULL, score INT NOT NULL, payload TEXT NOT NULL)",
		"CREATE INDEX idx_docs_group_score ON docs (group_id, score)",
		"CREATE INDEX idx_docs_score ON docs (score)",
		"CREATE TABLE groups (id INT PRIMARY KEY, name TEXT NOT NULL)",
	} {
		_, err := setupEng.execAuto(ddl)
		mustOK(t, err)
	}

	widePayload := strings.Repeat("x", 220)
	mustOK(t, store.Batch(func(tx access.Txn) error {
		gTbl, err := store.GetTableByName(tx, "groups")
		if err != nil {
			return err
		}
		dTbl, err := store.GetTableByName(tx, "docs")
		if err != nil {
			return err
		}
		for g := 0; g < 20; g++ {
			if _, err := store.Insert(tx, gTbl.ID, datum.Row{datum.IntValue(int64(g)), datum.TextValue(fmt.Sprintf("grp-%d", g))}); err != nil {
				return err
			}
		}
		for i := 1; i <= seedRows; i++ {
			if _, err := store.Insert(tx, dTbl.ID, datum.Row{
				datum.IntValue(int64(i)),
				datum.IntValue(int64(i % 20)),
				datum.IntValue(int64((i * 7919) % 10000)),
				datum.TextValue(fmt.Sprintf("%05d-%s", i, widePayload)),
			}); err != nil {
				return err
			}
		}
		return nil
	}))

	before := store.Stats()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		writersWG sync.WaitGroup
		readersWG sync.WaitGroup
		errCh     = make(chan error, writers+readers)
		nextID    atomic.Int64
		readOps   atomic.Int64
	)
	nextID.Store(int64(seedRows + 1))
	recordErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}

	mgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, mgr)
	comp := interpreter.NewInterpreter()
	opt := interpreter.NewOptimizer()

	for r := range readers {
		readersWG.Go(func() {
			rng := seededRand(int64(5000 + r*29))
			for ctx.Err() == nil {
				g := rng.Intn(20)
				queries := []string{
					fmt.Sprintf("SELECT id, score FROM docs WHERE group_id = %d AND score >= 1000 AND score <= 8000 ORDER BY score LIMIT 15", g),
					fmt.Sprintf("SELECT d.id, g.name, d.score FROM docs d INNER JOIN groups g ON d.group_id = g.id WHERE d.group_id = %d ORDER BY d.score DESC LIMIT 10", g),
				}
				for _, sql := range queries {
					txn, err := mgr.Begin()
					if err != nil {
						recordErr(err)
						return
					}
					stmt, err := comp.Compile(sql, txn.CatalogView())
					if err != nil {
						_ = mgr.Rollback(txn)
						recordErr(err)
						return
					}
					p, err := opt.Optimize(stmt.(plan.Plan), txn.CatalogView())
					if err != nil {
						_ = mgr.Rollback(txn)
						recordErr(err)
						return
					}
					if _, err := exec.Execute(txn, p); err != nil {
						_ = mgr.Rollback(txn)
						recordErr(err)
						return
					}
					_ = mgr.Rollback(txn)
					readOps.Add(1)
				}
			}
		})
	}

	var insertedCount atomic.Int64
	for w := range writers {
		writersWG.Go(func() {
			for range opsPerWriter {
				id := nextID.Add(1)
				if err := store.Batch(func(tx access.Txn) error {
					tbl, err := store.GetTableByName(tx, "docs")
					if err != nil {
						return err
					}
					_, err = store.Insert(tx, tbl.ID, datum.Row{
						datum.IntValue(id),
						datum.IntValue(id % 20),
						datum.IntValue((id * 104729) % 10000),
						datum.TextValue(fmt.Sprintf("%05d-%s", id, widePayload)),
					})
					return err
				}); err != nil {
					recordErr(fmt.Errorf("tiny pool writer %d: %w", w, err))
					return
				}
				insertedCount.Add(1)
			}
		})
	}

	writersWG.Wait()
	cancel()
	readersWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	after := store.Stats()
	evictions := after.Evictions - before.Evictions
	misses := after.Misses - before.Misses
	hits := after.Hits - before.Hits
	if evictions < 50 || misses == 0 || hits == 0 {
		t.Fatalf("expected heavy tiny-pool thrashing: evictions=%d misses=%d hits=%d", evictions, misses, hits)
	}
	t.Logf("tiny pool thrashing (24 pages/8 shards): evictions=%d hits=%d misses=%d read_ops=%d inserts=%d",
		evictions, hits, misses, readOps.Load(), insertedCount.Load())

	mustOK(t, store.Close())
	store = nil

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()

	eng := newSQLEngine(reopened, true)
	res, err := eng.execAuto("SELECT COUNT(*) FROM docs")
	mustOK(t, err)
	wantRows := int64(seedRows) + insertedCount.Load()
	if len(res.Rows) != 1 || res.Rows[0][0].Int != wantRows {
		t.Fatalf("docs count after reopen = %+v, want %d", res.Rows, wantRows)
	}
	tx, err := reopened.Begin()
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Rollback(tx))
	}()
	tbl, err := reopened.GetTableByName(tx, "docs")
	mustOK(t, err)
	rows, err := records(reopened, tx, tbl.ID)
	mustOK(t, err)
	mustOK(t, assertIndexConsistency(reopened, tx, tbl, rows))
}

func TestSQLTortureRepeatedSIGKILLCrashLoop(t *testing.T) {
	scale := tortureScale(t)
	rounds := 5
	accounts := 400
	commitsPerRound := 12 * scale
	if testing.Short() {
		rounds = 3
		accounts = 150
		commitsPerRound = 6
	}

	path := filepath.Join(t.TempDir(), "torture_crashloop.db")
	wantTotal := seedBankDatabase(t, path, accounts, 1000)
	wantTotalStr := strconv.FormatInt(wantTotal, 10)
	wantCountStr := strconv.Itoa(accounts)

	rng := seededRand(20261207)
	var totalConfirmed int64
	var nextSeq int64

	// 连续多轮 SIGKILL 强杀并直接拉起 godb serve 自动恢复（中间不做手工 checkpoint）
	for round := 1; round <= rounds; round++ {
		addr, cmd := startWireServer(t, path)

		verifyConn, err := dialWireErr(addr, 15*time.Second)
		mustOK(t, err)
		sumRes, err := queryWireRowsErr(verifyConn, "SELECT SUM(balance), COUNT(*) FROM accounts")
		mustOK(t, err)
		if sumRes.code != "" || len(sumRes.rows) != 1 || sumRes.rows[0][0] != wantTotalStr || sumRes.rows[0][1] != wantCountStr {
			t.Fatalf("round %d recovery conservation mismatch: %+v", round, sumRes)
		}
		ledgerRes, err := queryWireRowsErr(verifyConn, "SELECT COUNT(*) FROM ledger")
		mustOK(t, err)
		if ledgerRes.code != "" || len(ledgerRes.rows) != 1 || ledgerRes.rows[0][0] != strconv.FormatInt(totalConfirmed, 10) {
			t.Fatalf("round %d recovery ledger count = %+v, want %d", round, ledgerRes, totalConfirmed)
		}
		dirtyCheck, err := queryWireRowsErr(verifyConn, "SELECT COUNT(*) FROM ledger WHERE seq >= 900000")
		mustOK(t, err)
		if dirtyCheck.code != "" || len(dirtyCheck.rows) != 1 || dirtyCheck.rows[0][0] != "0" {
			t.Fatalf("round %d leaked uncommitted rows: %+v", round, dirtyCheck)
		}

		for range commitsPerRound {
			nextSeq++
			src := rng.Intn(accounts) + 1
			dst := rng.Intn(accounts) + 1
			if src == dst {
				dst = (dst % accounts) + 1
			}
			delta := int64(rng.Intn(30) + 1)
			sql := fmt.Sprintf(
				"BEGIN; UPDATE accounts SET balance = balance - %d, rev = rev + 1 WHERE id = %d; "+
					"UPDATE accounts SET balance = balance + %d, rev = rev + 1 WHERE id = %d; "+
					"INSERT INTO ledger VALUES (%d, %d, %d, %d); COMMIT",
				delta, src, delta, dst, nextSeq, src, dst, delta,
			)
			res, err := queryWireRowsErr(verifyConn, sql)
			mustOK(t, err)
			if res.code != "" || res.state != "I" {
				t.Fatalf("round %d commit seq=%d failed: %+v", round, nextSeq, res)
			}
			totalConfirmed++
		}

		// 挂起未提交大事务后立刻 SIGKILL
		dirtyConn, err := dialWireErr(addr, 15*time.Second)
		mustOK(t, err)
		dirtySQL := fmt.Sprintf(
			"BEGIN; UPDATE accounts SET balance = -1 WHERE id <= 40; INSERT INTO ledger VALUES (%d, 1, 2, 777)",
			900000+round,
		)
		dirtyRes, err := queryWireRowsErr(dirtyConn, dirtySQL)
		mustOK(t, err)
		if dirtyRes.code != "" || dirtyRes.state != "T" {
			t.Fatalf("round %d dirty txn failed: %+v", round, dirtyRes)
		}

		mustOK(t, cmd.Process.Signal(syscall.SIGKILL))
		_ = cmd.Wait()
		_ = verifyConn.Close()
		_ = dirtyConn.Close()
	}

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()
	auditSQLBankAndIndexes(t, reopened, accounts, wantTotal, totalConfirmed)
	t.Logf("crash loop survived %d consecutive SIGKILLs with %d durable commits preserved", rounds, totalConfirmed)
}

func TestSQLTortureConcurrentOnlineDDL(t *testing.T) {
	scale := tortureScale(t)
	ddlCycles := 6 * scale
	readers := 10
	dmlWriters := 4
	if testing.Short() {
		ddlCycles = 3
		readers = 6
		dmlWriters = 2
	}

	path := filepath.Join(t.TempDir(), "torture_online_ddl.db")
	store, err := paged.CreateStore(path)
	mustOK(t, err)
	defer func() {
		if store != nil {
			mustOK(t, store.Close())
		}
	}()

	setupEng := newSQLEngine(store, true)
	for _, ddl := range []string{
		"CREATE TABLE items (id INT PRIMARY KEY, group_id INT NOT NULL, val INT NOT NULL, note TEXT)",
		"CREATE INDEX idx_items_group ON items (group_id)",
		"CREATE TABLE tags (id INT PRIMARY KEY, label TEXT NOT NULL)",
	} {
		_, err := setupEng.execAuto(ddl)
		mustOK(t, err)
	}
	mustOK(t, store.Batch(func(tx access.Txn) error {
		tTbl, err := store.GetTableByName(tx, "tags")
		if err != nil {
			return err
		}
		iTbl, err := store.GetTableByName(tx, "items")
		if err != nil {
			return err
		}
		for g := 1; g <= 10; g++ {
			if _, err := store.Insert(tx, tTbl.ID, datum.Row{datum.IntValue(int64(g)), datum.TextValue(fmt.Sprintf("tag-%d", g))}); err != nil {
				return err
			}
		}
		for i := 1; i <= 300; i++ {
			if _, err := store.Insert(tx, iTbl.ID, datum.Row{
				datum.IntValue(int64(i)),
				datum.IntValue(int64((i % 10) + 1)),
				datum.IntValue(int64(i * 3)),
				datum.TextValue("seed"),
			}); err != nil {
				return err
			}
		}
		return nil
	}))

	mgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, mgr)
	comp := interpreter.NewInterpreter()
	opt := interpreter.NewOptimizer()

	runSQL := func(sql string) error {
		txn, err := mgr.Begin()
		if err != nil {
			return err
		}
		stmt, err := comp.Compile(sql, txn.CatalogView())
		if err != nil {
			_ = mgr.Rollback(txn)
			return err
		}
		p, err := opt.Optimize(stmt.(plan.Plan), txn.CatalogView())
		if err != nil {
			_ = mgr.Rollback(txn)
			return err
		}
		if _, err := exec.Execute(txn, p); err != nil {
			_ = mgr.Rollback(txn)
			return err
		}
		return mgr.Commit(txn)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		ddlWG         sync.WaitGroup
		workersWG     sync.WaitGroup
		errCh         = make(chan error, 1+readers+dmlWriters)
		nextID        atomic.Int64
		readSuccesses atomic.Int64
		dmlSuccesses  atomic.Int64
		ddlSteps      atomic.Int64
	)
	nextID.Store(1000)
	recordErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}

	isExpectedConcurrencyErr := func(err error) bool {
		return errors.Is(err, dberr.ErrTxnConflict) || errors.Is(err, dberr.ErrSchemaConflict)
	}

	for r := range readers {
		workersWG.Go(func() {
			g := (r % 10) + 1
			queries := []string{
				fmt.Sprintf("SELECT id, val FROM items WHERE group_id = %d ORDER BY val LIMIT 10", g),
				fmt.Sprintf("SELECT i.id, t.label, i.val FROM items i INNER JOIN tags t ON i.group_id = t.id WHERE t.id = %d ORDER BY i.id LIMIT 10", g),
			}
			for ctx.Err() == nil {
				for _, sql := range queries {
					err := runSQL(sql)
					if err != nil && !isExpectedConcurrencyErr(err) {
						recordErr(fmt.Errorf("ddl reader %d %q: %w", r, sql, err))
						return
					}
					if err == nil {
						readSuccesses.Add(1)
					}
				}
			}
		})
	}

	for w := range dmlWriters {
		workersWG.Go(func() {
			rng := seededRand(int64(8000 + w*17))
			for ctx.Err() == nil {
				var sql string
				if rng.Intn(2) == 0 {
					id := nextID.Add(1)
					sql = fmt.Sprintf("INSERT INTO items (id, group_id, val, note) VALUES (%d, %d, %d, 'live')", id, (id%10)+1, id%500)
				} else {
					target := rng.Intn(300) + 1
					sql = fmt.Sprintf("UPDATE items SET val = val + 1 WHERE id = %d", target)
				}
				err := runSQL(sql)
				if err != nil && !isExpectedConcurrencyErr(err) {
					recordErr(fmt.Errorf("ddl dml writer %d %q: %w", w, sql, err))
					return
				}
				if err == nil {
					dmlSuccesses.Add(1)
				}
			}
		})
	}

	ddlWG.Go(func() {
		steps := []string{
			"CREATE INDEX idx_items_val ON items (val)",
			"ALTER TABLE items ADD COLUMN extra INT NOT NULL DEFAULT 7",
			"ALTER TABLE items RENAME COLUMN extra TO bonus",
			"DROP INDEX idx_items_val",
			"ALTER TABLE items DROP COLUMN bonus",
		}
		for range ddlCycles {
			for _, ddl := range steps {
				for {
					err := runSQL(ddl)
					if err == nil {
						ddlSteps.Add(1)
						break
					}
					if isExpectedConcurrencyErr(err) {
						time.Sleep(time.Millisecond)
						continue
					}
					recordErr(fmt.Errorf("online DDL %q: %w", ddl, err))
					return
				}
			}
		}
	})

	ddlWG.Wait()
	cancel()
	workersWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if readSuccesses.Load() == 0 || dmlSuccesses.Load() == 0 {
		t.Fatalf("expected concurrent reads and DML during DDL: reads=%d dml=%d", readSuccesses.Load(), dmlSuccesses.Load())
	}
	t.Logf("online DDL storm: ddl_steps=%d concurrent_reads=%d concurrent_dml=%d",
		ddlSteps.Load(), readSuccesses.Load(), dmlSuccesses.Load())

	mustOK(t, store.Close())
	store = nil

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()
	tx, err := reopened.Begin()
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Rollback(tx))
	}()
	tbl, err := reopened.GetTableByName(tx, "items")
	mustOK(t, err)
	if len(tbl.Columns) != 4 {
		t.Fatalf("items schema columns after DDL cycles = %d, want 4", len(tbl.Columns))
	}
	rows, err := records(reopened, tx, tbl.ID)
	mustOK(t, err)
	mustOK(t, assertIndexConsistency(reopened, tx, tbl, rows))
}

func TestSQLTortureIdempotentUniqueContentionAndCausalHistory(t *testing.T) {
	scale := tortureScale(t)
	rounds := 15 * scale
	contenders := 10
	accounts := 100
	causalReaders := 4
	if testing.Short() {
		rounds = 6
		contenders = 6
		accounts = 50
		causalReaders = 2
	}

	path := filepath.Join(t.TempDir(), "torture_idempotent.db")
	wantTotal := seedBankDatabase(t, path, accounts, 1000)
	store, err := paged.OpenStore(path)
	mustOK(t, err)
	eng := newSQLEngine(store, true)
	_, err = eng.execAuto("CREATE TABLE unique_orders (id INT PRIMARY KEY, order_no TEXT UNIQUE NOT NULL, src INT NOT NULL, dst INT NOT NULL, delta INT NOT NULL)")
	mustOK(t, err)
	mustOK(t, store.Close())

	addr, cmd := startWireServerWithArgs(t, path, "-max-conns", "128")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		readersWG    sync.WaitGroup
		errCh        = make(chan error, causalReaders+contenders)
		causalChecks atomic.Int64
	)
	recordErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}

	// 因果一致性核对协程：单快照内同时查 accounts(SUM(balance), SUM(rev)) 与 unique_orders(COUNT(*))
	// 每笔成功订单严格使 rev 增加 2 且总余额守恒，因此 SUM(rev) == 2 * COUNT(unique_orders) 必须恒成立
	for r := range causalReaders {
		readersWG.Go(func() {
			conn, err := dialWireErr(addr, 30*time.Second)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				recordErr(fmt.Errorf("causal reader %d dial: %w", r, err))
				return
			}
			defer conn.Close()

			var lastOrders int64
			for ctx.Err() == nil {
				if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
					recordErr(err)
					return
				}
				if res, err := queryWireRowsErr(conn, "BEGIN"); err != nil || res.code != "" || res.state != "T" {
					recordErr(fmt.Errorf("causal reader %d BEGIN: res=%+v err=%v", r, res, err))
					return
				}
				acctRes, err := queryWireRowsErr(conn, "SELECT SUM(balance), SUM(rev) FROM accounts")
				if err != nil || acctRes.code != "" || len(acctRes.rows) != 1 {
					recordErr(fmt.Errorf("causal reader %d accounts: res=%+v err=%v", r, acctRes, err))
					return
				}
				ordRes, err := queryWireRowsErr(conn, "SELECT COUNT(*) FROM unique_orders")
				if err != nil || ordRes.code != "" || len(ordRes.rows) != 1 {
					recordErr(fmt.Errorf("causal reader %d orders: res=%+v err=%v", r, ordRes, err))
					return
				}
				if fin, err := queryWireRowsErr(conn, "COMMIT"); err != nil || fin.code != "" || fin.state != "I" {
					recordErr(fmt.Errorf("causal reader %d COMMIT: res=%+v err=%v", r, fin, err))
					return
				}

				gotTotal, err := strconv.ParseInt(acctRes.rows[0][0], 10, 64)
				if err != nil {
					recordErr(err)
					return
				}
				gotRev, err := strconv.ParseInt(acctRes.rows[0][1], 10, 64)
				if err != nil {
					recordErr(err)
					return
				}
				gotOrders, err := strconv.ParseInt(ordRes.rows[0][0], 10, 64)
				if err != nil {
					recordErr(err)
					return
				}
				if gotTotal != wantTotal {
					recordErr(fmt.Errorf("causal reader %d total=%d, want %d", r, gotTotal, wantTotal))
					return
				}
				if gotRev != 2*gotOrders {
					recordErr(fmt.Errorf("causal tearing: SUM(rev)=%d != 2*COUNT(unique_orders)=%d", gotRev, 2*gotOrders))
					return
				}
				if gotOrders < lastOrders {
					recordErr(fmt.Errorf("non-monotonic order count: %d < %d", gotOrders, lastOrders))
					return
				}
				lastOrders = gotOrders
				causalChecks.Add(1)
			}
		})
	}

	conns := make([]io.Closer, contenders)
	rawConns := make([]interface {
		SetDeadline(time.Time) error
	}, contenders)
	wireConns := make([]func(string) (wireRowsResult, error), contenders)
	for i := range contenders {
		c, err := dialWireErr(addr, 30*time.Second)
		mustOK(t, err)
		conns[i] = c
		rawConns[i] = c
		conn := c
		wireConns[i] = func(sql string) (wireRowsResult, error) {
			return queryWireRowsErr(conn, sql)
		}
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()

	var nextOrderID atomic.Int64
	rng := seededRand(424242)

	for round := 1; round <= rounds; round++ {
		orderNo := fmt.Sprintf("ORD-IDEMPOTENT-%04d", round)
		src := rng.Intn(accounts) + 1
		dst := rng.Intn(accounts) + 1
		if src == dst {
			dst = (dst % accounts) + 1
		}
		delta := int64(rng.Intn(20) + 1)

		start := make(chan struct{})
		var (
			wg        sync.WaitGroup
			winners   atomic.Int64
			dupErrors atomic.Int64
		)

		for c := range contenders {
			wg.Go(func() {
				<-start
				for {
					if err := rawConns[c].SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
						recordErr(err)
						return
					}
					oid := nextOrderID.Add(1)
					sql := fmt.Sprintf(
						"BEGIN; INSERT INTO unique_orders VALUES (%d, '%s', %d, %d, %d); "+
							"UPDATE accounts SET balance = balance - %d, rev = rev + 1 WHERE id = %d; "+
							"UPDATE accounts SET balance = balance + %d, rev = rev + 1 WHERE id = %d; COMMIT",
						oid, orderNo, src, dst, delta, delta, src, delta, dst,
					)
					res, err := wireConns[c](sql)
					if err != nil {
						recordErr(fmt.Errorf("round %d contender %d: %w", round, c, err))
						return
					}
					if res.code == "" && res.state == "I" {
						winners.Add(1)
						return
					}
					if res.code == "40001" {
						if rb, err := wireConns[c]("ROLLBACK"); err != nil || rb.code != "" || rb.state != "I" {
							recordErr(fmt.Errorf("round %d contender %d 40001 rollback: res=%+v err=%v", round, c, rb, err))
							return
						}
						continue
					}
					if res.code == "23505" {
						if rb, err := wireConns[c]("ROLLBACK"); err != nil || rb.code != "" || rb.state != "I" {
							recordErr(fmt.Errorf("round %d contender %d 23505 rollback: res=%+v err=%v", round, c, rb, err))
							return
						}
						dupErrors.Add(1)
						return
					}
					recordErr(fmt.Errorf("round %d contender %d unexpected SQLSTATE: %+v", round, c, res))
					return
				}
			})
		}

		close(start)
		wg.Wait()

		if ctx.Err() != nil {
			break
		}
		if winners.Load() != 1 || dupErrors.Load() != int64(contenders-1) {
			t.Fatalf("round %d idempotent race violated: winners=%d dupErrors=%d, want 1 and %d",
				round, winners.Load(), dupErrors.Load(), contenders-1)
		}
	}

	cancel()
	readersWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if causalChecks.Load() == 0 {
		t.Fatal("expected causal history checks during contention")
	}
	t.Logf("idempotent contention: rounds=%d contenders=%d causal_snapshots=%d", rounds, contenders, causalChecks.Load())

	mustOK(t, cmd.Process.Signal(syscall.SIGTERM))
	mustOK(t, cmd.Wait())

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()
	checkEng := newSQLEngine(reopened, true)
	res, err := checkEng.execAuto("SELECT COUNT(*) FROM unique_orders")
	mustOK(t, err)
	if len(res.Rows) != 1 || res.Rows[0][0].Int != int64(rounds) {
		t.Fatalf("unique_orders count = %+v, want %d", res.Rows, rounds)
	}
	auditSQLBankAndIndexes(t, reopened, accounts, wantTotal, 0)
}

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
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

func seedBankDatabase(t *testing.T, path string, accounts int, initialBalance int64) int64 {
	t.Helper()
	store, err := paged.CreateStore(path)
	mustOK(t, err)
	eng := newSQLEngine(store, true)
	for _, ddl := range []string{
		"CREATE TABLE accounts (id INT PRIMARY KEY, group_id INT NOT NULL, balance INT NOT NULL, rev INT NOT NULL, code TEXT UNIQUE NOT NULL)",
		"CREATE INDEX idx_accounts_group_bal ON accounts (group_id, balance)",
		"CREATE INDEX idx_accounts_bal ON accounts (balance)",
		"CREATE TABLE ledger (seq INT PRIMARY KEY, src INT NOT NULL, dst INT NOT NULL, delta INT NOT NULL)",
	} {
		_, err := eng.execAuto(ddl)
		mustOK(t, err)
	}
	mustOK(t, store.Batch(func(tx access.Txn) error {
		tbl, err := store.GetTableByName(tx, "accounts")
		if err != nil {
			return err
		}
		for i := 1; i <= accounts; i++ {
			if _, err := store.Insert(tx, tbl.ID, datum.Row{
				datum.IntValue(int64(i)),
				datum.IntValue(int64(i % 20)),
				datum.IntValue(initialBalance),
				datum.IntValue(0),
				datum.TextValue(fmt.Sprintf("acct-%05d", i)),
			}); err != nil {
				return err
			}
		}
		return nil
	}))
	mustOK(t, store.Close())
	return int64(accounts) * initialBalance
}

func TestSQLServeHighConcurrencySWMRAndConflicts(t *testing.T) {
	accounts := 1000
	readers := 12
	writers := 4
	transfersPerWriter := 25
	if testing.Short() {
		accounts = 200
		readers = 6
		writers = 3
		transfersPerWriter = 10
	}
	const initialBalance int64 = 1000

	path := filepath.Join(t.TempDir(), "serve_swmr.db")
	wantTotal := seedBankDatabase(t, path, accounts, initialBalance)
	wantTotalStr := strconv.FormatInt(wantTotal, 10)
	wantCountStr := strconv.Itoa(accounts)

	addr, cmd := startWireServer(t, path)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		writersWG      sync.WaitGroup
		readersWG      sync.WaitGroup
		errCh          = make(chan error, readers+writers)
		committedCount atomic.Int64
		conflictCount  atomic.Int64
		readSnapshots  atomic.Int64
		nextSeq        atomic.Int64
	)

	recordErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}

	for r := range readers {
		readersWG.Go(func() {
			conn, err := dialWireErr(addr, 20*time.Second)
			if err != nil {
				recordErr(fmt.Errorf("reader %d dial: %w", r, err))
				return
			}
			defer conn.Close()

			groupID := r % 20
			for ctx.Err() == nil {
				if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
					recordErr(err)
					return
				}
				res, err := queryWireRowsErr(conn, "BEGIN")
				if err != nil || res.code != "" || res.state != "T" {
					recordErr(fmt.Errorf("reader %d BEGIN: res=%+v err=%v", r, res, err))
					return
				}

				sum1, err := queryWireRowsErr(conn, "SELECT SUM(balance), COUNT(*) FROM accounts")
				if err != nil || sum1.code != "" || len(sum1.rows) != 1 || sum1.rows[0][0] != wantTotalStr || sum1.rows[0][1] != wantCountStr {
					recordErr(fmt.Errorf("reader %d first snapshot mismatch: res=%+v err=%v want=(%s,%s)", r, sum1, err, wantTotalStr, wantCountStr))
					return
				}

				rangeSQL := fmt.Sprintf("SELECT id, balance FROM accounts WHERE group_id = %d AND balance >= 0 ORDER BY balance LIMIT 5", groupID)
				rRes, err := queryWireRowsErr(conn, rangeSQL)
				if err != nil || rRes.code != "" || len(rRes.rows) == 0 {
					recordErr(fmt.Errorf("reader %d range query: res=%+v err=%v", r, rRes, err))
					return
				}

				joinSQL := "SELECT a.id, l.delta FROM accounts a INNER JOIN ledger l ON a.id = l.src ORDER BY a.id DESC LIMIT 5"
				jRes, err := queryWireRowsErr(conn, joinSQL)
				if err != nil || jRes.code != "" {
					recordErr(fmt.Errorf("reader %d join query: res=%+v err=%v", r, jRes, err))
					return
				}

				// 同一快照事务内二次汇总必须与首次完全一致，且总余额恒守恒
				sum2, err := queryWireRowsErr(conn, "SELECT SUM(balance), COUNT(*) FROM accounts")
				if err != nil || sum2.code != "" || len(sum2.rows) != 1 || sum2.rows[0][0] != wantTotalStr || sum2.rows[0][1] != wantCountStr {
					recordErr(fmt.Errorf("reader %d second snapshot mismatch: res=%+v err=%v", r, sum2, err))
					return
				}

				fin, err := queryWireRowsErr(conn, "COMMIT")
				if err != nil || fin.code != "" || fin.state != "I" {
					recordErr(fmt.Errorf("reader %d COMMIT: res=%+v err=%v", r, fin, err))
					return
				}
				readSnapshots.Add(1)
			}
		})
	}

	for w := range writers {
		writersWG.Go(func() {
			conn, err := dialWireErr(addr, 20*time.Second)
			if err != nil {
				recordErr(fmt.Errorf("writer %d dial: %w", w, err))
				return
			}
			defer conn.Close()

			rng := seededRand(int64(1000 + w*37))
			done := 0
			for done < transfersPerWriter && ctx.Err() == nil {
				if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
					recordErr(err)
					return
				}
				src := rng.Intn(accounts) + 1
				dst := rng.Intn(accounts) + 1
				if src == dst {
					dst = (dst % accounts) + 1
				}
				delta := int64(rng.Intn(25) + 1)
				seq := nextSeq.Add(1)

				beginRes, err := queryWireRowsErr(conn, "BEGIN")
				if err != nil || beginRes.code != "" || beginRes.state != "T" {
					recordErr(fmt.Errorf("writer %d BEGIN: res=%+v err=%v", w, beginRes, err))
					return
				}
				sql := fmt.Sprintf(
					"UPDATE accounts SET balance = balance - %d, rev = rev + 1 WHERE id = %d; "+
						"UPDATE accounts SET balance = balance + %d, rev = rev + 1 WHERE id = %d; "+
						"INSERT INTO ledger VALUES (%d, %d, %d, %d); COMMIT",
					delta, src, delta, dst, seq, src, dst, delta,
				)
				res, err := queryWireRowsErr(conn, sql)
				if err != nil {
					recordErr(fmt.Errorf("writer %d transfer: %w", w, err))
					return
				}
				if res.code == "40001" {
					conflictCount.Add(1)
					if res.state != "E" {
						recordErr(fmt.Errorf("writer %d conflict state = %q, want E", w, res.state))
						return
					}
					probe, err := queryWireRowsErr(conn, "SELECT 1")
					if err != nil || probe.code != "25P02" || probe.state != "E" {
						recordErr(fmt.Errorf("writer %d aborted probe = %+v err=%v, want 25P02/E", w, probe, err))
						return
					}
					rb, err := queryWireRowsErr(conn, "ROLLBACK")
					if err != nil || rb.code != "" || rb.state != "I" {
						recordErr(fmt.Errorf("writer %d ROLLBACK: res=%+v err=%v", w, rb, err))
						return
					}
					continue
				}
				if res.code != "" || res.state != "I" {
					recordErr(fmt.Errorf("writer %d unexpected result: %+v", w, res))
					return
				}
				committedCount.Add(1)
				done++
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

	wantCommits := int64(writers * transfersPerWriter)
	if committedCount.Load() != wantCommits {
		t.Fatalf("committed transfers = %d, want %d", committedCount.Load(), wantCommits)
	}
	if readSnapshots.Load() == 0 {
		t.Fatal("expected concurrent reader snapshots during writes")
	}
	t.Logf("serve concurrency: commits=%d conflicts=%d reader_snapshots=%d", committedCount.Load(), conflictCount.Load(), readSnapshots.Load())

	mustOK(t, cmd.Process.Signal(syscall.SIGTERM))
	mustOK(t, cmd.Wait())

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()
	auditSQLBankAndIndexes(t, reopened, accounts, wantTotal, wantCommits)
}

func TestSQLGroupCommitAndBufferPoolShowcase(t *testing.T) {
	writers := 16
	commitsPerWriter := 10
	readers := 8
	if testing.Short() {
		writers = 8
		commitsPerWriter = 6
		readers = 4
	}

	path := filepath.Join(t.TempDir(), "group_commit_sql.db")
	store, err := paged.CreateStoreWithOptions(path, physical.Options{
		BufferPoolPages:       512,
		BufferPoolShards:      16,
		GroupCommitDelay:      3 * time.Millisecond,
		GroupCommitMaxBatch:   64,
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
		"CREATE TABLE events (id INT PRIMARY KEY, group_id INT NOT NULL, score INT NOT NULL)",
		"CREATE INDEX idx_events_group_score ON events (group_id, score)",
		"CREATE TABLE groups (id INT PRIMARY KEY, label TEXT NOT NULL)",
	} {
		_, err := setupEng.execAuto(ddl)
		mustOK(t, err)
	}
	mustOK(t, store.Batch(func(tx access.Txn) error {
		gTbl, err := store.GetTableByName(tx, "groups")
		if err != nil {
			return err
		}
		eTbl, err := store.GetTableByName(tx, "events")
		if err != nil {
			return err
		}
		for g := 1; g <= 16; g++ {
			if _, err := store.Insert(tx, gTbl.ID, datum.Row{datum.IntValue(int64(g)), datum.TextValue(fmt.Sprintf("g-%d", g))}); err != nil {
				return err
			}
		}
		for i := 1; i <= 200; i++ {
			if _, err := store.Insert(tx, eTbl.ID, datum.Row{
				datum.IntValue(int64(i)),
				datum.IntValue(int64((i % 16) + 1)),
				datum.IntValue(int64((i * 37) % 1000)),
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
		start     = make(chan struct{})
		readOps   atomic.Int64
	)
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

	runSQLWithRetry := func(sql string) (*execution.ExecResult, error) {
		for {
			txn, err := mgr.Begin()
			if err != nil {
				return nil, err
			}
			stmt, err := comp.Compile(sql, txn.CatalogView())
			if err != nil {
				_ = mgr.Rollback(txn)
				return nil, err
			}
			p, err := opt.Optimize(stmt.(plan.Plan), txn.CatalogView())
			if err != nil {
				_ = mgr.Rollback(txn)
				return nil, err
			}
			res, err := exec.Execute(txn, p)
			if err != nil {
				_ = mgr.Rollback(txn)
				if errors.Is(err, dberr.ErrTxnConflict) {
					continue
				}
				return nil, err
			}
			if err := mgr.Commit(txn); err != nil {
				if errors.Is(err, dberr.ErrTxnConflict) {
					continue
				}
				return nil, err
			}
			return res, nil
		}
	}

	for r := range readers {
		readersWG.Go(func() {
			<-start
			groupID := (r % 16) + 1
			rangeSQL := fmt.Sprintf("SELECT id, score FROM events WHERE group_id = %d ORDER BY score LIMIT 10", groupID)
			joinSQL := fmt.Sprintf("SELECT g.label, e.score FROM groups g INNER JOIN events e ON g.id = e.group_id WHERE g.id = %d ORDER BY e.score DESC LIMIT 5", groupID)
			for ctx.Err() == nil {
				if _, err := runSQLWithRetry(rangeSQL); err != nil {
					recordErr(fmt.Errorf("reader %d range: %w", r, err))
					return
				}
				if _, err := runSQLWithRetry(joinSQL); err != nil {
					recordErr(fmt.Errorf("reader %d join: %w", r, err))
					return
				}
				readOps.Add(2)
			}
		})
	}

	for w := range writers {
		writersWG.Go(func() {
			<-start
			for seq := range commitsPerWriter {
				id := int64(1000 + w*commitsPerWriter + seq)
				groupID := (id % 16) + 1
				score := (id * 97) % 1000
				if err := store.Batch(func(tx access.Txn) error {
					tbl, err := store.GetTableByName(tx, "events")
					if err != nil {
						return err
					}
					_, err = store.Insert(tx, tbl.ID, datum.Row{
						datum.IntValue(id),
						datum.IntValue(groupID),
						datum.IntValue(score),
					})
					return err
				}); err != nil {
					recordErr(fmt.Errorf("writer %d seq %d: %w", w, seq, err))
					return
				}
			}
		})
	}

	close(start)
	writersWG.Wait()
	cancel()
	readersWG.Wait()

	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	after := store.Stats()
	flushedCommits := after.FlushedCommits - before.FlushedCommits
	flushBatches := after.FlushBatches - before.FlushBatches
	wantWrites := uint64(writers * commitsPerWriter)
	if flushedCommits < wantWrites {
		t.Fatalf("flushedCommits = %d, want >= %d", flushedCommits, wantWrites)
	}
	if flushBatches == 0 || flushedCommits <= flushBatches {
		t.Fatalf("expected Group Commit coalescing: commits=%d batches=%d", flushedCommits, flushBatches)
	}
	hits := after.Hits - before.Hits
	misses := after.Misses - before.Misses
	if hits <= misses {
		t.Fatalf("expected Buffer Pool hits > misses under concurrent SQL reads: hits=%d misses=%d", hits, misses)
	}
	t.Logf("SQL GroupCommit & BufferPool: commits=%d batches=%d (%.2f commits/flush) hits=%d misses=%d read_ops=%d",
		flushedCommits, flushBatches, float64(flushedCommits)/float64(flushBatches), hits, misses, readOps.Load())

	mustOK(t, store.Close())
	store = nil

	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()

	eng := newSQLEngine(reopened, true)
	res, err := eng.execAuto("SELECT COUNT(*) FROM events")
	mustOK(t, err)
	wantRows := int64(200 + writers*commitsPerWriter)
	if len(res.Rows) != 1 || res.Rows[0][0].Int != wantRows {
		t.Fatalf("event count after reopen = %+v, want %d", res.Rows, wantRows)
	}
	tx, err := reopened.Begin()
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Rollback(tx))
	}()
	tbl, err := reopened.GetTableByName(tx, "events")
	mustOK(t, err)
	rows, err := records(reopened, tx, tbl.ID)
	mustOK(t, err)
	mustOK(t, assertIndexConsistency(reopened, tx, tbl, rows))
}

func TestSQLCrashRecoverySIGKILLAndIndexAudit(t *testing.T) {
	accounts := 1000
	targetCommits := 40
	if testing.Short() {
		accounts = 300
		targetCommits = 15
	}
	const initialBalance int64 = 1000

	dir := t.TempDir()
	path := filepath.Join(dir, "crash_sigkill.db")
	wantTotal := seedBankDatabase(t, path, accounts, initialBalance)

	addr, cmd := startWireServer(t, path)

	writerConn, err := dialWireErr(addr, 20*time.Second)
	mustOK(t, err)
	defer writerConn.Close()

	rng := seededRand(9991)
	var confirmedCommits int64
	for seq := 1; seq <= targetCommits; seq++ {
		src := rng.Intn(accounts) + 1
		dst := rng.Intn(accounts) + 1
		if src == dst {
			dst = (dst % accounts) + 1
		}
		delta := int64(rng.Intn(20) + 1)
		sql := fmt.Sprintf(
			"BEGIN; UPDATE accounts SET balance = balance - %d, rev = rev + 1 WHERE id = %d; "+
				"UPDATE accounts SET balance = balance + %d, rev = rev + 1 WHERE id = %d; "+
				"INSERT INTO ledger VALUES (%d, %d, %d, %d); COMMIT",
			delta, src, delta, dst, seq, src, dst, delta,
		)
		res, err := queryWireRowsErr(writerConn, sql)
		mustOK(t, err)
		if res.code != "" || res.state != "I" {
			t.Fatalf("commit %d failed: %+v", seq, res)
		}
		confirmedCommits++
	}

	// 制造一笔正在进行中且持有大量未提交修改的显式事务，随即 SIGKILL 强杀服务进程
	dirtyConn, err := dialWireErr(addr, 20*time.Second)
	mustOK(t, err)
	defer dirtyConn.Close()
	uncommitted, err := queryWireRowsErr(dirtyConn, "BEGIN; UPDATE accounts SET balance = 0 WHERE id <= 100; INSERT INTO ledger VALUES (999999, 1, 2, 500)")
	mustOK(t, err)
	if uncommitted.code != "" || uncommitted.state != "T" {
		t.Fatalf("uncommitted txn setup failed: %+v", uncommitted)
	}

	mustOK(t, cmd.Process.Signal(syscall.SIGKILL))
	_ = cmd.Wait()

	// 通过 godb CLI 触发崩溃恢复并核对 SQL 层结果
	cliCheck := runCLI(t, dir, "", path, "-mode", "csv", "-c",
		"SELECT SUM(balance) AS total, COUNT(*) AS cnt FROM accounts;\nSELECT COUNT(*) AS cnt FROM ledger;\nSELECT COUNT(*) AS cnt FROM ledger WHERE seq = 999999;\n")
	cliOK(t, cliCheck)
	wantCLI := fmt.Sprintf("total,cnt\n%d,%d\ncnt\n%d\ncnt\n0\n",
		wantTotal, accounts, confirmedCommits)
	if cliCheck.out != wantCLI {
		t.Fatalf("post-SIGKILL CLI audit mismatch:\ngot:\n%s\nwant:\n%s", cliCheck.out, wantCLI)
	}

	// 打开底层存储做全量 B+ Tree 索引一致性 + SQL 全表与索引扫描交叉核对
	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer func() {
		mustOK(t, reopened.Close())
	}()
	auditSQLBankAndIndexes(t, reopened, accounts, wantTotal, confirmedCommits)
}

func auditSQLBankAndIndexes(t *testing.T, store *paged.Store, wantAccounts int, wantTotal, minLedger int64) {
	t.Helper()
	tx, err := store.Begin()
	mustOK(t, err)
	schemas, err := store.ListTables(tx)
	mustOK(t, err)
	for _, schema := range schemas {
		rows, err := records(store, tx, schema.ID)
		mustOK(t, err)
		mustOK(t, assertIndexConsistency(store, tx, schema, rows))
	}
	mustOK(t, store.Rollback(tx))

	eng := newSQLEngine(store, true)
	sumRes, err := eng.execAuto("SELECT SUM(balance), COUNT(*) FROM accounts")
	mustOK(t, err)
	if len(sumRes.Rows) != 1 || sumRes.Rows[0][0].Int != wantTotal || sumRes.Rows[0][1].Int != int64(wantAccounts) {
		t.Fatalf("accounts aggregate = %+v, want (%d, %d)", sumRes.Rows, wantTotal, wantAccounts)
	}

	ledgerRes, err := eng.execAuto("SELECT COUNT(*) FROM ledger")
	mustOK(t, err)
	if len(ledgerRes.Rows) != 1 || ledgerRes.Rows[0][0].Int < minLedger {
		t.Fatalf("ledger count = %+v, want >= %d", ledgerRes.Rows, minLedger)
	}

	// 通过复合索引 (group_id, balance) 分组扫描再汇总，必须与全表扫描总和/总行数 100% 吻合
	var indexedCount, indexedSum int64
	for g := range 20 {
		sql := fmt.Sprintf("SELECT id, balance FROM accounts WHERE group_id = %d ORDER BY balance", g)
		res, err := eng.execAuto(sql)
		mustOK(t, err)
		var prev int64 = -1 << 62
		for _, row := range res.Rows {
			bal := row[1].Int
			if bal < prev {
				t.Fatalf("group %d composite index scan out of order: %d < %d", g, bal, prev)
			}
			prev = bal
			indexedCount++
			indexedSum += bal
		}
	}
	if indexedCount != int64(wantAccounts) || indexedSum != wantTotal {
		t.Fatalf("indexed sum mismatch: got count=%d sum=%d, want count=%d sum=%d",
			indexedCount, indexedSum, wantAccounts, wantTotal)
	}

	// 验证二级索引 (balance) 范围查询与全表扫描计数一致
	optRange, err := eng.execAuto("SELECT COUNT(*) FROM accounts WHERE balance >= 0")
	mustOK(t, err)
	unoptEng := newSQLEngine(store, false)
	seqRange, err := unoptEng.execAuto("SELECT COUNT(*) FROM accounts WHERE balance >= 0")
	mustOK(t, err)
	if !sameRow(optRange.Rows[0], seqRange.Rows[0]) {
		t.Fatalf("index range count %+v != seq scan count %+v", optRange.Rows[0], seqRange.Rows[0])
	}
}

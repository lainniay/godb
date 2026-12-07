package e2e_test

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

type sqlEngine struct {
	store    access.DataAccess
	mgr      execution.TxnManager
	exec     execution.Executor
	comp     interpreter.Interpreter
	opt      interpreter.Optimizer
	optimize bool
}

func newSQLEngine(store access.DataAccess, optimize bool) *sqlEngine {
	mgr := execution.NewTxnManager(store)
	return &sqlEngine{
		store:    store,
		mgr:      mgr,
		exec:     execution.NewExecutor(store, mgr),
		comp:     interpreter.NewInterpreter(),
		opt:      interpreter.NewOptimizer(),
		optimize: optimize,
	}
}

func (e *sqlEngine) execInTxn(txn execution.TxnContext, sql string) (*execution.ExecResult, error) {
	stmt, err := e.comp.Compile(sql, txn.CatalogView())
	if err != nil {
		return nil, err
	}
	p, ok := stmt.(plan.Plan)
	if !ok {
		return nil, fmt.Errorf("unexpected statement type %T for %q", stmt, sql)
	}
	if e.optimize {
		p, err = e.opt.Optimize(p, txn.CatalogView())
		if err != nil {
			return nil, err
		}
	}
	return e.exec.Execute(txn, p)
}

func (e *sqlEngine) execAuto(sql string) (*execution.ExecResult, error) {
	txn, err := e.mgr.Begin()
	if err != nil {
		return nil, err
	}
	res, err := e.execInTxn(txn, sql)
	if err != nil {
		_ = e.mgr.Rollback(txn)
		return nil, err
	}
	if err := e.mgr.Commit(txn); err != nil {
		return nil, err
	}
	return res, nil
}

type sqlDiffHarness struct {
	t           testing.TB
	dbPath      string
	pagedStore  *paged.Store
	pagedEng    *sqlEngine
	mvpEng      *sqlEngine
	nextUserID  int64
	nextOrderID int64
	extraIndex  bool
	extraCol    bool
}

func newSQLDiffHarness(t testing.TB) *sqlDiffHarness {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sql_diff.db")
	store, err := paged.CreateStore(path)
	mustOK(t, err)
	h := &sqlDiffHarness{
		t:           t,
		dbPath:      path,
		pagedStore:  store,
		pagedEng:    newSQLEngine(store, true),
		mvpEng:      newSQLEngine(mvp.NewStore(), false),
		nextUserID:  1,
		nextOrderID: 1,
	}
	t.Cleanup(func() {
		if h.pagedStore != nil {
			if err := h.pagedStore.Close(); err != nil {
				t.Error(err)
			}
		}
	})

	for _, ddl := range []string{
		"CREATE TABLE users (id INT PRIMARY KEY, group_id INT NOT NULL, score FLOAT, tag TEXT, active BOOL)",
		"CREATE INDEX idx_users_tag_score ON users (tag, score)",
		"CREATE INDEX idx_users_group ON users (group_id)",
		"CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, ts INT NOT NULL, amount INT, note TEXT)",
		"CREATE INDEX idx_orders_user_ts ON orders (user_id, ts)",
		"CREATE INDEX idx_orders_amount ON orders (amount)",
	} {
		h.mustMatchAuto(ddl, true)
	}

	seedUsers := []string{
		"INSERT INTO users VALUES (1, 1, 10.0, 'A', TRUE), (2, 1, NULL, 'A', FALSE), (3, 2, 20.5, 'B', TRUE), (4, 2, 20.0, 'B', NULL), (5, 3, -5.5, NULL, FALSE), (6, 1, 10.0, 'A', TRUE)",
		"INSERT INTO orders VALUES (1, 1, 10, 10, 'init'), (2, 1, 20, NULL, 'null_amt'), (3, 1, 20, 20, 'tie_ts'), (4, 2, 15, 20, 'match_float'), (5, 2, 30, -5, NULL), (6, 3, 25, 0, 'zero')",
	}
	for _, stmt := range seedUsers {
		h.mustMatchAuto(stmt, true)
	}
	h.nextUserID = 7
	h.nextOrderID = 7
	return h
}

func (h *sqlDiffHarness) reopenPaged() {
	h.t.Helper()
	mustOK(h.t, h.pagedStore.Checkpoint())
	mustOK(h.t, h.pagedStore.Close())
	h.pagedStore = nil

	reopened, err := paged.OpenStore(h.dbPath)
	mustOK(h.t, err)
	h.pagedStore = reopened
	h.pagedEng = newSQLEngine(reopened, true)
	h.auditPagedIndexes()
}

func (h *sqlDiffHarness) auditPagedIndexes() {
	h.t.Helper()
	tx, err := h.pagedStore.Begin()
	mustOK(h.t, err)
	defer func() {
		mustOK(h.t, h.pagedStore.Rollback(tx))
	}()
	schemas, err := h.pagedStore.ListTables(tx)
	mustOK(h.t, err)
	for _, schema := range schemas {
		rows, err := records(h.pagedStore, tx, schema.ID)
		mustOK(h.t, err)
		mustOK(h.t, assertIndexConsistency(h.pagedStore, tx, schema, rows))
	}
}

func (h *sqlDiffHarness) mustMatchAuto(sql string, ordered bool, orderCheck ...orderSpec) {
	h.t.Helper()
	mvpRes, mvpErr := h.mvpEng.execAuto(sql)
	pagedRes, pagedErr := h.pagedEng.execAuto(sql)
	compareSQLResults(h.t, sql, mvpRes, mvpErr, pagedRes, pagedErr, ordered, orderCheck)
}

func (h *sqlDiffHarness) runExplicitTxn(stmts []string, commit bool) {
	h.t.Helper()
	mvpTxn, err := h.mvpEng.mgr.Begin()
	mustOK(h.t, err)
	pagedTxn, err := h.pagedEng.mgr.Begin()
	mustOK(h.t, err)

	aborted := false
	for _, sql := range stmts {
		mvpRes, mvpErr := h.mvpEng.execInTxn(mvpTxn, sql)
		pagedRes, pagedErr := h.pagedEng.execInTxn(pagedTxn, sql)
		compareSQLResults(h.t, sql, mvpRes, mvpErr, pagedRes, pagedErr, false, nil)
		if mvpErr != nil {
			aborted = true
			probe := "SELECT COUNT(*) FROM orders"
			_, mErr := h.mvpEng.execInTxn(mvpTxn, probe)
			_, pErr := h.pagedEng.execInTxn(pagedTxn, probe)
			if !errors.Is(mErr, dberr.ErrTxnAborted) || !errors.Is(pErr, dberr.ErrTxnAborted) {
				h.t.Fatalf("after abort on %q: mvpErr=%v pagedErr=%v, want ErrTxnAborted", sql, mErr, pErr)
			}
			break
		}
	}

	if commit && !aborted {
		mustOK(h.t, h.mvpEng.mgr.Commit(mvpTxn))
		mustOK(h.t, h.pagedEng.mgr.Commit(pagedTxn))
	} else {
		mustOK(h.t, h.mvpEng.mgr.Rollback(mvpTxn))
		mustOK(h.t, h.pagedEng.mgr.Rollback(pagedTxn))
	}
}

type orderSpec struct {
	col  int
	desc bool
}

func compareSQLResults(t testing.TB, sql string, mvpRes *execution.ExecResult, mvpErr error, pagedRes *execution.ExecResult, pagedErr error, ordered bool, orderCheck []orderSpec) {
	t.Helper()
	if (mvpErr == nil) != (pagedErr == nil) {
		t.Fatalf("SQL %q error mismatch: mvpErr=%v pagedErr=%v", sql, mvpErr, pagedErr)
	}
	if mvpErr != nil {
		if !sameSQLError(mvpErr, pagedErr) {
			t.Fatalf("SQL %q error kind mismatch: mvpErr=%v pagedErr=%v", sql, mvpErr, pagedErr)
		}
		return
	}
	if mvpRes.RowsAffected != pagedRes.RowsAffected {
		t.Fatalf("SQL %q RowsAffected mismatch: mvp=%d paged=%d", sql, mvpRes.RowsAffected, pagedRes.RowsAffected)
	}
	if len(mvpRes.Rows) != len(pagedRes.Rows) {
		t.Fatalf("SQL %q row count mismatch: mvp=%d paged=%d\nmvp=%+v\npaged=%+v", sql, len(mvpRes.Rows), len(pagedRes.Rows), mvpRes.Rows, pagedRes.Rows)
	}
	if len(orderCheck) > 0 {
		assertMonotonicRows(t, sql, "paged", pagedRes.Rows, orderCheck)
		assertMonotonicRows(t, sql, "mvp", mvpRes.Rows, orderCheck)
	}
	if ordered {
		for i := range mvpRes.Rows {
			if !sameSQLRow(mvpRes.Rows[i], pagedRes.Rows[i]) {
				t.Fatalf("SQL %q row %d mismatch:\nmvp  =%+v\npaged=%+v", sql, i, mvpRes.Rows[i], pagedRes.Rows[i])
			}
		}
		return
	}
	mvpSorted := canonicalSortRows(mvpRes.Rows)
	pagedSorted := canonicalSortRows(pagedRes.Rows)
	for i := range mvpSorted {
		if !sameSQLRow(mvpSorted[i], pagedSorted[i]) {
			t.Fatalf("SQL %q multiset mismatch at %d:\nmvp  =%+v\npaged=%+v", sql, i, mvpSorted[i], pagedSorted[i])
		}
	}
}

func sameSQLError(a, b error) bool {
	sentinels := []error{
		dberr.ErrDuplicateKey,
		dberr.ErrNotNullViolation,
		dberr.ErrTxnAborted,
		dberr.ErrTableNotFound,
		dberr.ErrColumnNotFound,
		dberr.ErrTypeMismatch,
		dberr.ErrSchemaConflict,
		dberr.ErrSchemaMismatch,
		dberr.ErrIndexNotFound,
	}
	for _, s := range sentinels {
		if errors.Is(a, s) || errors.Is(b, s) {
			return errors.Is(a, s) && errors.Is(b, s)
		}
	}
	return a.Error() == b.Error()
}

func sameSQLValue(a, b datum.Value) bool {
	if a.Type != b.Type {
		return false
	}
	if a.Type == datum.TypeFloat {
		if a.Float == b.Float || (math.IsNaN(a.Float) && math.IsNaN(b.Float)) {
			return true
		}
		scale := max(1.0, max(math.Abs(a.Float), math.Abs(b.Float)))
		return math.Abs(a.Float-b.Float) <= 1e-9*scale
	}
	return sameValue(a, b)
}

func sameSQLRow(a, b datum.Row) bool {
	return slices.EqualFunc(a, b, sameSQLValue)
}

func canonicalSortRows(rows []datum.Row) []datum.Row {
	cloned := make([]datum.Row, len(rows))
	for i, r := range rows {
		cloned[i] = r.Clone()
	}
	slices.SortFunc(cloned, compareCanonicalRow)
	return cloned
}

func compareCanonicalRow(a, b datum.Row) int {
	n := min(len(a), len(b))
	for i := range n {
		if c := compareCanonicalValue(a[i], b[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

func compareCanonicalValue(a, b datum.Value) int {
	if a.IsNull() && b.IsNull() {
		return 0
	}
	if a.IsNull() {
		return 1
	}
	if b.IsNull() {
		return -1
	}
	if a.Type != b.Type {
		return cmp.Compare(a.Type, b.Type)
	}
	switch a.Type {
	case datum.TypeInt:
		return cmp.Compare(a.Int, b.Int)
	case datum.TypeFloat:
		return cmp.Compare(a.Float, b.Float)
	case datum.TypeText:
		return strings.Compare(a.Text, b.Text)
	case datum.TypeBool:
		if a.Bool == b.Bool {
			return 0
		}
		if a.Bool {
			return 1
		}
		return -1
	default:
		return 0
	}
}

func assertMonotonicRows(t testing.TB, sql, engine string, rows []datum.Row, specs []orderSpec) {
	t.Helper()
	for i := 1; i < len(rows); i++ {
		prev, cur := rows[i-1], rows[i]
		for _, spec := range specs {
			lv, rv := prev[spec.col], cur[spec.col]
			var order int
			switch {
			case lv.IsNull() && rv.IsNull():
				order = 0
			case lv.IsNull():
				order = 1
			case rv.IsNull():
				order = -1
			default:
				order = compareCanonicalValue(lv, rv)
				if spec.desc {
					order = -order
				}
			}
			if order > 0 {
				t.Fatalf("%s SQL %q violated ORDER BY at row %d: prev=%+v cur=%+v", engine, sql, i, prev, cur)
			}
			if order < 0 {
				break
			}
		}
	}
}

type byteEntropy struct {
	data []byte
	pos  int
}

func (e *byteEntropy) nextByte() byte {
	if len(e.data) == 0 {
		return 0
	}
	b := e.data[e.pos%len(e.data)]
	e.pos++
	return b
}

func (e *byteEntropy) intn(n int) int {
	if n <= 1 {
		return 0
	}
	v := (int(e.nextByte()) << 8) | int(e.nextByte())
	return v % n
}

func (h *sqlDiffHarness) executeStep(e *byteEntropy) {
	tags := []string{"'A'", "'B'", "'C'", "NULL"}
	scores := []string{"10.0", "20.0", "20.5", "-5.5", "0.0", "NULL"}
	bools := []string{"TRUE", "FALSE", "NULL"}
	amounts := []string{"0", "10", "20", "30", "-5", "NULL"}

	pickTag := func() string {
		return tags[e.intn(len(tags))]
	}
	pickNonNullTag := func() string {
		return tags[e.intn(3)]
	}
	pickScore := func() string {
		return scores[e.intn(len(scores))]
	}
	pickBool := func() string {
		return bools[e.intn(len(bools))]
	}
	pickAmount := func() string {
		return amounts[e.intn(len(amounts))]
	}

	switch e.intn(16) {
	case 0:
		id := h.nextUserID
		if e.intn(6) == 0 && id > 1 {
			id = int64(e.intn(int(id-1)) + 1)
		} else {
			h.nextUserID++
		}
		groupID := e.intn(4) + 1
		sql := fmt.Sprintf("INSERT INTO users (id, group_id, score, tag, active) VALUES (%d, %d, %s, %s, %s)",
			id, groupID, pickScore(), pickTag(), pickBool())
		h.mustMatchAuto(sql, true)

	case 1:
		id := h.nextOrderID
		if e.intn(6) == 0 && id > 1 {
			id = int64(e.intn(int(id-1)) + 1)
		} else {
			h.nextOrderID++
		}
		userID := e.intn(5) + 1
		ts := (e.intn(8) + 1) * 5
		sql := fmt.Sprintf("INSERT INTO orders (id, user_id, ts, amount, note) VALUES (%d, %d, %d, %s, %s)",
			id, userID, ts, pickAmount(), pickTag())
		h.mustMatchAuto(sql, true)

	case 2:
		userID := e.intn(4) + 1
		delta := e.intn(7) - 3
		sql := fmt.Sprintf("UPDATE orders SET amount = amount + %d, ts = ts + 1 WHERE user_id = %d AND ts >= 10", delta, userID)
		h.mustMatchAuto(sql, true)

	case 3:
		lo := e.intn(4) * 10
		sql := fmt.Sprintf("DELETE FROM orders WHERE amount < %d AND id > 6", lo)
		h.mustMatchAuto(sql, true)

	case 4:
		offset := h.nextOrderID + 50
		h.nextOrderID += 60
		userID := e.intn(3) + 1
		sql := fmt.Sprintf("INSERT INTO orders (id, user_id, ts, amount, note) SELECT id + %d, user_id, ts + 5, amount, note FROM orders WHERE user_id = %d AND id <= 6",
			offset, userID)
		h.mustMatchAuto(sql, true)

	case 5:
		sql := fmt.Sprintf("SELECT id, tag, score FROM users WHERE tag = %s ORDER BY id", pickNonNullTag())
		h.mustMatchAuto(sql, true)

	case 6:
		userID := e.intn(4) + 1
		lo := e.intn(4) * 10
		hi := lo + (e.intn(4)+1)*10
		sql := fmt.Sprintf("SELECT id, user_id, ts, amount FROM orders WHERE user_id = %d AND ts >= %d AND ts <= %d ORDER BY ts", userID, lo, hi)
		h.mustMatchAuto(sql, false, orderSpec{col: 2, desc: false})

	case 7:
		userID := e.intn(4) + 1
		bound := (e.intn(4) + 1) * 10
		op := ">"
		if e.intn(2) == 0 {
			op = "<"
		}
		sql := fmt.Sprintf("SELECT id, user_id, ts FROM orders WHERE user_id = %d AND ts %s %d ORDER BY user_id, ts", userID, op, bound)
		h.mustMatchAuto(sql, false, orderSpec{col: 1}, orderSpec{col: 2})

	case 8:
		limit := e.intn(5) + 1
		offset := e.intn(3)
		sql := fmt.Sprintf("SELECT id, user_id, ts FROM orders ORDER BY id LIMIT %d OFFSET %d", limit, offset)
		h.mustMatchAuto(sql, true)

	case 9:
		limit := e.intn(5) + 1
		offset := e.intn(3)
		sql := fmt.Sprintf("SELECT id, score, tag FROM users ORDER BY score DESC, id ASC LIMIT %d OFFSET %d", limit, offset)
		h.mustMatchAuto(sql, true)

	case 10:
		joinKind := "INNER JOIN"
		if e.intn(2) == 0 {
			joinKind = "LEFT JOIN"
		}
		minAmt := e.intn(3)*10 - 10
		sql := fmt.Sprintf("SELECT u.id, o.id, o.amount FROM users u %s orders o ON u.id = o.user_id AND o.amount >= %d ORDER BY u.id, o.id", joinKind, minAmt)
		h.mustMatchAuto(sql, true)

	case 11:
		sql := "SELECT u.id, o.id, u.score, o.amount FROM users u INNER JOIN orders o ON u.score = o.amount ORDER BY u.id, o.id"
		h.mustMatchAuto(sql, true)

	case 12:
		minCnt := e.intn(3)
		sql := fmt.Sprintf("SELECT user_id, COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(ts), MAX(ts) FROM orders GROUP BY user_id HAVING COUNT(*) >= %d ORDER BY user_id", minCnt)
		h.mustMatchAuto(sql, true)

	case 13:
		sql := "SELECT id, score, active FROM users WHERE (score IS NULL OR score + 0.5 > 10) AND NOT (active = FALSE) ORDER BY id"
		h.mustMatchAuto(sql, true)

	case 14:
		mode := e.intn(3)
		id := h.nextOrderID
		h.nextOrderID++
		switch mode {
		case 0:
			h.runExplicitTxn([]string{
				fmt.Sprintf("INSERT INTO orders (id, user_id, ts, amount, note) VALUES (%d, 1, 15, 100, 'tx_ok')", id),
				fmt.Sprintf("UPDATE orders SET amount = amount + 5 WHERE id = %d", id),
			}, true)
		case 1:
			h.runExplicitTxn([]string{
				fmt.Sprintf("INSERT INTO orders (id, user_id, ts, amount, note) VALUES (%d, 1, 15, 200, 'tx_rb')", id),
				"DELETE FROM orders WHERE user_id = 1",
			}, false)
		default:
			h.runExplicitTxn([]string{
				fmt.Sprintf("INSERT INTO orders (id, user_id, ts, amount, note) VALUES (%d, 1, 15, 300, 'tx_ab')", id),
				"INSERT INTO orders (id, user_id, ts, amount, note) VALUES (1, 1, 15, 999, 'dup_pk')",
			}, true)
		}

	case 15:
		switch e.intn(3) {
		case 0:
			if !h.extraIndex {
				h.mustMatchAuto("CREATE INDEX idx_users_active ON users (active)", true)
				h.extraIndex = true
			} else {
				h.mustMatchAuto("DROP INDEX idx_users_active", true)
				h.extraIndex = false
			}
		case 1:
			if !h.extraCol {
				h.mustMatchAuto("ALTER TABLE users ADD COLUMN rank INT NOT NULL DEFAULT 1", true)
				h.extraCol = true
			} else {
				h.mustMatchAuto("ALTER TABLE users RENAME COLUMN rank TO level", true)
				h.mustMatchAuto("ALTER TABLE users DROP COLUMN level", true)
				h.extraCol = false
			}
		default:
			h.reopenPaged()
		}
	}
}

func (h *sqlDiffHarness) verifyFullTables() {
	h.t.Helper()
	h.mustMatchAuto("SELECT id, group_id, score, tag, active FROM users ORDER BY id", true)
	h.mustMatchAuto("SELECT id, user_id, ts, amount, note FROM orders ORDER BY id", true)
	h.auditPagedIndexes()
}

func TestSQLDifferentialOracle(t *testing.T) {
	steps := 120
	if testing.Short() {
		steps = 40
	}
	for _, seed := range []int64{7, 2026, 0x5a17} {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			rng := seededRand(seed)
			buf := make([]byte, steps*12)
			for i := range buf {
				buf[i] = byte(rng.Intn(256))
			}
			ent := &byteEntropy{data: buf}
			h := newSQLDiffHarness(t)
			for step := range steps {
				h.executeStep(ent)
				if step > 0 && step%40 == 0 {
					h.reopenPaged()
					h.verifyFullTables()
				}
			}
			h.reopenPaged()
			h.verifyFullTables()
		})
	}
}

func FuzzSQLDifferential(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 0, 6, 7, 10, 11, 14})
	f.Add([]byte{0, 5, 0, 6, 0, 7, 0, 14, 0, 2, 0, 15, 0, 2, 0, 10, 0, 11, 0, 12, 0, 13})
	f.Add([]byte{0, 2, 0, 4, 0, 3, 0, 14, 0, 1, 0, 15, 0, 1, 0, 8, 0, 9, 0, 15, 0, 2})
	f.Fuzz(func(t *testing.T, script []byte) {
		if len(script) == 0 {
			return
		}
		h := newSQLDiffHarness(t)
		ent := &byteEntropy{data: script}
		steps := min(max(len(script)/3, 8), 32)
		for range steps {
			h.executeStep(ent)
		}
		h.verifyFullTables()
	})
}

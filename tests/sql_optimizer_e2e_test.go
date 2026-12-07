package e2e_test

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
)

func TestSQLOptimizerExplainAndLargeDatasetPersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "optimizer_e2e.db")

	const totalRows = 2000
	setup := `
CREATE TABLE users (id INT PRIMARY KEY, group_id INT NOT NULL, score INT NOT NULL);
CREATE INDEX idx_users_score ON users (score);
CREATE TABLE events (id INT PRIMARY KEY, user_id INT NOT NULL, ts INT NOT NULL, amount INT NOT NULL);
CREATE INDEX idx_events_user_ts ON events (user_id, ts);
CREATE TABLE profiles (id INT PRIMARY KEY, tag TEXT, age INT);
CREATE INDEX idx_profiles_tag_age ON profiles (tag, age);
INSERT INTO profiles VALUES (1, 'vip', NULL), (2, 'vip', 20), (3, 'vip', 35), (4, 'std', 25);
`
	cliOK(t, runCLI(t, dir, "", path, "-c", setup))

	// 通过存储层批量写入 2000 行基础数据以加速黑盒准备，再全链路经由 godb CLI 验收
	store, err := paged.OpenStore(path)
	mustOK(t, err)
	mustOK(t, store.Batch(func(tx access.Txn) error {
		usersTbl, err := store.GetTableByName(tx, "users")
		if err != nil {
			return err
		}
		eventsTbl, err := store.GetTableByName(tx, "events")
		if err != nil {
			return err
		}
		for i := 1; i <= totalRows; i++ {
			groupID := int64(i % 40)
			score := int64((i * 7919) % totalRows)
			if _, err := store.Insert(tx, usersTbl.ID, datum.Row{
				datum.IntValue(int64(i)),
				datum.IntValue(groupID),
				datum.IntValue(score),
			}); err != nil {
				return err
			}
			eventUser := int64((i % 20) + 1)
			ts := int64(i * 10)
			amount := int64((i % 50) + 1)
			if _, err := store.Insert(tx, eventsTbl.ID, datum.Row{
				datum.IntValue(int64(i)),
				datum.IntValue(eventUser),
				datum.IntValue(ts),
				datum.IntValue(amount),
			}); err != nil {
				return err
			}
		}
		return nil
	}))
	mustOK(t, store.Close())

	explainCases := []struct {
		name      string
		sql       string
		mustHave  []string
		mustAvoid []string
	}{
		{
			name:      "composite_prefix_not_null_tail",
			sql:       "SELECT id, ts FROM events WHERE user_id = 7",
			mustHave:  []string{"IndexScan("},
			mustAvoid: []string{"SeqScan("},
		},
		{
			name:      "composite_prefix_range_ordered_no_sort",
			sql:       "SELECT id, ts FROM events WHERE user_id = 7 AND ts >= 1000 AND ts <= 5000 ORDER BY ts",
			mustHave:  []string{"IndexScan("},
			mustAvoid: []string{"Sort(", "SeqScan("},
		},
		{
			name:      "nullable_tail_guard_blocks_prefix",
			sql:       "SELECT id, age FROM profiles WHERE tag = 'vip' ORDER BY id",
			mustHave:  []string{"SeqScan("},
			mustAvoid: []string{"IndexScan("},
		},
		{
			name:      "ordered_scan_limit_rewrites_sort_seqscan",
			sql:       "SELECT id, score FROM users ORDER BY score LIMIT 10",
			mustHave:  []string{"Limit(", "IndexScan("},
			mustAvoid: []string{"Sort(", "SeqScan("},
		},
		{
			name:      "desc_limit_keeps_sort_for_topn_fusion",
			sql:       "SELECT id, score FROM users ORDER BY score DESC LIMIT 10 OFFSET 5",
			mustHave:  []string{"Limit(", "Sort("},
			mustAvoid: nil,
		},
	}

	for _, tc := range explainCases {
		t.Run("explain_"+tc.name, func(t *testing.T) {
			res := runCLI(t, dir, "", path, "-c", ".explain "+tc.sql)
			cliOK(t, res)
			assertContains(t, res.out, tc.mustHave...)
			for _, bad := range tc.mustAvoid {
				if strings.Contains(res.out, bad) {
					t.Fatalf("explain for %q should not contain %q:\n%s", tc.sql, bad, res.out)
				}
			}
		})
	}

	queries := []string{
		"SELECT id, age FROM profiles WHERE tag = 'vip' ORDER BY id;",
		"SELECT id, ts FROM events WHERE user_id = 7 AND ts >= 1000 AND ts <= 3000 ORDER BY ts;",
		"SELECT id, score FROM users ORDER BY score, id LIMIT 10;",
		"SELECT id, score FROM users ORDER BY score DESC, id ASC LIMIT 10 OFFSET 5;",
		"SELECT u.id, COUNT(*), SUM(e.amount) FROM users u INNER JOIN events e ON u.id = e.user_id WHERE u.id <= 10 GROUP BY u.id HAVING COUNT(*) > 50 ORDER BY u.id;",
	}
	script := strings.Join(queries, "\n")

	before := runCLI(t, dir, "", path, "-mode", "csv", "-c", script)
	cliOK(t, before)
	assertContains(t, before.out, "1,NULL\n2,20\n3,35\n")
	assertContains(t, before.out, "1,100,")

	// Checkpoint + Buffer Pool 统计校验 + 重新拉起进程验证持久化等价
	ckpt := runCLI(t, dir, "", path, "-c", "SELECT COUNT(*) FROM events WHERE user_id = 7;\n.checkpoint\n.stats\n")
	cliOK(t, ckpt)
	assertContains(t, ckpt.out, "wal_bytes: 0")
	assertPositiveStat(t, ckpt.out, "hits:")
	assertMissingFile(t, path+"-wal")

	after := runCLI(t, dir, "", path, "-mode", "csv", "-c", script)
	cliOK(t, after)
	if after.out != before.out {
		t.Fatalf("output changed after checkpoint & restart:\nbefore:\n%s\nafter:\n%s", before.out, after.out)
	}
}

func assertPositiveStat(t *testing.T, output, prefix string) {
	t.Helper()
	for _, line := range strings.Split(output, "\n") {
		if raw, ok := strings.CutPrefix(strings.TrimSpace(line), prefix); ok {
			val, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
			if err != nil {
				t.Fatalf("parse %s from %q: %v", prefix, line, err)
			}
			if val <= 0 {
				t.Fatalf("expected %s > 0, got %d\n%s", prefix, val, output)
			}
			return
		}
	}
	t.Fatalf("missing stat %q in:\n%s", prefix, fmt.Sprint(output))
}

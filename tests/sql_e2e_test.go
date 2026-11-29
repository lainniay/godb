//go:build e2esql

package e2e_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

func fixtureSQL(t *testing.T, name string) string {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("testdata", name))
	mustOK(t, err)
	return path
}

func sqlOutput(t *testing.T, result cliResult, want string) {
	t.Helper()
	cliOK(t, result)
	if result.out != want {
		t.Fatalf("stdout = %q, want %q", result.out, want)
	}
}

func TestSQLDDLCRUD(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ddl.db")
	sqlOutput(t, runCLI(t, dir, "", path, "-mode", "csv", "-f", fixtureSQL(t, "ddl_crud.sql")),
		"id,sku,qty\n1,甲,0\n2,B;2,5\n3,C3,9\nid,sku,stock,region\n1,甲,0,local\n2,B;2,7,local\n")
	assertMissingFile(t, path+"-wal")

	for _, failure := range []struct {
		name, sql string
		want      error
	}{
		{name: "primary_key", sql: "INSERT INTO products VALUES (1, 'new', 5, 'remote');", want: dberr.ErrDuplicateKey},
		{name: "unique_column", sql: "INSERT INTO products VALUES (3, '甲', 5, 'remote');", want: dberr.ErrDuplicateKey},
		{name: "not_null", sql: "INSERT INTO products VALUES (3, NULL, 5, 'remote');", want: dberr.ErrNotNullViolation},
	} {
		t.Run(failure.name, func(t *testing.T) {
			result := runCLI(t, dir, "", path, "-c", failure.sql)
			if result.code != 1 || result.out != "" {
				t.Fatalf("constraint result: %+v", result)
			}
			assertContains(t, result.diagnostic, failure.want.Error())
		})
	}
	catalog := runCLI(t, dir, "", path, "-c", ".tables\n.schema products")
	cliOK(t, catalog)
	if first, _, _ := strings.Cut(catalog.out, "\n"); first != "products" {
		t.Fatalf("catalog = %q", catalog.out)
	}
	assertContains(t, catalog.out, `CREATE TABLE "products"`, `"stock" INT NOT NULL DEFAULT 0`,
		`CREATE UNIQUE INDEX "product_region_sku" ON "products" ("region", "sku");`)
	for _, removed := range []string{"inventory", "disposable", `"note"`, `"qty"`} {
		if strings.Contains(catalog.out, removed) {
			t.Fatalf("catalog still contains %q\n%s", removed, catalog.out)
		}
	}
	sqlOutput(t, runCLI(t, dir, "SELECT id, sku, stock, region FROM products ORDER BY id;\n", path, "-mode", "csv"),
		"id,sku,stock,region\n1,甲,0,local\n2,B;2,7,local\n")
}

func TestSQLQueryAnalytics(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "analytics.db")
	// docs/development.md 规定 ASC 和 DESC 都将 NULL 排在末尾
	sqlOutput(t, runCLI(t, dir, "", path, "-mode", "csv", "-f", fixtureSQL(t, "query_analytics.sql")),
		"id\nid\n2\n3\n5\n6\n"+
			"id,name\n1,East\n2,East\n3,East\n4,West\n"+
			"id,name\n1,East\n2,East\n3,East\n4,West\n5,NULL\n6,NULL\n"+
			"dept,n,nn,total,average,low,high\n1,3,2,30,15,10,20\nNULL,2,1,5,5,5,5\n"+
			"id,amount\n1,20\n2,10\n5,5\n3,NULL\n6,NULL\nid,amount\n2,10\n1,20\n")

	const rangeQuery = "SELECT id, amount FROM sales WHERE amount >= 10 AND amount <= 25 ORDER BY amount"
	const wantRange = "id,amount\n2,10\n1,20\n"
	const indexDDL = `CREATE INDEX "sales_amount" ON "sales" ("amount");`
	catalog := runCLI(t, dir, "", path, "-c", ".schema sales")
	cliOK(t, catalog)
	assertContains(t, catalog.out, indexDDL)

	plan := runCLI(t, dir, "", path, "-c", ".explain "+rangeQuery)
	cliOK(t, plan)
	if !strings.Contains(plan.out, "IndexScan(") {
		assertContains(t, plan.out, "Filter(", "SeqScan(")
		t.Log("range query chose a filtered sequential scan")
	}
	sqlOutput(t, runCLI(t, dir, "", path, "-mode", "csv", "-c", rangeQuery), wantRange)

	sqlOutput(t, runCLI(t, dir, "", path, "-mode", "csv", "-c", "DROP INDEX sales_amount;\n"+rangeQuery), wantRange)
	catalog = runCLI(t, dir, "", path, "-c", ".schema sales")
	cliOK(t, catalog)
	if strings.Contains(catalog.out, `"sales_amount"`) {
		t.Fatalf("catalog still contains the dropped index:\n%s", catalog.out)
	}
}

func TestSQLCLIOutputModes(t *testing.T) {
	dir := t.TempDir()
	result := runCLI(t, dir, `CREATE TABLE display (id INT PRIMARY KEY, text_value TEXT);
INSERT INTO display VALUES (1, NULL);
.mode table
.nullvalue missing
SELECT id, text_value FROM display;
.mode csv
.headers off
SELECT id, text_value FROM display;
.headers on
SELECT id, text_value FROM display;
.mode json
SELECT id, text_value FROM display;
.mode line
.timer on
SELECT id, text_value FROM display;
.timer off
.quit
`, ":memory:")
	if result.code != 0 {
		t.Fatalf("rendering: %+v", result)
	}
	assertContains(t, result.out, "1 row affected\n")
	table, rest, found := strings.Cut(strings.TrimPrefix(result.out, "1 row affected\n"), "1,missing\n")
	if !found || !reflect.DeepEqual(strings.Fields(table), []string{"id", "text_value", "--", "----------", "1", "missing"}) {
		t.Fatalf("table or headerless CSV output: %q", result.out)
	}
	const want = "id,text_value\n1,missing\n" +
		"{\"columns\":[\"id\",\"text_value\"],\"rows\":[[1,null]]}\n" +
		"id = 1\ntext_value = missing\n"
	if rest != want {
		t.Fatalf("CSV, JSON and line output = %q, want %q", rest, want)
	}
	elapsed, ok := strings.CutPrefix(strings.TrimSpace(result.diagnostic), "Time: ")
	if !ok {
		t.Fatalf("timer stderr = %q", result.diagnostic)
	}
	_, err := time.ParseDuration(elapsed)
	mustOK(t, err)
}

type replStep struct {
	line, output, prompt string
}

func TestSQLTransactionAbortAndRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transactions.db")
	commands, err := os.ReadFile(fixtureSQL(t, "txn_isolation.sql"))
	mustOK(t, err)
	steps := playSQLTerminal(t, path, strings.Split(strings.TrimSpace(string(commands)), "\n"))
	var actual []replStep
	for _, step := range steps {
		if step.output != "" {
			actual = append(actual, step)
		}
	}
	const query = "SELECT id, amount FROM journal ORDER BY id;"
	const open, active, aborted = "godb> ", "godb[txn]> ", "godb[aborted]> "
	want := []replStep{
		{line: query, output: "1,100", prompt: active},
		{line: query, output: "1,200\n2,9", prompt: active},
		{line: query, output: "1,100", prompt: open},
		{line: "INSERT INTO journal VALUES (1, 999);", output: dberr.ErrDuplicateKey.Error(), prompt: aborted},
		{line: query, output: dberr.ErrTxnAborted.Error(), prompt: aborted},
		{line: "COMMIT;", output: dberr.ErrTxnAborted.Error(), prompt: aborted},
		{line: query, output: "1,100", prompt: open},
	}
	if !reflect.DeepEqual(actual, want) {
		t.Fatalf("interactive output = %#v\nwant %#v", actual, want)
	}
	assertMissingFile(t, path+"-wal")
	sqlOutput(t, runCLI(t, dir, "", path, "-mode", "csv", "-c", query), "id,amount\n1,125\n")
}

func playSQLTerminal(t *testing.T, path string, lines []string) []replStep {
	t.Helper()
	script, err := exec.LookPath("script")
	if err != nil {
		t.Fatalf("the interactive SQL regression requires script(1) for a pseudo-terminal: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	args := []string{"-q", "-e", "/dev/null", godbBinary, path}
	if runtime.GOOS == "linux" {
		quote := func(arg string) string {
			return "'" + strings.ReplaceAll(arg, "'", "'\"'\"'") + "'"
		}
		args = []string{"-q", "-e", "-c", "exec " + quote(godbBinary) + " " + quote(path), "/dev/null"}
	}
	cmd := exec.CommandContext(ctx, script, args...)
	cmd.Dir = filepath.Dir(path)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	mustOK(t, err)
	stdout, err := cmd.StdoutPipe()
	mustOK(t, err)
	mustOK(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	defer stdin.Close()
	reader := bufio.NewReader(stdout)
	_, _ = readSQLPrompt(t, reader)
	var steps []replStep
	for _, line := range lines {
		_, err := fmt.Fprintln(stdin, line)
		mustOK(t, err)
		if line == ".quit" {
			break
		}
		out, prompt := readSQLPrompt(t, reader)
		out = strings.ReplaceAll(out, "\r", "")
		// 伪终端可能回显输入行，回显不属于 godb 的结果
		out = strings.TrimPrefix(out, line+"\n")
		steps = append(steps, replStep{line: line, output: strings.TrimSpace(out), prompt: prompt})
	}
	_, err = io.Copy(io.Discard, reader)
	mustOK(t, err)
	mustOK(t, ctx.Err())
	mustOK(t, cmd.Wait())
	return steps
}

func readSQLPrompt(t *testing.T, reader *bufio.Reader) (string, string) {
	t.Helper()
	var output strings.Builder
	for {
		b, err := reader.ReadByte()
		if err != nil {
			t.Fatalf("waiting for godb prompt: %v, output = %q", err, output.String())
		}
		output.WriteByte(b)
		if b == ' ' {
			for _, prompt := range []string{"godb> ", "godb[txn]> ", "godb[aborted]> ", "   ...> "} {
				if result, ok := strings.CutSuffix(output.String(), prompt); ok {
					return result, prompt
				}
			}
		}
	}
}

func TestSQLServeConcurrentTransactions(t *testing.T) {
	addr, _ := startWireServer(t, filepath.Join(t.TempDir(), "snapshots.db"))
	a, b := connectWire(t, addr), connectWire(t, addr)
	check := func(conn net.Conn, sql, code, state string, values ...string) {
		t.Helper()
		got := queryWire(t, conn, sql)
		if got.code != code || got.state != state || !slices.Equal(got.values, values) {
			t.Fatalf("%s: got %+v, want SQLSTATE %q, ready %q, rows %q", sql, got, code, state, values)
		}
	}
	const read = "SELECT amount FROM journal WHERE id = 1"
	check(a, "CREATE TABLE journal (id INT PRIMARY KEY, amount INT); INSERT INTO journal VALUES (1, 10)", "", "I")
	check(a, "BEGIN; UPDATE journal SET amount = 20 WHERE id = 1", "", "T")
	check(b, read, "", "I", "10")
	check(b, "BEGIN; "+read, "", "T", "10")
	check(a, "COMMIT", "", "I")
	check(b, read, "", "T", "10")
	check(b, "UPDATE journal SET amount = 30 WHERE id = 1", "40001", "E")
	check(b, read, "25P02", "E")
	check(b, "ROLLBACK", "", "I")
	check(b, read, "", "I", "20")
}

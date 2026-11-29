package e2e_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/physical"
)

type cliResult struct {
	out, diagnostic string
	code            int
}

func runCLI(t *testing.T, dir, input string, args ...string) cliResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, godbBinary, args...)
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(input)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	mustOK(t, ctx.Err())
	code := 0
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatal(err)
		}
		code = exit.ExitCode()
	}
	return cliResult{out: stdout.String(), diagnostic: stderr.String(), code: code}
}

func cliOK(t *testing.T, result cliResult) {
	t.Helper()
	if result.code != 0 || result.diagnostic != "" {
		t.Fatalf("exit = %d, stdout = %q, stderr = %q", result.code, result.out, result.diagnostic)
	}
}

func assertContains(t *testing.T, output string, fragments ...string) {
	t.Helper()
	for _, want := range fragments {
		if !strings.Contains(output, want) {
			t.Fatalf("output missing %q\n%s", want, output)
		}
	}
}

func assertMissingFile(t *testing.T, path string) {
	t.Helper()
	_, err := os.Stat(path)
	expectError(t, err, os.ErrNotExist)
}

func seedCLICatalog(t *testing.T, store *paged.Store) {
	t.Helper()
	mustOK(t, store.Batch(func(tx access.Txn) error {
		table, err := store.CreateTable(tx, &access.TableSchema{
			Name: "cli_items",
			Columns: []access.ColumnSchema{
				{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
				{Name: "label", Type: datum.TypeText, Default: new(datum.TextValue("未命名"))},
			},
		})
		if err != nil {
			return err
		}
		if _, err := store.CreateIndex(tx, indexSpec(table, "cli_label", false, 1)); err != nil {
			return err
		}
		_, err = store.Insert(tx, table.ID, datum.Row{datum.IntValue(1), datum.TextValue("保留")})
		return err
	}))
}

func TestCLIPersistentCatalog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cli.db")
	created := runCLI(t, dir, "", path, "-c", ".stats\n.checkpoint\n.tables\n")
	cliOK(t, created)
	assertContains(t, created.out, "hits:", "misses:", "committed_lsn:", "checkpoint_lsn:", "wal_bytes:")
	assertMissingFile(t, path+"-wal")

	store, err := paged.OpenStore(path)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})
	seedCLICatalog(t, store)
	mustOK(t, store.Close())

	for range 2 {
		result := runCLI(t, dir, ".tables\n.schema cli_items\n.checkpoint\n", path)
		cliOK(t, result)
		assertContains(t, result.out, "cli_items\n", `CREATE TABLE "cli_items"`, `PRIMARY KEY ("id")`,
			`DEFAULT '未命名'`, `CREATE INDEX "cli_label" ON "cli_items" ("label");`)
		assertMissingFile(t, path+"-wal")
	}
}

func TestCLIMemoryAndScripts(t *testing.T) {
	dir := t.TempDir()
	memory := runCLI(t, dir, `.help
.tables
.mode table
.mode csv
.headers off
.mode json
.mode line
.headers on
.nullvalue '(missing)'
.timer on
.timer off
.quit
.unknown_after_quit
`, ":memory:")
	cliOK(t, memory)
	assertContains(t, memory.out, ".help", ".tables", ".mode table|csv|json|line", ".headers", ".nullvalue", ".timer", ".quit")
	files, err := os.ReadDir(dir)
	mustOK(t, err)
	if len(files) != 0 {
		t.Fatalf(":memory: created %v", files)
	}

	mustOK(t, os.WriteFile(filepath.Join(dir, "grandchild.sql"), []byte(".help\n"), 0600))
	mustOK(t, os.WriteFile(filepath.Join(dir, "child script.sql"), []byte(".headers off\n.read grandchild.sql\n"), 0600))
	mustOK(t, os.WriteFile(filepath.Join(dir, "parent.sql"), []byte(".mode csv\n.read 'child script.sql'\n.tables\n"), 0600))
	script := runCLI(t, dir, "", ":memory:", "-f", "parent.sql")
	cliOK(t, script)
	if script.out != memory.out {
		t.Fatalf("nested script output = %q, want %q", script.out, memory.out)
	}

	mustOK(t, os.WriteFile(filepath.Join(dir, "grandchild.sql"), []byte(".read parent.sql\n"), 0600))
	cycle := runCLI(t, dir, "", ":memory:", "-f", "parent.sql")
	if cycle.code != 1 || cycle.out != "" {
		t.Fatalf("recursive script = %+v", cycle)
	}
	assertContains(t, cycle.diagnostic, "parent.sql", "child script.sql", "grandchild.sql", "recursive .read")
}

func TestCLIWALLogging(t *testing.T) {
	source := filepath.Join(t.TempDir(), "source.db")
	store, err := paged.CreateStoreWithOptions(source, physical.Options{DisableAutoCheckpoint: true})
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})
	seedCLICatalog(t, store)
	stats := store.Stats()
	if stats.WALBytes == 0 || stats.CommittedLSN <= stats.CheckpointLSN {
		t.Fatalf("source has no uncheckpointed frames: %+v", stats)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "recovery.db")
	copyCrashFiles(t, source, path)
	logPath := filepath.Join(dir, "godb.log")
	result := runCLI(t, dir, "", path, "-log-level", "debug", "-log-file", logPath,
		"-c", ".tables\n.schema cli_items\n.checkpoint\n")
	cliOK(t, result)
	assertContains(t, result.out, "cli_items\n", `CREATE INDEX "cli_label"`)
	log, err := os.ReadFile(logPath)
	mustOK(t, err)
	assertContains(t, string(log), "WAL recovered", "arena closed")

	checkpointPath := filepath.Join(dir, "checkpoint.db")
	cliOK(t, runCLI(t, dir, "", checkpointPath, "-log-level", "debug", "-log-file", logPath, "-c", ".checkpoint"))
	log, err = os.ReadFile(logPath)
	mustOK(t, err)
	assertContains(t, string(log), "checkpoint completed", "closing=false")
	assertMissingFile(t, checkpointPath+"-wal")
	assertMissingFile(t, path+"-wal")

	debug := runCLI(t, dir, "", path, "-log-level", "debug", "-c", ".tables")
	if debug.code != 0 || debug.out != "cli_items\n" {
		t.Fatalf("stderr logging changed command output: %+v", debug)
	}
	assertContains(t, debug.diagnostic, "level=DEBUG", "arena closed")

	before, err := os.ReadFile(path)
	mustOK(t, err)
	for _, target := range []string{path, path + "-wal"} {
		refused := runCLI(t, dir, "", path, "-log-file", target, "-c", ".tables")
		if refused.code != 1 || refused.out != "" {
			t.Fatalf("overlapping log %s: %+v", target, refused)
		}
		assertContains(t, refused.diagnostic, "overlaps database storage")
	}
	after, err := os.ReadFile(path)
	mustOK(t, err)
	if !bytes.Equal(before, after) {
		t.Fatal("rejected log target changed the database file")
	}
	assertMissingFile(t, path+"-wal")
}

func TestCLIRejectsInvalidInput(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "unknown_command", args: []string{"-c", ".unknown"}, want: "unknown command"},
		{name: "invalid_flag", args: []string{"-unknown-flag"}, want: "flag provided but not defined"},
		{name: "invalid_mode", args: []string{"-mode", "invalid", "-c", ".tables"}, want: "invalid output mode"},
		{name: "conflicting_sources", args: []string{"-c", ".tables", "-f", "script.sql"}, want: "cannot be used together"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := runCLI(t, dir, "", tc.args...)
			if result.code != 1 || result.out != "" {
				t.Fatalf("invalid input: %+v", result)
			}
			assertContains(t, result.diagnostic, tc.want)
		})
	}
}

func TestCLISIGTERMReleasesDatabase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "signal.db")
	store, err := paged.CreateStore(path)
	mustOK(t, err)
	t.Cleanup(func() {
		mustOK(t, store.Close())
	})
	seedCLICatalog(t, store)
	mustOK(t, store.Close())

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, godbBinary, path, "-log-level", "debug")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdin, err := cmd.StdinPipe()
	mustOK(t, err)
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	mustOK(t, err)
	mustOK(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	_, err = fmt.Fprintln(stdin, ".tables")
	mustOK(t, err)
	ready, err := bufio.NewReader(stdout).ReadString('\n')
	mustOK(t, err)
	if ready != "cli_items\n" {
		t.Fatalf("child readiness = %q", ready)
	}
	mustOK(t, cmd.Process.Signal(syscall.SIGTERM))
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 130 {
		t.Fatalf("SIGTERM exit = %v, stderr = %q", err, stderr.String())
	}
	assertContains(t, stderr.String(), "context canceled", "arena closed")
	assertMissingFile(t, path+"-wal")

	result := runCLI(t, dir, "", path, "-c", ".tables\n.schema cli_items")
	cliOK(t, result)
	assertContains(t, result.out, "cli_items\n", `CREATE INDEX "cli_label"`)
	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	defer reopened.Close()
	tx, err := reopened.Begin()
	mustOK(t, err)
	defer reopened.Rollback(tx)
	table, err := reopened.GetTableByName(tx, "cli_items")
	mustOK(t, err)
	rows, err := records(reopened, tx, table.ID)
	mustOK(t, err)
	if len(rows) != 1 || !sameRow(rows[0].Row, datum.Row{datum.IntValue(1), datum.TextValue("保留")}) {
		t.Fatalf("reopened rows = %v", rows)
	}
	mustOK(t, assertIndexConsistency(reopened, tx, table, rows))
}

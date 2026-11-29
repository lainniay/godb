package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
)

func TestCLIPagedCatalogAndCheckpoint(t *testing.T) {
	dir := t.TempDir()
	database := filepath.Join(dir, "app data.db")
	var stdout, stderr bytes.Buffer
	err := run(context.Background(),
		[]string{"-log-level", "debug", database, "-c", ".stats\n.checkpoint\n.stats"},
		false, strings.NewReader(""), &stdout, &stderr,
	)
	if err != nil {
		t.Fatal(err)
	}
	before := strings.Index(stdout.String(), "checkpoint_lsn: 0\n")
	after := strings.Index(stdout.String(), "checkpoint_lsn: 1\n")
	if before < 0 || after <= before {
		t.Fatalf("expected .checkpoint to advance the initial commit, got:\n%s", &stdout)
	}
	checkCLILogStreams(t, stdout.String(), stderr.String())
	if !strings.Contains(stderr.String(), `msg="checkpoint completed"`) {
		t.Fatalf("checkpoint event missing from stderr:\n%s", &stderr)
	}
	if _, err := os.Stat(database + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("WAL after CLI close: %v", err)
	}

	table := seedCLICatalog(t, database)
	nested := filepath.Join(dir, `catalog "nested".sql`)
	input := ".tables\n.schema \"students\"\n.explain SELECT * FROM students;\n"
	if err := os.WriteFile(nested, []byte(input), 0o600); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "main script.sql")
	input = `.read "` + strings.ReplaceAll(nested, `"`, `""`) + "\"\n.stats\n.checkpoint\n.quit\n.unreachable\n"
	if err := os.WriteFile(script, []byte(input), 0o600); err != nil {
		t.Fatal(err)
	}

	stdout.Reset()
	stderr.Reset()
	logFile := filepath.Join(dir, "godb.log")
	err = run(context.Background(),
		[]string{"-f", script, "-log-level", "debug", database, "-log-file", logFile},
		false, strings.NewReader(""), &stdout, &stderr,
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"students\n",
		`CREATE TABLE "students" (`,
		`"name" TEXT NOT NULL DEFAULT 'O''Brien'`,
		`PRIMARY KEY ("id")`,
		`CREATE INDEX "idx_students_age" ON "students" ("age");`,
		fmt.Sprintf("SeqScan(tableID=%d, schemaVersion=%d)", table.ID, table.Version),
		"active_readers: 0\n",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("script output missing %q:\n%s", want, &stdout)
		}
	}
	if stderr.Len() != 0 {
		t.Fatalf("file logging wrote to stderr:\n%s", &stderr)
	}
	logs, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	checkCLILogStreams(t, stdout.String(), string(logs))
}

func checkCLILogStreams(t *testing.T, stdout, logs string) {
	t.Helper()
	if strings.Contains(stdout, "component=physical") {
		t.Fatalf("physical logs leaked to stdout:\n%s", stdout)
	}
	if !strings.Contains(logs, "component=physical") || !strings.Contains(logs, `msg="arena closed"`) {
		t.Fatalf("close event missing from configured log destination:\n%s", logs)
	}
}

func seedCLICatalog(t *testing.T, database string) *access.TableSchema {
	t.Helper()
	store, err := paged.OpenStore(database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	txn, err := store.Begin()
	if err != nil {
		t.Fatal(err)
	}
	table, err := store.CreateTable(txn, &access.TableSchema{
		Name: "students",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name:    "name",
				Type:    datum.TypeText,
				NotNull: true,
				Default: new(datum.TextValue("O'Brien")),
			},
			{
				Name: "age",
				Type: datum.TypeInt,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.CreateIndex(txn, &access.IndexSchema{
		TableID: table.ID,
		Name:    "idx_students_age",
		ColumnIDs: []access.ColumnID{
			table.Columns[2].ID,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	table, err = store.GetTableByID(txn, table.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(txn); err != nil {
		t.Fatal(err)
	}
	return table
}

func TestCLIPipeStopsOnError(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run(context.Background(), nil, false,
		strings.NewReader(".tables\n.unknown\n.help"), &stdout, &stderr,
	)
	if err == nil || !strings.Contains(err.Error(), `unknown command ".unknown"`) {
		t.Fatalf("pipe result = %v", err)
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("unexpected pipe output, stdout %q, stderr %q", &stdout, &stderr)
	}
}

type blockingCLIInput struct {
	started  chan struct{}
	released chan struct{}
}

func (input blockingCLIInput) Read([]byte) (int, error) {
	close(input.started)
	<-input.released
	return 0, io.EOF
}

func TestCLICancellationReleasesPagedDatabase(t *testing.T) {
	database := filepath.Join(t.TempDir(), "app.db")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	input := blockingCLIInput{
		started:  make(chan struct{}),
		released: make(chan struct{}),
	}
	defer close(input.released)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{database}, false, input, io.Discard, io.Discard)
	}()
	select {
	case <-input.started:
	case err := <-done:
		t.Fatalf("CLI exited before waiting for input: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("CLI did not begin reading")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CLI after cancellation: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("CLI did not exit after cancellation")
	}
	store, err := paged.OpenStore(database)
	if err != nil {
		t.Fatalf("reopen after CLI cancellation: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCLILogFileCannotReplaceDatabaseStorage(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "app.db")
	for _, path := range []string{
		db, db + "-wal",
	} {
		err := run(context.Background(), []string{db, "-log-file", path}, false, strings.NewReader(""), io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "overlaps database storage") {
			t.Fatalf("log target %q returned %v", path, err)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("log target %q exists or could not be checked: %v", path, err)
		}
	}

	if err := run(context.Background(), []string{db, "-c", ".checkpoint"}, false, strings.NewReader(""), io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(dir, "log")
	if err := os.Symlink(db, alias); err != nil {
		t.Fatal(err)
	}
	err := run(context.Background(), []string{db, "-log-file", alias}, false, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "overlaps database storage") {
		t.Fatalf("log alias returned %v", err)
	}
}

func TestServeFlags(t *testing.T) {
	path := filepath.Join(t.TempDir(), "serve.db")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-max-conns", "0"}, "-max-conns"},
		{[]string{"-max-conns", "-1"}, "-max-conns"},
		{[]string{"-listen="}, "-listen"},
		{[]string{"-listen", "invalid-address"}, "missing port"},
		{[]string{"-log-level", "verbose"}, "invalid log level"},
		{[]string{"-log-file="}, "-log-file"},
		{[]string{path, "-log-file", path}, "overlaps database storage"},
		{[]string{"-log-file", path + "-wal", path}, "overlaps database storage"},
		{[]string{path, "other.db"}, "unexpected argument"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			err := run(t.Context(), append([]string{"serve"}, tc.args...), false, nil, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
	var help bytes.Buffer
	if err := run(t.Context(), []string{"serve", path, "-h"}, false, nil, &help, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"godb serve [database]", "-listen", "127.0.0.1:5432", "-max-conns", "64", "-log-level", "-log-file"} {
		if !strings.Contains(help.String(), want) {
			t.Errorf("help missing %q: %s", want, &help)
		}
	}
}

func TestServeListenFailureLeavesDatabaseAbsent(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	for _, addr := range []string{"invalid-address", listener.Addr().String()} {
		path := filepath.Join(t.TempDir(), "serve.db")
		err := runServe(t.Context(), []string{path, "-listen", addr}, io.Discard, io.Discard)
		var listenErr *net.OpError
		if !errors.As(err, &listenErr) || listenErr.Op != "listen" {
			t.Fatalf("address %q: expected listen failure, got %v", addr, err)
		}
		for _, file := range []string{path, path + "-wal"} {
			if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("after listen failure stat(%q) = %v", file, err)
			}
		}
	}
}

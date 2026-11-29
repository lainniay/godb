package physical

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"
)

type arenaLogHandler struct {
	slog.Handler
	records chan slog.Record
}

func (h arenaLogHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h arenaLogHandler) Handle(_ context.Context, record slog.Record) error {
	h.records <- record.Clone()
	return nil
}

func captureArenaLogs() (*slog.Logger, <-chan slog.Record) {
	records := make(chan slog.Record, 16)
	return slog.New(arenaLogHandler{
		Handler: slog.DiscardHandler,
		records: records,
	}), records
}

func recordAttrs(record slog.Record) map[string]slog.Value {
	attrs := make(map[string]slog.Value)
	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value
		return true
	})
	return attrs
}

func TestArenaDefaultLoggerUsesSharedInstance(t *testing.T) {
	var opts Options
	if n := testing.AllocsPerRun(100, func() {
		normalized, err := normalizeOptions(opts)
		if err != nil || normalized.Logger != discardLogger {
			t.Fatalf("normalizeOptions returned %v, %v", normalized.Logger, err)
		}
	}); n != 0 {
		t.Fatalf("normalizing default options allocated %.1f times", n)
	}
}

func TestArenaLogsWALRecovery(t *testing.T) {
	source, path := checkpointArena(t, Options{
		DisableAutoCheckpoint: true,
	})
	page := allocPage(t, source)
	commitSnapshotPage(t, source, page, "data")

	clone := copyDatabaseFiles(t, path)
	wal, err := os.OpenFile(clone+"-wal", os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wal.Write([]byte("torn")); err != nil {
		wal.Close()
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}

	logger, records := captureArenaLogs()
	arena, err := OpenWithOptions(clone, Options{
		Logger:                logger,
		DisableAutoCheckpoint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()

	if len(records) != 1 {
		t.Fatalf("Open recorded %d events, want one WAL recovery event", len(records))
	}
	record := <-records
	attrs := recordAttrs(record)
	if record.Message != "WAL recovered" || record.Level != slog.LevelInfo ||
		!attrs["replayed_frames"].Equal(slog.Uint64Value(1)) ||
		!attrs["ignored_tail_bytes"].Equal(slog.Int64Value(4)) ||
		!attrs["checkpoint_lsn"].Equal(slog.Uint64Value(1)) {
		t.Fatalf("unexpected WAL recovery record %q (%v): %v", record.Message, record.Level, attrs)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("Close recorded %d events, want one close event", len(records))
	}
	if record := <-records; record.Message != "arena closed" || record.Level != slog.LevelDebug {
		t.Fatalf("unexpected arena close record %q (%v)", record.Message, record.Level)
	}
}

func TestArenaLogsBackgroundCheckpointAdvance(t *testing.T) {
	logger, records := captureArenaLogs()
	arena, _ := checkpointArena(t, Options{
		Logger:                 logger,
		DisableTimerCheckpoint: true,
		WALCheckpointBytes:     1,
	})
	page := allocPage(t, arena)
	commitSnapshotPage(t, arena, page, "data")

	select {
	case record := <-records:
		attrs := recordAttrs(record)
		if record.Message != "checkpoint completed" || record.Level != slog.LevelInfo ||
			!attrs["checkpoint_lsn"].Equal(slog.Uint64Value(1)) ||
			!attrs["closing"].Equal(slog.BoolValue(false)) {
			t.Fatalf("unexpected checkpoint record %q (%v): %v", record.Message, record.Level, attrs)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("background checkpoint produced no log")
	}
	if err := arena.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	select {
	case record := <-records:
		t.Fatalf("checkpoint without progress logged %q", record.Message)
	default:
	}
}

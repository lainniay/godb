package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/lainniay/godb/cmd/godb/internal/render"
	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/interpreter"
	"github.com/lainniay/godb/internal/physical"
)

type engineKind uint8

const (
	engineMemory engineKind = iota + 1
	enginePaged
)

type runMode uint8

const (
	runREPL runMode = iota + 1
	runCommand
	runFile
	runPipe
)

type cliConfig struct {
	engine   engineKind
	run      runMode
	path     string
	command  string
	file     string
	output   render.Options
	timer    bool
	logLevel slog.Level
	logFile  string
	logging  bool
}

// Run 解析命令行参数、组装数据库依赖并运行交互式或批处理会话
func Run(ctx context.Context, args []string, stdin *os.File, stdout, stderr *os.File) error {
	return run(ctx, args, isTerminal(stdin) && isTerminal(stdout), stdin, stdout, stderr)
}

func parseConfig(args []string, terminal bool, help io.Writer) (cliConfig, error) {
	flags := flag.NewFlagSet("godb", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	command := flags.String("c", "", "execute SQL or shell commands")
	file := flags.String("f", "", "execute script file")
	mode := flags.String("mode", "table", "output mode (table, csv, json, line)")
	headers := flags.Bool("headers", true, "show table and CSV headings")
	nullValue := flags.String("null", "NULL", "text for SQL NULL")
	timer := flags.Bool("timer", false, "report elapsed time")
	logLevel := flags.String("log-level", "", "minimum log level (debug, info, warn, error)")
	logFile := flags.String("log-file", "", "append logs to this file")
	config, err := parseDatabaseFlags(flags, args, help, "Usage: godb [database] [options]")
	if err != nil {
		return config, err
	}
	output, err := render.ParseMode(*mode)
	if err != nil {
		return config, err
	}
	config.output = render.Options{
		Mode:      output,
		Headers:   *headers,
		NullValue: *nullValue,
	}
	config.timer = *timer

	var commandSet, fileSet, levelSet, logFileSet bool
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "c":
			commandSet = true
		case "f":
			fileSet = true
		case "log-level":
			levelSet = true
		case "log-file":
			logFileSet = true
		}
	})
	switch {
	case commandSet && fileSet:
		return config, errors.New("-c and -f cannot be used together")
	case commandSet:
		config.run = runCommand
		config.command = *command
	case fileSet:
		if *file == "" {
			return config, errors.New("-f requires a file path")
		}
		config.run = runFile
		config.file = *file
	case terminal:
		config.run = runREPL
	default:
		config.run = runPipe
	}

	config.logFile = *logFile
	if logFileSet && config.logFile == "" {
		return config, errors.New("-log-file requires a file path")
	}
	config.logging = levelSet || config.logFile != ""
	config.logLevel = slog.LevelInfo
	if levelSet {
		config.logLevel, err = parseLogLevel(*logLevel)
		if err != nil {
			return config, err
		}
	}
	return config, nil
}

func parseDatabaseFlags(flags *flag.FlagSet, args []string, help io.Writer, usage string) (cliConfig, error) {
	parse := func(args []string) error {
		err := flags.Parse(args)
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(help, usage)
			fmt.Fprintln(help, "An omitted database or :memory: uses in-memory storage.")
			flags.SetOutput(help)
			flags.PrintDefaults()
		}
		return err
	}
	var config cliConfig
	if err := parse(args); err != nil {
		return config, err
	}
	if rest := flags.Args(); len(rest) != 0 {
		config.path = rest[0]
		if err := parse(rest[1:]); err != nil {
			return config, err
		}
		if flags.NArg() != 0 {
			return config, fmt.Errorf("unexpected argument %q", flags.Arg(0))
		}
	}

	config.engine = enginePaged
	if config.path == "" || config.path == ":memory:" {
		config.engine = engineMemory
	}
	return config, nil
}

func parseLogLevel(level string) (slog.Level, error) {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid log level %q", level)
	}
}

func openLogger(config cliConfig, stderr io.Writer) (*slog.Logger, io.Closer, error) {
	if !config.logging {
		return slog.New(slog.DiscardHandler), nil, nil
	}
	var file *os.File
	if config.logFile != "" {
		if config.engine == enginePaged {
			if err := validateLogTarget(config.logFile, config.path); err != nil {
				return nil, nil, err
			}
		}
		var err error
		file, err = os.OpenFile(config.logFile, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			return nil, nil, err
		}
		stderr = file
	}
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{
		Level: config.logLevel,
	}))
	if file != nil {
		return logger, file, nil
	}
	return logger, nil, nil
}

func validateLogTarget(logPath, dbPath string) error {
	logName, err := resolvedFileTarget(logPath)
	if err != nil {
		return err
	}
	dbName, err := resolvedFileTarget(dbPath)
	if err != nil {
		return err
	}
	logInfo, err := os.Stat(logName)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, storagePath := range []string{
		dbName, dbName + "-wal",
	} {
		if storagePath == logName {
			return fmt.Errorf("log file %q overlaps database storage", logPath)
		}
		if logInfo != nil {
			info, err := os.Stat(storagePath)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if info != nil && os.SameFile(info, logInfo) {
				return fmt.Errorf("log file %q overlaps database storage", logPath)
			}
		}
	}
	return nil
}

func resolvedFileTarget(path string) (string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil {
		return filepath.Abs(resolved)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	return filepath.Abs(filepath.Join(parent, filepath.Base(path)))
}

func openStore(config cliConfig, logger *slog.Logger) (access.DataAccess, session.StoreHooks, error) {
	switch config.engine {
	case engineMemory:
		return accessmvp.NewStore(), session.StoreHooks{}, nil
	case enginePaged:
		opts := physical.Options{
			Logger: logger,
		}
		var store *paged.Store
		_, err := os.Stat(config.path)
		switch {
		case err == nil:
			store, err = paged.OpenStoreWithOptions(config.path, opts)
		case errors.Is(err, os.ErrNotExist):
			store, err = paged.CreateStoreWithOptions(config.path, opts)
		}
		if err != nil {
			return nil, session.StoreHooks{}, err
		}
		return store, session.StoreHooks{
			Stats:      store.Stats,
			Checkpoint: store.Checkpoint,
			Close:      store.Close,
		}, nil
	default:
		panic("invalid engine kind")
	}
}

func run(ctx context.Context, args []string, terminal bool, stdin io.Reader, stdout, stderr io.Writer) (err error) {
	if len(args) > 0 && args[0] == "serve" {
		return runServe(ctx, args[1:], stdout, stderr)
	}
	config, err := parseConfig(args, terminal, stdout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	logger, logFile, err := openLogger(config, stderr)
	if err != nil {
		return err
	}
	if logFile != nil {
		defer func() {
			err = errors.Join(err, logFile.Close())
		}()
	}
	store, hooks, err := openStore(config, logger.With("component", "physical"))
	if err != nil {
		return err
	}
	interp := interpreter.NewInterpreter()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)
	sess := session.New(store, interp, interpreter.NewOptimizer(), txnMgr, exec, hooks, logger.With("component", "session"))
	defer func() {
		err = errors.Join(err, sess.Shutdown())
	}()

	d := driver{
		ctx:    ctx,
		sess:   sess,
		out:    stdout,
		diag:   stderr,
		output: config.output,
		timer:  config.timer,
	}
	switch config.run {
	case runREPL, runPipe:
		err = d.runInput(stdin, config.run == runREPL)
	case runCommand:
		err = d.runInput(strings.NewReader(config.command), false)
	case runFile:
		err = d.readFile(config.file)
	default:
		panic("invalid run mode")
	}
	if errors.Is(err, errQuit) {
		return nil
	}
	return err
}

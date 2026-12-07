package shell

import (
	"context"
	"errors"
	"flag"
	"io"
	"net"

	"github.com/lainniay/godb/cmd/godb/internal/pgwire"
	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/interpreter"
)

func runServe(ctx context.Context, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("godb serve", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	addr := flags.String("listen", "127.0.0.1:5432", "TCP listen address")
	maxConns := flags.Int("max-conns", 64, "maximum concurrent connections")
	level := flags.String("log-level", "info", "minimum log level (debug, info, warn, error)")
	logFile := flags.String("log-file", "", "append logs to this file")
	config, err := parseDatabaseFlags(flags, args, stdout, "Usage: godb serve [database] [options]")
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if *maxConns < 1 {
		return errors.New("-max-conns must be positive")
	}
	if *addr == "" {
		return errors.New("-listen requires an address")
	}
	config.logging = true
	config.logLevel, err = parseLogLevel(*level)
	if err != nil {
		return err
	}
	config.logFile = *logFile
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "log-file" && config.logFile == "" {
			err = errors.New("-log-file requires a file path")
		}
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	logger, log, err := openLogger(config, stderr)
	if err != nil {
		return err
	}
	if log != nil {
		defer func() {
			err = errors.Join(err, log.Close())
		}()
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", *addr)
	if err != nil {
		return err
	}
	store, hooks, err := openStore(config, logger.With("component", "physical"))
	if err != nil {
		return errors.Join(err, listener.Close())
	}
	instance := session.NewInstance(store, hooks, logger.With("component", "session"))
	server := pgwire.Server{
		Instance: instance,
		MaxConns: *maxConns,
		Logger:   logger,
		NewSession: func() *session.Session {
			manager := execution.NewTxnManager(store)
			return instance.NewSession(interpreter.NewInterpreter(), interpreter.NewOptimizer(), manager, execution.NewExecutor(store, manager))
		},
	}
	return server.Serve(ctx, listener)
}

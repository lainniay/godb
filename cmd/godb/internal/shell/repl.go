package shell

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/lainniay/godb/cmd/godb/internal/render"
	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/execution"
)

type driver struct {
	ctx     context.Context
	sess    *session.Session
	out     io.Writer
	diag    io.Writer
	output  render.Options
	timer   bool
	scripts []os.FileInfo
}

func (d *driver) readFile(path string) (err error) {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			if err == errQuit {
				err = closeErr
				return
			}
			err = errors.Join(err, closeErr)
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	for _, parent := range d.scripts {
		if os.SameFile(info, parent) {
			return fmt.Errorf("recursive .read of %q", path)
		}
	}
	d.scripts = append(d.scripts, info)
	defer func() {
		d.scripts = d.scripts[:len(d.scripts)-1]
	}()
	err = d.runInput(file, false)
	if err != nil && !errors.Is(err, errQuit) {
		return fmt.Errorf("%s: %w", path, err)
	}
	return err
}

func (d *driver) runInput(input io.Reader, interactive bool) error {
	var scanner session.SQLScanner
	handle := func(err error) error {
		if err == nil || !interactive || errors.Is(err, errQuit) || d.sess.Broken() {
			return err
		}
		_, writeErr := fmt.Fprintln(d.diag, err)
		return writeErr
	}
	visit := func(sql string) error {
		if err := d.ctx.Err(); err != nil {
			return err
		}
		return handle(d.runSQL(sql))
	}

	next, stop := inputLines(d.ctx, input)
	defer stop()
	for {
		if err := d.ctx.Err(); err != nil {
			return err
		}
		if interactive {
			if _, err := io.WriteString(d.out, d.prompt(scanner.Pending())); err != nil {
				return err
			}
		}
		line, err := next()
		if contextErr := d.ctx.Err(); contextErr != nil {
			return contextErr
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		trimmed := strings.TrimSpace(line)
		if !scanner.Pending() && strings.HasPrefix(trimmed, ".") {
			if err := handle(d.runDot(trimmed)); err != nil {
				return err
			}
		} else if err := scanner.Feed(line, visit); err != nil {
			return err
		}
		if errors.Is(err, io.EOF) {
			if contextErr := d.ctx.Err(); contextErr != nil {
				return contextErr
			}
			return handle(scanner.Finish(d.runSQL))
		}
	}
}

func (d *driver) prompt(continuation bool) string {
	if continuation {
		return "   ...> "
	}
	txn := d.sess.ActiveTxn()
	if txn == nil {
		return "godb> "
	}
	if txn.State() == execution.TxnAborted {
		return "godb[aborted]> "
	}
	return "godb[txn]> "
}

func (d *driver) runSQL(sql string) error {
	start := time.Now()
	outcome, err := d.sess.ExecuteSQL(sql)
	elapsed := time.Since(start)
	if err == nil {
		err = render.WriteOutcome(d.out, d.output, outcome)
	}
	if d.timer {
		_, timerErr := fmt.Fprintf(d.diag, "Time: %s\n", elapsed)
		err = errors.Join(err, timerErr)
	}
	return err
}

type inputLine struct {
	text string
	err  error
}

func inputLines(ctx context.Context, input io.Reader) (func() (string, error), func()) {
	reader := bufio.NewReader(input)
	ctx, stop := context.WithCancel(ctx)
	request := make(chan struct{})
	lines := make(chan inputLine)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-request:
			}
			text, err := reader.ReadString('\n')
			select {
			case <-ctx.Done():
				return
			case lines <- inputLine{
				text: text,
				err:  err,
			}:
			}
			if err != nil {
				return
			}
		}
	}()
	return func() (string, error) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case request <- struct{}{}:
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case line := <-lines:
			return line.text, line.err
		}
	}, stop
}

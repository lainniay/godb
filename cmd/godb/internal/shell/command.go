package shell

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode"

	"github.com/lainniay/godb/cmd/godb/internal/render"
	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
)

type dotKind uint8

const (
	dotHelp dotKind = iota + 1
	dotQuit
	dotTables
	dotSchema
	dotExplain
	dotMode
	dotHeaders
	dotNullValue
	dotTimer
	dotRead
	dotStats
	dotCheckpoint
)

type dotCommand struct {
	kind dotKind
	text string
	mode render.Mode
	on   bool
}

var errQuit = errors.New("quit requested")

const dotHelpText = `.help                   Show available commands
.quit, .exit            Exit the session
.tables                 List tables
.schema [table]         Show table and index definitions
.explain SQL            Show the static plan for one statement
.mode table|csv|json|line
.headers on|off         Toggle table and CSV headings
.nullvalue TEXT         Set the text used for SQL NULL
.timer on|off           Set elapsed-time reporting
.read FILE              Run a script in the current session
.stats                  Show paged storage statistics
.checkpoint             Checkpoint the paged database
`

func parseDotCommand(line string) (dotCommand, error) {
	name, rest := strings.TrimSpace(line), ""
	if i := strings.IndexFunc(name, unicode.IsSpace); i >= 0 {
		name, rest = name[:i], strings.TrimSpace(name[i:])
	}
	var cmd dotCommand
	switch name {
	case ".help":
		cmd.kind = dotHelp
	case ".exit", ".quit":
		cmd.kind = dotQuit
	case ".tables":
		cmd.kind = dotTables
	case ".stats":
		cmd.kind = dotStats
	case ".checkpoint":
		cmd.kind = dotCheckpoint
	case ".schema", ".read", ".nullvalue":
		arg, err := dotArgument(rest)
		if err != nil {
			return cmd, fmt.Errorf("%s: %w", name, err)
		}
		cmd.text = arg
		switch name {
		case ".schema":
			if rest != "" && arg == "" {
				return cmd, errors.New("usage: .schema [table]")
			}
			cmd.kind = dotSchema
		case ".read":
			if arg == "" {
				return cmd, errors.New("usage: .read FILE")
			}
			cmd.kind = dotRead
		case ".nullvalue":
			if rest == "" {
				return cmd, errors.New("usage: .nullvalue TEXT (use quotes for an empty value)")
			}
			cmd.kind = dotNullValue
		}
		return cmd, nil
	case ".explain":
		if rest == "" {
			return cmd, errors.New("usage: .explain SQL")
		}
		cmd.kind = dotExplain
		cmd.text = rest
		return cmd, nil
	case ".mode":
		mode, err := render.ParseMode(rest)
		if err != nil {
			return cmd, err
		}
		cmd.kind = dotMode
		cmd.mode = mode
		return cmd, nil
	case ".headers", ".timer":
		switch rest {
		case "on":
			cmd.on = true
		case "off":
			cmd.on = false
		default:
			return cmd, fmt.Errorf("usage: %s on|off", name)
		}
		cmd.kind = dotHeaders
		if name == ".timer" {
			cmd.kind = dotTimer
		}
		return cmd, nil
	default:
		return cmd, fmt.Errorf("unknown command %q; use .help", name)
	}
	if rest != "" {
		return cmd, fmt.Errorf("%s takes no arguments", name)
	}
	return cmd, nil
}

func dotArgument(text string) (string, error) {
	if text == "" {
		return "", nil
	}
	quote := text[0]
	if quote != '\'' && quote != '"' {
		if strings.IndexFunc(text, unicode.IsSpace) >= 0 {
			return "", errors.New("expected a single argument; quote arguments containing spaces")
		}
		return text, nil
	}

	var arg strings.Builder
	for i := 1; i < len(text); i++ {
		if text[i] != quote {
			arg.WriteByte(text[i])
			continue
		}
		if i+1 < len(text) && text[i+1] == quote {
			arg.WriteByte(quote)
			i++
			continue
		}
		if strings.TrimSpace(text[i+1:]) != "" {
			return "", errors.New("expected a single argument")
		}
		return arg.String(), nil
	}
	return "", errors.New("unterminated quoted argument")
}

func (d *driver) runDot(line string) error {
	cmd, err := parseDotCommand(line)
	if err != nil {
		return err
	}
	switch cmd.kind {
	case dotHelp:
		_, err := io.WriteString(d.out, dotHelpText)
		return err
	case dotQuit:
		return errQuit
	case dotTables, dotSchema:
		return d.showCatalog(cmd)
	case dotExplain:
		return d.showPlan(cmd.text)
	case dotMode:
		d.output.Mode = cmd.mode
	case dotHeaders:
		d.output.Headers = cmd.on
	case dotNullValue:
		d.output.NullValue = cmd.text
	case dotTimer:
		d.timer = cmd.on
	case dotRead:
		return d.readFile(cmd.text)
	case dotStats:
		return d.sess.Request(d.showStats)
	case dotCheckpoint:
		return d.sess.Request(func() error {
			checkpoint := d.sess.Hooks().Checkpoint
			if checkpoint == nil {
				return fmt.Errorf(".checkpoint: %w", dberr.ErrUnsupportedOp)
			}
			return checkpoint()
		})
	default:
		panic("invalid dot command")
	}
	return nil
}

func (d *driver) showCatalog(cmd dotCommand) error {
	var tables []*access.TableSchema
	err := d.sess.WithCatalog(func(view access.CatalogView) error {
		if cmd.text != "" {
			table, err := view.GetTableByName(cmd.text)
			if err != nil {
				return err
			}
			tables = append(tables, table)
			return nil
		}
		var err error
		tables, err = view.ListTables()
		return err
	})
	if err != nil {
		return err
	}

	slices.SortFunc(tables, func(a, b *access.TableSchema) int {
		return strings.Compare(a.Name, b.Name)
	})
	for _, table := range tables {
		if cmd.kind == dotTables {
			_, err = fmt.Fprintln(d.out, table.Name)
		} else {
			err = render.WriteSchema(d.out, table)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *driver) showPlan(sql string) error {
	var scanner session.SQLScanner
	var statement string
	collect := func(sql string) error {
		if statement != "" {
			return errors.New(".explain requires exactly one SQL statement")
		}
		statement = sql
		return nil
	}
	if err := scanner.Feed(sql, collect); err != nil {
		return err
	}
	if err := scanner.Finish(collect); err != nil {
		return err
	}
	if statement == "" {
		return errors.New("usage: .explain SQL")
	}
	stmt, err := d.sess.Explain(statement)
	if err != nil {
		return err
	}
	return render.WritePlan(d.out, stmt)
}

func (d *driver) showStats() error {
	getStats := d.sess.Hooks().Stats
	if getStats == nil {
		return fmt.Errorf(".stats: %w", dberr.ErrUnsupportedOp)
	}
	stats := getStats()
	_, err := fmt.Fprintf(d.out, "hits: %d\nmisses: %d\nevictions: %d\nstaged_lsn: %d\ncommitted_lsn: %d\ncheckpoint_lsn: %d\nwal_bytes: %d\nactive_readers: %d\nflush_batches: %d\nflushed_commits: %d\n",
		stats.Hits, stats.Misses, stats.Evictions, stats.StagedLSN, stats.CommittedLSN, stats.CheckpointLSN, stats.WALBytes, stats.ActiveReaders, stats.FlushBatches, stats.FlushedCommits)
	return err
}

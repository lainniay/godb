package pgwire

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/execution"
)

var backendID atomic.Uint32

type connection struct {
	socket net.Conn
	reader *bufio.Reader
	writer *bufio.Writer
	sess   *session.Session
}

func serveConn(conn net.Conn, sess *session.Session) error {
	c := connection{
		socket: conn,
		reader: bufio.NewReader(conn),
		writer: bufio.NewWriter(conn),
		sess:   sess,
	}
	err := c.run()
	if errors.Is(err, session.ErrBroken) {
		return c.fatal("57P01", err)
	}
	return err
}

func (c *connection) run() (err error) {
	defer c.sess.RecoverPanic(&err)
	ready, err := c.startup()
	if err != nil || !ready {
		return err
	}
	for {
		tag, err := c.reader.ReadByte()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		body, err := c.payload()
		if err != nil {
			return err
		}
		switch tag {
		case 'X':
			if len(body) != 0 {
				return c.fatal("08P01", errors.New("invalid Terminate message"))
			}
			return nil
		case 'Q':
			query, rest, ok := bytes.Cut(body, []byte{0})
			if !ok || len(rest) != 0 {
				return c.fatal("08P01", errors.New("invalid Query message"))
			}
			if !utf8.Valid(query) {
				err = writeError(c.writer, "ERROR", "22021", "invalid UTF-8 in query")
			} else {
				err = c.query(string(query))
			}
			if err != nil {
				return err
			}
			if c.sess.Broken() {
				return session.ErrBroken
			}
			state := byte('I')
			if txn := c.sess.ActiveTxn(); txn != nil {
				switch txn.State() {
				case execution.TxnActive:
					state = 'T'
				case execution.TxnAborted:
					state = 'E'
				default:
					panic("invalid active transaction state")
				}
			}
			if err := c.ready(state); err != nil {
				return err
			}
		case 'P', 'B', 'D', 'E', 'H', 'C', 'S':
			return c.fatal("0A000", errors.New("extended query protocol is unsupported"))
		default:
			return c.fatal("08P01", fmt.Errorf("unexpected frontend message %q", tag))
		}
	}
}

func (c *connection) payload() ([]byte, error) {
	body, err := readPayload(c.reader)
	if errors.Is(err, errFrameLength) {
		return nil, c.fatal("08P01", err)
	}
	return body, err
}

func (c *connection) fatal(state string, cause error) error {
	if err := c.socket.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		return errors.Join(cause, err)
	}
	if err := writeError(c.writer, "FATAL", state, cause.Error()); err != nil {
		return errors.Join(cause, err)
	}
	return errors.Join(cause, c.writer.Flush())
}

func (c *connection) ready(state byte) error {
	if err := writeFrame(c.writer, 'Z', []byte{state}); err != nil {
		return err
	}
	return c.writer.Flush()
}

func (c *connection) startup() (bool, error) {
	encryptionRequests := 0
	for {
		body, err := c.payload()
		if err != nil {
			return false, err
		}
		if len(body) < 4 {
			return false, c.fatal("08P01", errors.New("truncated startup message"))
		}
		code := binary.BigEndian.Uint32(body)
		switch code {
		case 80877103, 80877104: // SSLRequest, GSSENCRequest
			if len(body) != 4 {
				return false, c.fatal("08P01", errors.New("invalid encryption request"))
			}
			encryptionRequests++
			if encryptionRequests > 2 {
				return false, c.fatal("08P01", errors.New("too many encryption requests"))
			}
			if _, err := c.socket.Write([]byte{'N'}); err != nil {
				return false, err
			}
		case 80877102:
			if len(body) != 12 {
				return false, c.fatal("08P01", errors.New("invalid cancel request"))
			}
			return false, nil
		case 196608:
			if !validParameters(body[4:]) {
				return false, c.fatal("08P01", errors.New("invalid startup parameters"))
			}
			return true, c.authenticate()
		default:
			return false, c.fatal("0A000", fmt.Errorf("unsupported protocol version %d.%d", code>>16, uint16(code)))
		}
	}
}

func validParameters(body []byte) bool {
	for len(body) > 1 {
		name, rest, ok := bytes.Cut(body, []byte{0})
		if !ok || len(name) == 0 {
			return false
		}
		_, body, ok = bytes.Cut(rest, []byte{0})
		if !ok {
			return false
		}
	}
	return len(body) == 1 && body[0] == 0
}

func (c *connection) authenticate() error {
	if err := writeFrame(c.writer, 'R', []byte{0, 0, 0, 0}); err != nil {
		return err
	}
	for _, status := range []string{
		"server_version\x0017.0\x00",
		"client_encoding\x00UTF8\x00",
		"server_encoding\x00UTF8\x00",
		"standard_conforming_strings\x00on\x00",
		"integer_datetimes\x00on\x00",
		"DateStyle\x00ISO, MDY\x00",
		"TimeZone\x00UTC\x00",
	} {
		if err := writeFrame(c.writer, 'S', []byte(status)); err != nil {
			return err
		}
	}
	var key [8]byte
	binary.BigEndian.PutUint32(key[:], backendID.Add(1))
	rand.Read(key[4:])
	if err := writeFrame(c.writer, 'K', key[:]); err != nil {
		return err
	}
	return c.ready('I')
}

func (c *connection) query(sql string) error {
	var scanner session.SQLScanner
	var statementErr, writeErr error
	empty := true
	visit := func(statement string) error {
		empty = false
		out, err := c.sess.ExecuteSQL(statement)
		if err != nil {
			statementErr = err
			return err
		}
		err = c.writeOutcome(out)
		if errors.Is(err, errResultLimit) {
			statementErr = err
		} else {
			writeErr = err
		}
		return err
	}
	err := scanner.Feed(sql, visit)
	if err == nil {
		err = scanner.Finish(visit)
	}
	switch {
	case writeErr != nil:
		return writeErr
	case errors.Is(statementErr, session.ErrBroken):
		return statementErr
	case statementErr != nil:
		return writeError(c.writer, "ERROR", sqlState(statementErr), statementErr.Error())
	case err != nil:
		return writeError(c.writer, "ERROR", "42601", err.Error())
	case empty:
		return writeFrame(c.writer, 'I', nil)
	default:
		return nil
	}
}

func (c *connection) writeOutcome(out session.Outcome) error {
	if out.Kind == session.OutcomeQuery {
		if err := writeDescription(c.writer, out.Result.Schema); err != nil {
			return err
		}
		for _, row := range out.Result.Rows {
			if err := writeRow(c.writer, row); err != nil {
				return err
			}
		}
	}
	return writeFrame(c.writer, 'C', []byte(out.CommandTag()+"\x00"))
}

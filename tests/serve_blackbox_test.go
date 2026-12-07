package e2e_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/access/paged"
)

func startWireServer(t *testing.T, path string) (string, *exec.Cmd) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, godbBinary, "serve", path, "-listen", "127.0.0.1:0")
	stderr, err := cmd.StderrPipe()
	mustOK(t, err)
	mustOK(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	reader := bufio.NewReader(stderr)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("waiting for listen address: %v", err)
		}
		if strings.Contains(line, "server listening") {
			for _, field := range strings.Fields(line) {
				if addr, ok := strings.CutPrefix(field, "addr="); ok {
					go io.Copy(io.Discard, reader)
					return addr, cmd
				}
			}
		}
		t.Log(strings.TrimSpace(line))
	}
}

func connectWire(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	mustOK(t, err)
	t.Cleanup(func() {
		conn.Close()
	})
	mustOK(t, conn.SetDeadline(time.Now().Add(10*time.Second)))
	startup := binary.BigEndian.AppendUint32(nil, 196608)
	startup = append(startup, "user\x00godb\x00database\x00godb\x00\x00"...)
	sendWire(t, conn, nil, startup)
	var authenticated bool
	for {
		kind, body := readWire(t, conn)
		switch kind {
		case 'R':
			authenticated = bytes.Equal(body, []byte{0, 0, 0, 0})
		case 'K', 'S':
		case 'Z':
			if !authenticated || string(body) != "I" {
				t.Fatalf("handshake: auth=%t ready=%q", authenticated, body)
			}
			return conn
		default:
			t.Fatalf("unexpected startup frame %c %q", kind, body)
		}
	}
}

func sendWire(t *testing.T, conn net.Conn, prefix, body []byte) {
	t.Helper()
	data := binary.BigEndian.AppendUint32(prefix, uint32(len(body)+4))
	_, err := conn.Write(append(data, body...))
	mustOK(t, err)
}

func readWire(t *testing.T, conn net.Conn) (byte, []byte) {
	t.Helper()
	var header [5]byte
	_, err := io.ReadFull(conn, header[:])
	mustOK(t, err)
	size := binary.BigEndian.Uint32(header[1:])
	if size < 4 || size > 1<<24 {
		t.Fatalf("invalid response length %d", size)
	}
	body := make([]byte, size-4)
	_, err = io.ReadFull(conn, body)
	mustOK(t, err)
	return header[0], body
}

type wireResult struct {
	code   string
	state  string
	values []string
}

type wireRowsResult struct {
	code  string
	state string
	rows  [][]string
}

func dialWireErr(addr string, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	startup := binary.BigEndian.AppendUint32(nil, 196608)
	startup = append(startup, "user\x00godb\x00database\x00godb\x00\x00"...)
	if err := sendWireErr(conn, nil, startup); err != nil {
		_ = conn.Close()
		return nil, err
	}
	var authenticated bool
	for {
		kind, body, err := readWireErr(conn)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		switch kind {
		case 'R':
			authenticated = bytes.Equal(body, []byte{0, 0, 0, 0})
		case 'K', 'S':
		case 'Z':
			if !authenticated || string(body) != "I" {
				_ = conn.Close()
				return nil, fmt.Errorf("handshake: auth=%t ready=%q", authenticated, body)
			}
			return conn, nil
		default:
			_ = conn.Close()
			return nil, fmt.Errorf("unexpected startup frame %c %q", kind, body)
		}
	}
}

func sendWireErr(conn net.Conn, prefix, body []byte) error {
	data := binary.BigEndian.AppendUint32(prefix, uint32(len(body)+4))
	_, err := conn.Write(append(data, body...))
	return err
}

func readWireErr(conn net.Conn) (byte, []byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return 0, nil, err
	}
	size := binary.BigEndian.Uint32(header[1:])
	if size < 4 || size > 1<<24 {
		return 0, nil, fmt.Errorf("invalid response length %d", size)
	}
	body := make([]byte, size-4)
	if _, err := io.ReadFull(conn, body); err != nil {
		return 0, nil, err
	}
	return header[0], body, nil
}

func queryWireRowsErr(conn net.Conn, sql string) (wireRowsResult, error) {
	if err := sendWireErr(conn, []byte{'Q'}, append([]byte(sql), 0)); err != nil {
		return wireRowsResult{}, err
	}
	var result wireRowsResult
	for {
		kind, body, err := readWireErr(conn)
		if err != nil {
			return wireRowsResult{}, err
		}
		switch kind {
		case 'T', 'I', 'C':
		case 'D':
			if len(body) < 2 {
				return wireRowsResult{}, fmt.Errorf("short DataRow: %x", body)
			}
			ncols := int(binary.BigEndian.Uint16(body[:2]))
			pos := 2
			row := make([]string, ncols)
			for i := range ncols {
				if pos+4 > len(body) {
					return wireRowsResult{}, fmt.Errorf("truncated DataRow col %d: %x", i, body)
				}
				length := int32(binary.BigEndian.Uint32(body[pos : pos+4]))
				pos += 4
				if length < 0 {
					row[i] = "NULL"
					continue
				}
				if pos+int(length) > len(body) {
					return wireRowsResult{}, fmt.Errorf("truncated DataRow value %d: %x", i, body)
				}
				row[i] = string(body[pos : pos+int(length)])
				pos += int(length)
			}
			result.rows = append(result.rows, row)
		case 'E':
			for _, field := range bytes.Split(body, []byte{0}) {
				if len(field) > 0 && field[0] == 'C' {
					result.code = string(field[1:])
				}
			}
			if result.code == "" {
				return wireRowsResult{}, fmt.Errorf("error missing SQLSTATE: %q", body)
			}
		case 'Z':
			result.state = string(body)
			return result, nil
		default:
			return wireRowsResult{}, fmt.Errorf("unexpected frame %c %q", kind, body)
		}
	}
}

func queryWire(t *testing.T, conn net.Conn, sql string) wireResult {
	t.Helper()
	sendWire(t, conn, []byte{'Q'}, append([]byte(sql), 0))
	var result wireResult
	for {
		kind, body := readWire(t, conn)
		switch kind {
		case 'T', 'I', 'C':
		case 'D':
			if len(body) < 6 || binary.BigEndian.Uint16(body) != 1 || int(binary.BigEndian.Uint32(body[2:])) != len(body)-6 {
				t.Fatalf("unexpected DataRow: %x", body)
			}
			result.values = append(result.values, string(body[6:]))
		case 'E':
			for _, field := range bytes.Split(body, []byte{0}) {
				if len(field) > 0 && field[0] == 'C' {
					result.code = string(field[1:])
				}
			}
			if result.code == "" {
				t.Fatalf("error missing SQLSTATE: %q", body)
			}
		case 'Z':
			result.state = string(body)
			return result
		default:
			t.Fatalf("unexpected frame %c %q", kind, body)
		}
	}
}

func TestServeBlackbox(t *testing.T) {
	path := filepath.Join(t.TempDir(), "serve.db")
	addr, cmd := startWireServer(t, path)
	conn := connectWire(t, addr)
	if got := queryWire(t, conn, "SELECT * FROM missing_table"); (got.code != "42P01" && got.code != "0A000") || got.state != "I" {
		t.Fatalf("database error = %+v", got)
	}
	if got := queryWire(t, conn, "SELECT 'unterminated"); got.code != "42601" || got.state != "I" {
		t.Fatalf("query error = %+v", got)
	}
	if got := queryWire(t, conn, "/* 空查询 */"); got.code != "" || got.state != "I" {
		t.Fatalf("empty query after error = %+v", got)
	}
	mustOK(t, cmd.Process.Signal(syscall.SIGTERM))
	mustOK(t, cmd.Wait())
	reopened, err := paged.OpenStore(path)
	mustOK(t, err)
	mustOK(t, reopened.Close())
}

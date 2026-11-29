package pgwire

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/lainniay/godb/cmd/godb/internal/session"
)

const drainGrace = 2 * time.Second

// Server 在一个存储实例上为每个连接分配独立会话
type Server struct {
	Instance   *session.Instance
	NewSession func() *session.Session
	MaxConns   int
	Logger     *slog.Logger
}

// Serve 接管监听套接字和实例，排空连接后关库，实例熔断时返回 ErrBroken
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	stopped := make(chan struct{})
	defer close(stopped)
	go func() {
		select {
		case <-ctx.Done():
		case <-s.Instance.Done():
		case <-stopped:
			return
		}
		l.Close()
	}()

	s.Logger.Info("server listening", "addr", l.Addr().String())
	clients := connections{active: make(map[net.Conn]struct{})}
	var acceptErr error
	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() == nil && !s.Instance.Broken() {
				acceptErr = err
			}
			break
		}
		if ctx.Err() != nil || s.Instance.Broken() {
			conn.Close()
			break
		}
		if !clients.add(conn, s.MaxConns) {
			conn.SetWriteDeadline(time.Now().Add(time.Second))
			writeError(conn, "FATAL", "53300", "too many connections")
			conn.Close()
			continue
		}
		go s.handle(ctx, conn, &clients)
	}
	l.Close()
	drainErr := clients.drain(s.Instance.Done())
	closeErr := s.Instance.Close()
	if s.Instance.Broken() {
		closeErr = errors.Join(session.ErrBroken, closeErr)
	}
	err := errors.Join(acceptErr, drainErr, closeErr)
	s.Logger.Info("server stopped", "error", err)
	return err
}

func (s *Server) handle(ctx context.Context, conn net.Conn, clients *connections) {
	defer clients.remove(conn)
	sess := s.NewSession()
	err := serveConn(conn, sess)
	conn.Close()
	if errors.Is(err, session.ErrBroken) {
		s.Logger.Error("connection lost database instance", "remote", conn.RemoteAddr(), "error", err)
	} else if err != nil && !errors.Is(err, io.EOF) && ctx.Err() == nil && !s.Instance.Broken() {
		s.Logger.Warn("connection ended", "remote", conn.RemoteAddr(), "error", err)
	}
	if err := sess.Close(); err != nil {
		s.Logger.Error("session close failed", "error", err)
	}
}

type connections struct {
	mu      sync.Mutex
	active  map[net.Conn]struct{}
	drained chan struct{}
}

func (c *connections) add(conn net.Conn, max int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.active) >= max {
		return false
	}
	c.active[conn] = struct{}{}
	return true
}

func (c *connections) remove(conn net.Conn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.active, conn)
	if c.drained != nil && len(c.active) == 0 {
		close(c.drained)
	}
}

func (c *connections) drain(broken <-chan struct{}) error {
	c.mu.Lock()
	if len(c.active) == 0 {
		c.mu.Unlock()
		return nil
	}
	c.drained = make(chan struct{})
	for conn := range c.active {
		conn.SetReadDeadline(time.Now())
	}
	c.mu.Unlock()
	timer := time.NewTimer(drainGrace)
	defer timer.Stop()
	select {
	case <-c.drained:
		return nil
	case <-timer.C:
	}
	c.mu.Lock()
	for conn := range c.active {
		conn.Close()
	}
	c.mu.Unlock()
	select {
	case <-c.drained:
		return nil
	case <-broken:
		return errors.New("timed out draining connections to disabled instance")
	}
}

package session

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
)

// Instance 管理共享存储；Done 在首次熔断时关闭，所有会话排空后由所有者调用 Close
type Instance struct {
	store     access.DataAccess
	hooks     StoreHooks
	logger    *slog.Logger
	broken    atomic.Bool
	disabled  chan struct{}
	closeOnce sync.Once
	closed    chan struct{}
	closeErr  error
}

func NewInstance(store access.DataAccess, hooks StoreHooks, logger *slog.Logger) *Instance {
	if store == nil || logger == nil {
		panic("missing required instance dependency")
	}
	return &Instance{
		store: store, hooks: hooks, logger: logger,
		disabled: make(chan struct{}), closed: make(chan struct{}),
	}
}

func (i *Instance) Broken() bool {
	return i.broken.Load()
}

func (i *Instance) Done() <-chan struct{} {
	return i.disabled
}

func (i *Instance) Disable(cause error) error {
	if i.broken.CompareAndSwap(false, true) {
		close(i.disabled)
	}
	return errors.Join(ErrBroken, cause)
}

func (i *Instance) Close() error {
	i.closeOnce.Do(func() {
		go i.closeStore()
	})
	select {
	case <-i.closed:
		return i.closeErr
	case <-i.disabled:
	}
	select {
	case <-i.closed:
		return i.closeErr
	default:
	}
	// 内核 panic 可能遗留存储锁，熔断后只做限时等待
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-i.closed:
		return i.closeErr
	case <-timer.C:
		return errors.New("database close timed out")
	}
}

func (i *Instance) closeStore() {
	defer close(i.closed)
	defer func() {
		if failure := recover(); failure != nil {
			i.logger.Error("database close panicked", "panic", failure, "stack", string(debug.Stack()))
			i.closeErr = i.Disable(fmt.Errorf("database close panicked: %v", failure))
		}
	}()
	if i.hooks.Close != nil {
		i.closeErr = i.hooks.Close()
		if errors.Is(i.closeErr, dberr.ErrCommitUncertain) {
			i.closeErr = i.Disable(i.closeErr)
		}
	}
}

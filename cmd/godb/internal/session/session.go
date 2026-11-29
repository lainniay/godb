package session

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
	"github.com/lainniay/godb/internal/physical"
)

// OutcomeKind 标识单条 SQL 语句的执行结果类别
type OutcomeKind uint8

const (
	OutcomeQuery OutcomeKind = iota + 1
	OutcomeMutation
	OutcomeDDL
	OutcomeTxnControl
)

// Outcome 承载强类型分型后的单条 SQL 执行结果
type Outcome struct {
	Kind   OutcomeKind
	Result *execution.ExecResult
}

// StoreHooks 封装具体存储引擎在启动边缘注入的可选运维能力
type StoreHooks struct {
	Stats      func() physical.Stats
	Checkpoint func() error
	Close      func() error
}

// ErrBroken 表示存储实例因 panic 或提交结果未知已被停用，须重开数据库
var ErrBroken = errors.New("database instance is unusable; reopen the database")

// Session 协调单会话的自动提交、显式事务生命周期与异常隔离
type Session struct {
	store     access.DataAccess
	interp    interpreter.Interpreter
	opt       interpreter.Optimizer
	txnMgr    execution.TxnManager
	exec      execution.Executor
	hooks     StoreHooks
	logger    *slog.Logger
	activeTxn execution.TxnContext
	broken    bool
}

// New 构造会话并要求全部必备依赖在边界处已完成初始化
func New(store access.DataAccess, interp interpreter.Interpreter, opt interpreter.Optimizer, txnMgr execution.TxnManager, exec execution.Executor, hooks StoreHooks, logger *slog.Logger) *Session {
	if store == nil || interp == nil || txnMgr == nil || exec == nil || logger == nil {
		panic("missing required session dependency")
	}
	return &Session{
		store:  store,
		interp: interp,
		opt:    opt,
		txnMgr: txnMgr,
		exec:   exec,
		hooks:  hooks,
		logger: logger,
	}
}

func (s *Session) ActiveTxn() execution.TxnContext {
	return s.activeTxn
}

func (s *Session) Broken() bool {
	return s.broken
}

func (s *Session) Hooks() StoreHooks {
	return s.hooks
}

// Request 在统一 panic 与 ErrCommitUncertain 隔离边界内执行数据库操作
func (s *Session) Request(run func() error) (err error) {
	if s.broken {
		return ErrBroken
	}
	defer func() {
		if failure := recover(); failure != nil {
			s.logger.Error("database request panicked", "panic", failure, "stack", string(debug.Stack()))
			err = s.disable(fmt.Errorf("database request panicked: %v", failure))
		}
	}()
	err = run()
	if errors.Is(err, dberr.ErrCommitUncertain) && !s.broken {
		return s.disable(err)
	}
	return err
}

func (s *Session) disable(cause error) error {
	s.broken = true
	s.activeTxn = nil
	closeStore := s.hooks.Close
	s.hooks.Close = nil
	if closeStore == nil {
		return errors.Join(cause, ErrBroken)
	}

	// 内核 panic 可能留下未释放的存储锁，异步限时关闭避免卡死
	done := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if failure := recover(); failure != nil {
				s.logger.Error("database close panicked", "panic", failure, "stack", string(debug.Stack()))
				err = fmt.Errorf("database close panicked: %v", failure)
			}
			done <- err
		}()
		err = closeStore()
	}()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case err := <-done:
		return errors.Join(cause, ErrBroken, err)
	case <-timer.C:
		return errors.Join(cause, ErrBroken, errors.New("database close timed out"))
	}
}

// Shutdown 回滚未结束的显式事务并关闭底层存储实例
func (s *Session) Shutdown() error {
	if s.broken {
		return nil
	}
	return s.Request(func() error {
		var err error
		if s.activeTxn != nil {
			err = s.txnMgr.Rollback(s.activeTxn)
			s.activeTxn = nil
		}
		if s.hooks.Close != nil {
			closeStore := s.hooks.Close
			s.hooks.Close = nil
			err = errors.Join(err, closeStore())
		}
		return err
	})
}

// ExecuteSQL 在当前会话上下文中编译、优化并执行单条 SQL 语句
func (s *Session) ExecuteSQL(sql string) (out Outcome, err error) {
	err = s.Request(func() error {
		out, err = s.execute(sql)
		return err
	})
	return out, err
}

func (s *Session) execute(sql string) (Outcome, error) {
	if s.activeTxn != nil {
		return s.executeExplicit(sql)
	}

	txn, err := s.txnMgr.Begin()
	if err != nil {
		return Outcome{}, err
	}
	view := txn.CatalogView()
	stmt, err := s.interp.Compile(sql, view)
	if err != nil {
		return Outcome{}, s.rollbackImplicit(txn, err)
	}
	if control, ok := stmt.(*plan.TransactionControl); ok {
		if control.Action == plan.TxnBegin {
			s.activeTxn = txn
			return Outcome{Kind: OutcomeTxnControl}, nil
		}
		err := fmt.Errorf("%s requires an active transaction", control.Action)
		return Outcome{}, s.rollbackImplicit(txn, err)
	}

	out, err := s.executePlan(txn, view, stmt.(plan.Plan))
	if err == nil {
		err = s.txnMgr.Commit(txn)
	}
	if err != nil {
		return Outcome{}, s.rollbackImplicit(txn, err)
	}
	return out, nil
}

func (s *Session) rollbackImplicit(txn execution.TxnContext, err error) error {
	if errors.Is(err, dberr.ErrCommitUncertain) {
		return err
	}
	switch txn.State() {
	case execution.TxnActive, execution.TxnAborted:
		return errors.Join(err, s.txnMgr.Rollback(txn))
	case execution.TxnCommitted, execution.TxnRolledBack:
		return err
	default:
		panic("invalid transaction state")
	}
}

func (s *Session) executeExplicit(sql string) (Outcome, error) {
	txn := s.activeTxn
	view := txn.CatalogView()
	stmt, err := s.interp.Compile(sql, view)
	control, isControl := stmt.(*plan.TransactionControl)
	if txn.State() == execution.TxnAborted && (err != nil || !isControl || control.Action != plan.TxnRollback) {
		return Outcome{}, dberr.ErrTxnAborted
	}
	if err != nil {
		return Outcome{}, err
	}
	if !isControl {
		return s.executePlan(txn, view, stmt.(plan.Plan))
	}
	switch control.Action {
	case plan.TxnBegin:
		return Outcome{}, errors.New("transaction already active")
	case plan.TxnCommit, plan.TxnRollback:
		_, err = s.exec.Execute(txn, control)
		if !errors.Is(err, dberr.ErrCommitUncertain) {
			switch txn.State() {
			case execution.TxnCommitted, execution.TxnRolledBack:
				s.activeTxn = nil
			}
		}
		if err != nil {
			return Outcome{}, err
		}
		return Outcome{Kind: OutcomeTxnControl}, nil
	default:
		panic("invalid transaction action")
	}
}

func (s *Session) executePlan(txn execution.TxnContext, view access.CatalogView, p plan.Plan) (Outcome, error) {
	p, err := s.optimize(p, view)
	if err != nil {
		return Outcome{}, err
	}
	var kind OutcomeKind
	switch p.(type) {
	case plan.QueryPlan:
		kind = OutcomeQuery
	case plan.MutationPlan:
		kind = OutcomeMutation
	case plan.DDLPlan:
		kind = OutcomeDDL
	default:
		panic("invalid plan kind")
	}
	result, err := s.exec.Execute(txn, p)
	if err != nil {
		return Outcome{}, err
	}
	return Outcome{Kind: kind, Result: result}, nil
}

func (s *Session) optimize(p plan.Plan, view access.CatalogView) (plan.Plan, error) {
	if s.opt == nil {
		return p, nil
	}
	return s.opt.Optimize(p, view)
}

// Explain 编译并优化单条 SQL，返回静态执行计划而不执行
func (s *Session) Explain(sql string) (stmt plan.Statement, err error) {
	err = s.WithCatalog(func(view access.CatalogView) error {
		stmt, err = s.interp.Compile(sql, view)
		if err != nil {
			return err
		}
		if p, ok := stmt.(plan.Plan); ok {
			stmt, err = s.optimize(p, view)
		}
		return err
	})
	return stmt, err
}

// TxnCatalog 将底层事务句柄包装为只读 CatalogView
type TxnCatalog struct {
	Store access.CatalogAccess
	Txn   access.Txn
}

func (c TxnCatalog) GetTableByName(name string) (*access.TableSchema, error) {
	return c.Store.GetTableByName(c.Txn, name)
}

func (c TxnCatalog) GetTableByID(id access.TableID) (*access.TableSchema, error) {
	return c.Store.GetTableByID(c.Txn, id)
}

func (c TxnCatalog) ListTables() ([]*access.TableSchema, error) {
	return c.Store.ListTables(c.Txn)
}

// WithCatalog 在当前显式事务或临时只读事务下提供只读元数据视图
func (s *Session) WithCatalog(use func(access.CatalogView) error) error {
	return s.Request(func() error {
		if s.activeTxn != nil {
			if s.activeTxn.State() == execution.TxnAborted {
				return dberr.ErrTxnAborted
			}
			return use(s.activeTxn.CatalogView())
		}
		txn, err := s.store.Begin()
		if err != nil {
			return err
		}
		err = use(TxnCatalog{
			Store: s.store,
			Txn:   txn,
		})
		if errors.Is(err, dberr.ErrCommitUncertain) {
			return err
		}
		return errors.Join(err, s.store.Rollback(txn))
	})
}

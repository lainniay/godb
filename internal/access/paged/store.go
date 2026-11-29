package paged

import (
	"errors"
	"iter"
	"sync"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/catalog"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

var _ access.DataAccess = (*Store)(nil)

// Store 为分页数据库提供并发只读事务和单个延迟升级的写事务
type Store struct {
	batchMu   sync.Mutex
	mu        sync.Mutex
	writeMu   sync.Mutex
	db        *catalog.Database
	nextTxnID access.TxnID
	writeTxn  *pagedTxn
	txns      map[*pagedTxn]struct{}
	closed    bool
	closeDone chan struct{}
}

type pagedTxn struct {
	id              access.TxnID
	store           *Store
	mu              sync.Mutex
	snap            *catalog.Snapshot
	writer          bool
	state           txnState
	cursors         map[*cursorState]struct{}
	tables          map[access.TableID]*txnTable
	writeEpoch      uint64
	snapshotCursors int
}

type txnState uint8

const (
	txnActive txnState = iota
	txnEnded
	txnStoreClosed
)

func (t *pagedTxn) ID() access.TxnID {
	return t.id
}

// CreateStore 创建并打开空的分页数据库
func CreateStore(path string) (*Store, error) {
	return CreateStoreWithOptions(path, physical.Options{})
}

// CreateStoreWithOptions 按指定物理选项创建并打开空的分页数据库
func CreateStoreWithOptions(path string, opts physical.Options) (*Store, error) {
	db, err := catalog.CreateWithOptions(path, opts)
	if err != nil {
		return nil, err
	}
	return newStore(db), nil
}

// OpenStore 打开已有分页数据库
func OpenStore(path string) (*Store, error) {
	return OpenStoreWithOptions(path, physical.Options{})
}

// OpenStoreWithOptions 按指定物理选项打开已有分页数据库
func OpenStoreWithOptions(path string, opts physical.Options) (*Store, error) {
	db, err := catalog.OpenWithOptions(path, opts)
	if err != nil {
		return nil, err
	}
	return newStore(db), nil
}

func newStore(db *catalog.Database) *Store {
	return &Store{
		db:        db,
		txns:      make(map[*pagedTxn]struct{}),
		closeDone: make(chan struct{}),
	}
}

// Stats 返回当前缓存与 WAL 统计快照
func (s *Store) Stats() physical.Stats {
	return s.db.Arena().Stats()
}

// Checkpoint 将最老活动快照允许的已提交变更刷入主文件
func (s *Store) Checkpoint() error {
	return s.db.Arena().Checkpoint()
}

// Close 结束活动事务并等待已入队的提交落盘，然后关闭数据库
func (s *Store) Close() error {
	txns, owner := s.detachTransactions()
	if !owner {
		<-s.closeDone
		return nil
	}
	return s.finishClose(txns)
}

func (s *Store) detachTransactions() ([]*pagedTxn, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false
	}
	s.closed = true
	txns := make([]*pagedTxn, 0, len(s.txns))
	for t := range s.txns {
		txns = append(txns, t)
	}
	s.txns = nil
	s.writeTxn = nil
	return txns, true
}

func (s *Store) finishClose(txns []*pagedTxn) error {
	defer close(s.closeDone)
	var err error
	for _, t := range txns {
		t.mu.Lock()
		err = errors.Join(err, t.closeLocked(txnStoreClosed))
		t.mu.Unlock()
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return errors.Join(err, s.db.Close())
}

func (s *Store) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *Store) Begin() (access.Txn, error) {
	if s.isClosed() {
		return nil, dberr.ErrArenaClosed
	}
	snap, err := s.db.Snapshot()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.Join(dberr.ErrArenaClosed, snap.Close())
	}
	t := s.registerTxnLocked(snap)
	s.mu.Unlock()
	return t, nil
}

func (s *Store) registerTxnLocked(snap *catalog.Snapshot) *pagedTxn {
	s.nextTxnID++
	t := &pagedTxn{
		id:    s.nextTxnID,
		store: s,
		snap:  snap,
	}
	s.txns[t] = struct{}{}
	return t
}

func (s *Store) lockTxn(txn access.Txn) (*pagedTxn, error) {
	t, ok := txn.(*pagedTxn)
	if !ok || t == nil || t.store != s {
		return nil, dberr.ErrTxnClosed
	}
	t.mu.Lock()
	if t.state != txnActive {
		t.mu.Unlock()
		return nil, dberr.ErrTxnClosed
	}
	return t, nil
}

func (s *Store) lockRead(txn access.Txn) (*pagedTxn, *catalog.ReadDatabase, error) {
	t, err := s.lockTxn(txn)
	if err != nil {
		return nil, nil, err
	}
	if t.writer {
		s.writeMu.Lock()
		return t, s.db.ReadView(), nil
	}
	return t, &t.snap.ReadDatabase, nil
}

func (t *pagedTxn) unlockRead() {
	if t.writer {
		t.store.writeMu.Unlock()
	}
	t.mu.Unlock()
}

func (s *Store) lockWrite(txn access.Txn) (*pagedTxn, error) {
	t, err := s.lockTxn(txn)
	if err != nil {
		return nil, err
	}
	s.writeMu.Lock()
	if err := s.upgradeToWriter(t); err != nil {
		t.unlockWrite()
		return nil, err
	}
	t.writeEpoch++
	return t, nil
}

func (t *pagedTxn) unlockWrite() {
	t.store.writeMu.Unlock()
	t.mu.Unlock()
}

func (s *Store) upgradeToWriter(t *pagedTxn) error {
	if t.writer {
		if s.isClosed() {
			return dberr.ErrArenaClosed
		}
		return nil
	}
	s.mu.Lock()
	switch {
	case s.closed:
		s.mu.Unlock()
		return dberr.ErrArenaClosed
	case s.writeTxn != nil || s.db.StagedLSN() != t.snap.LSN():
		s.mu.Unlock()
		return dberr.ErrTxnConflict
	}
	s.writeTxn = t
	t.writer = true
	t.tables = nil
	s.mu.Unlock()

	if t.snapshotCursors == 0 {
		return t.closeSnapshot()
	}
	return nil
}

func (t *pagedTxn) closeSnapshot() error {
	if t.snap == nil {
		return nil
	}
	err := t.snap.Close()
	t.snap = nil
	return err
}

func (t *pagedTxn) closeLocked(state txnState) error {
	if t.state != txnActive {
		return nil
	}
	t.state = state
	for c := range t.cursors {
		c.release()
	}
	t.cursors = nil
	t.tables = nil
	t.snapshotCursors = 0
	return t.closeSnapshot()
}

func (s *Store) endTxn(t *pagedTxn) error {
	err := t.closeLocked(txnEnded)
	s.mu.Lock()
	delete(s.txns, t)
	if s.writeTxn == t {
		s.writeTxn = nil
	}
	s.mu.Unlock()
	return err
}

func (s *Store) Commit(txn access.Txn) error {
	done, err := s.stageCommit(txn)
	return s.waitCommit(done, err)
}

func (s *Store) stageCommit(txn access.Txn) (<-chan error, error) {
	t, err := s.lockTxn(txn)
	if err != nil {
		return nil, err
	}
	defer t.mu.Unlock()
	if !t.writer {
		return nil, s.endTxn(t)
	}
	return s.stageWriter(t)
}

func (s *Store) stageWriter(t *pagedTxn) (<-chan error, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.isClosed() {
		return nil, dberr.ErrTxnClosed
	}
	done, err := s.db.CommitAsync()
	if err != nil {
		return nil, err
	}
	return done, s.endTxn(t)
}

func (s *Store) waitCommit(done <-chan error, err error) error {
	if done != nil {
		if flushErr := <-done; flushErr != nil {
			err = errors.Join(err, flushErr)
		}
	}
	if errors.Is(err, dberr.ErrCommitUncertain) {
		return errors.Join(err, s.Close())
	}
	return err
}

// Batch 串行执行写事务 fn，并通过 WAL 组提交合并持久化同步
// fn 返回错误或 panic 时撤销尚未结束的事务，同一 Store 的 Batch 不可嵌套
func (s *Store) Batch(fn func(txn access.Txn) error) error {
	done, err, uncertain := s.stageBatch(fn)
	if done == nil && !uncertain {
		return err
	}
	return s.waitCommit(done, err)
}

func (s *Store) stageBatch(fn func(access.Txn) error) (done <-chan error, err error, uncertain bool) {
	s.batchMu.Lock()
	defer s.batchMu.Unlock()
	t, err := s.beginBatch()
	if err != nil {
		return nil, err, false
	}
	defer func() {
		if done != nil || uncertain {
			return
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.state == txnActive {
			if rollbackErr := s.rollbackLocked(t); rollbackErr != nil && !errors.Is(rollbackErr, dberr.ErrTxnClosed) {
				err = errors.Join(err, rollbackErr)
			}
		}
	}()
	if err := fn(t); err != nil {
		return nil, err, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	switch t.state {
	case txnActive:
		done, err = s.stageWriter(t)
		return done, err, errors.Is(err, dberr.ErrCommitUncertain)
	case txnEnded:
		return nil, nil, false
	case txnStoreClosed:
		return nil, dberr.ErrTxnClosed, false
	default:
		panic("invalid transaction state")
	}
}

func (s *Store) beginBatch() (*pagedTxn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return nil, dberr.ErrArenaClosed
	case s.writeTxn != nil:
		return nil, dberr.ErrTxnConflict
	}
	t := s.registerTxnLocked(nil)
	t.writer = true
	s.writeTxn = t
	return t, nil
}

func (s *Store) Rollback(txn access.Txn) error {
	t, err := s.lockTxn(txn)
	if err != nil {
		return err
	}
	defer t.mu.Unlock()
	return s.rollbackLocked(t)
}

func (s *Store) rollbackLocked(t *pagedTxn) error {
	if !t.writer {
		return s.endTxn(t)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.isClosed() {
		return dberr.ErrTxnClosed
	}
	return errors.Join(s.db.Rollback(), s.endTxn(t))
}

type cursorState struct {
	stop func()
}

func (c *cursorState) release() {
	if c.stop != nil {
		c.stop()
		c.stop = nil
	}
}

type storeCursor[T any] struct {
	txn    *pagedTxn
	state  cursorState
	next   func() (T, error, bool)
	writer bool
	closed bool
}

func newStoreCursor[T any](t *pagedTxn, seq iter.Seq2[T, error]) *storeCursor[T] {
	c := &storeCursor[T]{
		txn:    t,
		writer: t.writer,
	}
	if seq != nil {
		next, stop := iter.Pull2(seq)
		c.next = next
		c.state.stop = func() {
			stop()
			c.next = nil
		}
		if t.cursors == nil {
			t.cursors = make(map[*cursorState]struct{})
		}
		if !c.writer {
			t.snapshotCursors++
		}
		t.cursors[&c.state] = struct{}{}
	}
	return c
}

func (c *storeCursor[T]) Next() (T, bool, error) {
	t := c.txn
	t.mu.Lock()
	defer t.mu.Unlock()
	var zero T
	if c.closed {
		return zero, false, nil
	}
	if t.state != txnActive {
		return zero, false, dberr.ErrTxnClosed
	}
	if c.next == nil {
		return zero, false, nil
	}
	if c.writer {
		t.store.writeMu.Lock()
		defer t.store.writeMu.Unlock()
	}
	entry, err, ok := c.next()
	if err != nil || !ok {
		if closeErr := c.release(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		return zero, false, err
	}
	return entry, true, nil
}

func (c *storeCursor[T]) release() error {
	if c.state.stop == nil {
		return nil
	}
	c.state.release()
	t := c.txn
	delete(t.cursors, &c.state)
	if !c.writer {
		t.snapshotCursors--
		if t.writer && t.snapshotCursors == 0 {
			return t.closeSnapshot()
		}
	}
	return nil
}

func (c *storeCursor[T]) Close() error {
	t := c.txn
	t.mu.Lock()
	defer t.mu.Unlock()
	if c.writer && t.state == txnActive {
		t.store.writeMu.Lock()
		defer t.store.writeMu.Unlock()
	}
	c.closed = true
	return c.release()
}

func (s *Store) GetTableByID(txn access.Txn, id access.TableID) (*access.TableSchema, error) {
	t, db, err := s.lockRead(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockRead()
	table, err := t.table(db, id)
	if err != nil {
		return nil, err
	}
	return table.schemaCopy(), nil
}

func (s *Store) GetTableByName(txn access.Txn, name string) (*access.TableSchema, error) {
	t, db, err := s.lockRead(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockRead()
	return db.GetTableByName(name)
}

func (s *Store) ListTables(txn access.Txn) ([]*access.TableSchema, error) {
	t, db, err := s.lockRead(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockRead()
	return db.ListTables()
}

func (s *Store) CreateTable(txn access.Txn, schema *access.TableSchema) (*access.TableSchema, error) {
	t, err := s.lockWrite(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockWrite()
	return s.db.CreateTable(schema)
}

func (s *Store) DropTable(txn access.Txn, id access.TableID) error {
	t, err := s.lockWrite(txn)
	if err != nil {
		return err
	}
	defer t.unlockWrite()
	delete(t.tables, id)
	return s.db.DropTable(id)
}

func (s *Store) AlterTable(txn access.Txn, id access.TableID, action access.AlterAction) (*access.TableSchema, error) {
	t, err := s.lockWrite(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockWrite()
	delete(t.tables, id)
	return s.db.AlterTable(id, action)
}

func (s *Store) CreateIndex(txn access.Txn, schema *access.IndexSchema) (*access.IndexSchema, error) {
	t, err := s.lockWrite(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockWrite()
	if schema != nil {
		delete(t.tables, schema.TableID)
	}
	return s.db.CreateIndex(schema)
}

func (s *Store) DropIndex(txn access.Txn, tableID access.TableID, indexID access.IndexID) error {
	t, err := s.lockWrite(txn)
	if err != nil {
		return err
	}
	defer t.unlockWrite()
	delete(t.tables, tableID)
	return s.db.DropIndex(tableID, indexID)
}

package catalog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

const (
	pageSizeShift        = 12
	catalogSlotSizeShift = 3
	catalogLevels        = 2

	pageSize            = btree.PageSize
	catalogSlotSize     = 1 << catalogSlotSizeShift
	catalogSlotsPerPage = pageSize / catalogSlotSize
	catalogBitsPerLevel = pageSizeShift - catalogSlotSizeShift
	catalogSlotMask     = catalogSlotsPerPage - 1
	tableIDBits         = catalogLevels * catalogBitsPerLevel
	maxTableID          = (1 << tableIDBits) - 1

	catalogValidMask  uint64 = 1 << (catalogSlotSize*8 - 1)
	catalogPageIDMask        = catalogValidMask - 1
)

const (
	metaSignature    = "GDBMETA1"
	nextTableOffset  = len(metaSignature)
	nextIndexOffset  = nextTableOffset + 8
	tableDirOffset   = nextIndexOffset + 8
	schemaTreeOffset = tableDirOffset + 8
)

func initialMeta(tableDir, schemaTree physical.PageID) []byte {
	data := []byte(metaSignature)
	data = binary.BigEndian.AppendUint64(data, 1)
	data = binary.BigEndian.AppendUint64(data, 1)
	data = binary.BigEndian.AppendUint64(data, uint64(tableDir))
	return binary.BigEndian.AppendUint64(data, uint64(schemaTree))
}

func metaRoots(data []byte) (physical.PageID, physical.PageID, error) {
	if string(data[:len(metaSignature)]) != metaSignature {
		return 0, 0, errors.New("invalid database meta signature")
	}
	if binary.BigEndian.Uint64(data[nextTableOffset:]) > maxTableID {
		return 0, 0, errors.New("invalid next table ID in database meta")
	}
	dir := physical.PageID(binary.BigEndian.Uint64(data[tableDirOffset:]))
	schemas := physical.PageID(binary.BigEndian.Uint64(data[schemaTreeOffset:]))
	if dir == 0 || schemas == 0 || dir == schemas {
		return 0, 0, errors.New("invalid directory or schema tree root in database meta")
	}
	return dir, schemas, nil
}

func readMetaRoots(meta btree.ReadPage) (physical.PageID, physical.PageID, error) {
	data, err := meta.Read()
	if err != nil {
		return 0, 0, err
	}
	return metaRoots(data)
}

func (db *Database) allocateTableID() (access.TableID, error) {
	id, _, err := db.reserveCatalogIDs(true, 0)
	return id, err
}

func (db *Database) allocateIndexID() (access.IndexID, error) {
	_, id, err := db.reserveCatalogIDs(false, 1)
	return id, err
}

func (db *Database) reserveCatalogIDs(table bool, indexes int) (access.TableID, access.IndexID, error) {
	data, err := db.meta.Read()
	if err != nil {
		return 0, 0, err
	}
	var tableID access.TableID
	if table {
		next := binary.BigEndian.Uint64(data[nextTableOffset:])
		if next == 0 {
			return 0, 0, errors.New("database ID space exhausted")
		}
		tableID = access.TableID(next)
		if next == maxTableID {
			next = 0
		} else {
			next++
		}
		binary.BigEndian.PutUint64(data[nextTableOffset:], next)
	}
	var firstIndexID uint64
	if indexes > 0 {
		firstIndexID = binary.BigEndian.Uint64(data[nextIndexOffset:])
		if firstIndexID == 0 || uint64(indexes-1) > math.MaxUint64-firstIndexID {
			return 0, 0, errors.New("database ID space exhausted")
		}
		binary.BigEndian.PutUint64(data[nextIndexOffset:], firstIndexID+uint64(indexes))
	}
	if err := db.meta.Write(data); err != nil {
		return 0, 0, err
	}
	return tableID, access.IndexID(firstIndexID), nil
}

// Database 将表目录、系统 Schema 树和数据树的修改纳入同一 Arena 批次
type Database struct {
	ReadDatabase
	arena       *physical.Arena
	meta        physical.Page
	directory   tableDirectory
	schemas     *btree.BTree
	snapshotMu  sync.Mutex
	latestRoots atomic.Pointer[snapshotRoots]
}

type snapshotRoots struct {
	lsn        uint64
	directory  physical.PageID
	schemas    physical.PageID
	schemaNode btree.RootNode
}

// ReadDatabase 提供基于单个页视图（快照或活动批次）的只读目录与元数据访问
type ReadDatabase struct {
	pages     btree.PageReader
	directory *readTableDirectory
	schemas   *btree.ReadBTree
}

// Pages 返回该只读视图底层的页读取器
func (db *ReadDatabase) Pages() btree.PageReader {
	return db.pages
}

// Snapshot 绑定一个物理只读快照及其已校验的目录根视图
type Snapshot struct {
	ReadDatabase
	snap *physical.Snapshot
}

// Create 以 4096 字节页新建数据库，返回时空目录和系统 Schema 树已提交
func Create(path string) (*Database, error) {
	return CreateWithOptions(path, physical.Options{})
}

// CreateWithOptions 按指定物理选项以 4096 字节页新建数据库
func CreateWithOptions(path string, opts physical.Options) (*Database, error) {
	arena, err := physical.CreateWithOptions(path, pageSize, opts)
	if err != nil {
		return nil, err
	}
	original, err := os.Stat(path)
	if err != nil {
		return nil, errors.Join(err, arena.Close())
	}
	db, err := initializeDatabase(arena)
	if err == nil {
		return db, nil
	}
	err = errors.Join(err, arena.Close())
	if !errors.Is(err, dberr.ErrCommitUncertain) {
		if current, statErr := os.Stat(path); statErr == nil && os.SameFile(original, current) {
			err = errors.Join(err, os.Remove(path))
		}
	}
	return nil, err
}

func initializeDatabase(arena *physical.Arena) (*Database, error) {
	meta, err := arena.Alloc()
	if err != nil {
		return nil, err
	}
	dir, err := arena.Alloc()
	if err != nil {
		return nil, err
	}
	schemas, err := btree.CreateBTree(arena)
	if err != nil {
		return nil, err
	}
	if err := meta.Write(initialMeta(dir.ID(), schemas.RootPageID())); err != nil {
		return nil, err
	}
	if err := arena.Commit(); err != nil {
		return nil, err
	}
	return newDatabase(arena, meta, dir, schemas), nil
}

// Open 校验 Arena 页大小和 Page 0，再打开表目录及系统 Schema 树
func Open(path string) (*Database, error) {
	return OpenWithOptions(path, physical.Options{})
}

// OpenWithOptions 按指定物理选项恢复并打开已有数据库
func OpenWithOptions(path string, opts physical.Options) (*Database, error) {
	arena, err := physical.OpenWithOptions(path, opts)
	if err != nil {
		return nil, err
	}
	db, err := openDatabase(arena)
	if err != nil {
		return nil, errors.Join(err, arena.Close())
	}
	return db, nil
}

func openDatabase(arena *physical.Arena) (*Database, error) {
	if size := arena.PageSize(); size != pageSize {
		return nil, fmt.Errorf("database requires %d-byte pages, got %d: %w", pageSize, size, os.ErrInvalid)
	}
	meta, err := arena.Page(0)
	if err != nil {
		return nil, err
	}
	dirID, schemaID, err := readMetaRoots(meta)
	if err != nil {
		return nil, err
	}
	dir, err := arena.Page(dirID)
	if err != nil {
		return nil, err
	}
	schemas, err := btree.OpenBTree(arena, schemaID)
	if err != nil {
		return nil, err
	}
	db := newDatabase(arena, meta, dir, schemas)
	if err := db.directory.validateRoot(); err != nil {
		return nil, err
	}
	return db, nil
}

func newDatabase(arena *physical.Arena, meta, dir physical.Page, schemas *btree.BTree) *Database {
	db := &Database{
		arena:     arena,
		meta:      meta,
		directory: newTableDirectory(arena, dir, schemas.RootPageID()),
		schemas:   schemas,
	}
	db.ReadDatabase = ReadDatabase{
		pages:     db.directory.reader,
		directory: &db.directory.readTableDirectory,
		schemas:   &schemas.ReadBTree,
	}
	return db
}

// Arena 返回底层物理页分配器，供同层 Store 打开表和索引树
func (db *Database) Arena() *physical.Arena {
	return db.arena
}

// ReadView 返回面向当前未提交批次的只读目录视图
func (db *Database) ReadView() *ReadDatabase {
	return &db.ReadDatabase
}

// Snapshot 捕获当前已持久化版本的独立只读数据库快照
func (db *Database) Snapshot() (*Snapshot, error) {
	snapshot, err := db.arena.Snapshot()
	if err != nil {
		return nil, err
	}
	reader, err := db.snapshotReader(snapshot)
	if err != nil {
		return nil, errors.Join(err, snapshot.Close())
	}
	return &Snapshot{
		ReadDatabase: reader,
		snap:         snapshot,
	}, nil
}

func (db *Database) snapshotReader(snapshot *physical.Snapshot) (ReadDatabase, error) {
	var empty ReadDatabase
	pages := btree.NewSnapshotReader(snapshot)
	lsn := snapshot.LSN()
	roots := db.latestRoots.Load()
	if roots == nil || roots.lsn != lsn {
		db.snapshotMu.Lock()
		defer db.snapshotMu.Unlock()
		roots = db.latestRoots.Load()
	}
	if roots == nil || roots.lsn != lsn {
		meta, err := pages.Page(0)
		if err != nil {
			return empty, err
		}
		dirID, schemaID, err := readMetaRoots(meta)
		if err != nil {
			return empty, err
		}
		roots = &snapshotRoots{
			lsn:       lsn,
			directory: dirID,
			schemas:   schemaID,
		}
	}
	dir, err := pages.Page(roots.directory)
	if err != nil {
		return empty, err
	}
	root, err := pages.Page(roots.schemas)
	if err != nil {
		return empty, err
	}
	if roots.schemaNode.IsZero() {
		roots.schemaNode, err = btree.ReadRootNode(root)
		if err != nil {
			return empty, err
		}
		if latest := db.latestRoots.Load(); latest == nil || latest.lsn < lsn {
			db.latestRoots.Store(roots)
		}
	}
	return ReadDatabase{
		pages: pages,
		directory: &readTableDirectory{
			reader:     pages,
			rootPage:   dir,
			schemaRoot: roots.schemas,
		},
		schemas: btree.NewReadBTree(pages, root, roots.schemaNode),
	}, nil
}

// StagedLSN 返回最近一次已入队 WAL 提交的逻辑序列号
func (db *Database) StagedLSN() uint64 {
	return db.arena.StagedLSN()
}

// CommitAsync 将当前批次提交至 WAL Flusher 队列并返回异步完成通道
func (db *Database) CommitAsync() (<-chan error, error) {
	return db.arena.CommitAsync()
}

// LSN 返回快照捕获时的已持久化提交序列号
func (s *Snapshot) LSN() uint64 {
	return s.snap.LSN()
}

// Close 归还底层物理快照的读者登记
func (s *Snapshot) Close() error {
	return s.snap.Close()
}

// Commit 原子提交当前批次，结果未知时返回 ErrCommitUncertain
func (db *Database) Commit() error {
	return db.arena.Commit()
}

// Rollback 撤销当前批次的元数据、数据页和页分配变更
func (db *Database) Rollback() error {
	return db.arena.Rollback()
}

// Close 关闭数据库并丢弃未提交的批次
func (db *Database) Close() error {
	return db.arena.Close()
}

type tableDirectory struct {
	readTableDirectory
	pages btree.PageArena
	root  physical.Page
}

type readTableDirectory struct {
	reader     btree.PageReader
	rootPage   btree.ReadPage
	schemaRoot physical.PageID
}

func newTableDirectory(arena btree.PageArena, root physical.Page, schemaRoot physical.PageID) tableDirectory {
	return tableDirectory{
		readTableDirectory: readTableDirectory{
			reader:     btree.NewArenaReader(arena),
			rootPage:   root,
			schemaRoot: schemaRoot,
		},
		pages: arena,
		root:  root,
	}
}

type directoryPath[P btree.ReadPage] struct {
	level1     []byte
	level2     []byte
	level2Page P
	tableRoot  physical.PageID
}

type dirEntry uint64

func makeDirEntry(id physical.PageID) dirEntry {
	if uint64(id) > catalogPageIDMask {
		panic("page ID exceeds directory slot width")
	}
	return dirEntry(catalogValidMask | uint64(id))
}

func (e dirEntry) isEmpty() bool {
	return e == 0
}

func (e dirEntry) isValid() bool {
	return uint64(e)&catalogValidMask != 0
}

func (e dirEntry) pageID() physical.PageID {
	return physical.PageID(uint64(e) & catalogPageIDMask)
}

func (e dirEntry) put(slot []byte) {
	binary.BigEndian.PutUint64(slot, uint64(e))
}

func directorySlot(page []byte, index access.TableID) []byte {
	offset := int(index) * catalogSlotSize
	return page[offset : offset+catalogSlotSize]
}

func (d readTableDirectory) validTarget(id, owner physical.PageID) bool {
	return id != 0 && id != d.rootPage.ID() && id != d.schemaRoot && id != owner
}

func (d readTableDirectory) readSlot(slot []byte, owner physical.PageID) (physical.PageID, error) {
	entry := dirEntry(binary.BigEndian.Uint64(slot))
	if entry.isEmpty() {
		return 0, nil
	}
	id := entry.pageID()
	if !entry.isValid() || !d.validTarget(id, owner) {
		return 0, fmt.Errorf("invalid directory slot %#x on page %d: %w", entry, owner, dberr.ErrInvalidPage)
	}
	return id, nil
}

func (d readTableDirectory) validateRoot() error {
	data, err := d.rootPage.Read()
	if err != nil {
		return err
	}
	seen := make(map[physical.PageID]struct{})
	for i := range catalogSlotsPerPage {
		id, err := d.readSlot(directorySlot(data, access.TableID(i)), d.rootPage.ID())
		if err != nil {
			return err
		}
		if id == 0 {
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			return fmt.Errorf("duplicate directory page %d: %w", id, dberr.ErrInvalidPage)
		}
		if _, err := d.reader.Page(id); err != nil {
			return err
		}
		seen[id] = struct{}{}
	}
	return nil
}

func (d readTableDirectory) path(id access.TableID) (directoryPath[btree.ReadPage], error) {
	return readDirectoryPath(d, d.rootPage, d.reader.Page, id)
}

func (d tableDirectory) path(id access.TableID) (directoryPath[physical.Page], error) {
	return readDirectoryPath(d.readTableDirectory, d.root, d.pages.Page, id)
}

func readDirectoryPath[P btree.ReadPage](d readTableDirectory, root P, getPage func(physical.PageID) (P, error), id access.TableID) (directoryPath[P], error) {
	var path directoryPath[P]
	if id == 0 || id > maxTableID {
		return path, fmt.Errorf("table ID %d outside directory range: %w", id, dberr.ErrTableNotFound)
	}
	var err error
	path.level1, err = root.Read()
	if err != nil {
		return path, err
	}
	pageID, err := d.readSlot(directorySlot(path.level1, id>>catalogBitsPerLevel), root.ID())
	if err != nil || pageID == 0 {
		return path, err
	}
	path.level2Page, err = getPage(pageID)
	if err != nil {
		return path, err
	}
	path.level2, err = path.level2Page.Read()
	if err != nil {
		return path, err
	}
	path.tableRoot, err = d.readSlot(directorySlot(path.level2, id&catalogSlotMask), pageID)
	return path, err
}

func (d readTableDirectory) lookup(id access.TableID) (physical.PageID, bool, error) {
	path, err := d.path(id)
	return path.tableRoot, path.tableRoot != 0, err
}

func (d tableDirectory) insert(id access.TableID, root physical.PageID) error {
	path, err := d.path(id)
	if err != nil {
		return err
	}
	if path.tableRoot != 0 {
		return dberr.ErrTableAlreadyExists
	}
	rootEntry := makeDirEntry(root)
	newLevel := path.level2 == nil
	if newLevel {
		path.level2Page, err = d.pages.Alloc()
		if err != nil {
			return err
		}
		makeDirEntry(path.level2Page.ID()).put(directorySlot(path.level1, id>>catalogBitsPerLevel))
		path.level2 = make([]byte, pageSize)
	}
	rootEntry.put(directorySlot(path.level2, id&catalogSlotMask))
	if err := path.level2Page.Write(path.level2); err != nil {
		return err
	}
	if newLevel {
		return d.root.Write(path.level1)
	}
	return nil
}

func (d tableDirectory) remove(id access.TableID) error {
	path, err := d.path(id)
	if err != nil {
		return err
	}
	if path.tableRoot == 0 {
		return dberr.ErrTableNotFound
	}
	clear(directorySlot(path.level2, id&catalogSlotMask))
	if len(bytes.Trim(path.level2, "\x00")) != 0 {
		return path.level2Page.Write(path.level2)
	}
	clear(directorySlot(path.level1, id>>catalogBitsPerLevel))
	if err := d.root.Write(path.level1); err != nil {
		return err
	}
	return path.level2Page.Free()
}

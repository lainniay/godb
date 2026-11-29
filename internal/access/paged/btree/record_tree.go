package btree

import (
	"bytes"
	"fmt"
	"iter"
	"os"
	"slices"
	"sort"

	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

// PageArena 提供数据库入口已校验的 4096 字节页，提交和回滚由调用方统一管理
type PageArena interface {
	Alloc() (physical.Page, error)
	Page(physical.PageID) (physical.Page, error)
}

// ReadPage 抽象只读页句柄（可由 physical.Page 或 physical.SnapshotPage 实现）
type ReadPage interface {
	ID() physical.PageID
	Read() ([]byte, error)
}

// PageReader 按页号返回同一视图中的只读页句柄
type PageReader interface {
	Page(physical.PageID) (ReadPage, error)
}

type arenaPageReader struct {
	pages PageArena
}

// NewArenaReader 将可写页分配器包装为只读页视图
func NewArenaReader(pages PageArena) PageReader {
	return arenaPageReader{
		pages: pages,
	}
}

func (r arenaPageReader) Page(id physical.PageID) (ReadPage, error) {
	return r.pages.Page(id)
}

type snapshotPageReader struct {
	snapshot *physical.Snapshot
}

// NewSnapshotReader 将物理快照包装为只读页视图
func NewSnapshotReader(snapshot *physical.Snapshot) PageReader {
	return snapshotPageReader{
		snapshot: snapshot,
	}
}

func (r snapshotPageReader) Page(id physical.PageID) (ReadPage, error) {
	return r.snapshot.Page(id)
}

// RootNode 封装已通过根范围校验的不可变根节点，用于跨只读快照复用
type RootNode struct {
	n node
}

// IsZero 报告是否尚未缓存根节点
func (r RootNode) IsZero() bool {
	return r.n == nil
}

// ReadRootNode 读取并按根页不变量校验 B+ Tree 根节点
func ReadRootNode(page ReadPage) (RootNode, error) {
	n, err := readPageNode(page, keyBounds{})
	if err != nil {
		return RootNode{}, err
	}
	return RootNode{
		n: n,
	}, nil
}

// BTree 使用固定根页保存单表的 8 字节 RowKey 和编码行
// 写操作遇到页分配或读写错误后，调用方应回滚当前 Arena 批次
type BTree struct {
	ReadBTree
	pages PageArena
	root  physical.Page
}

// ReadBTree 在只读页视图上提供记录树点查与范围扫描
type ReadBTree struct {
	reader   PageReader
	rootPage ReadPage
	rootNode node
}

type treeStep[P ReadPage] struct {
	page   P
	branch *internalNode
	index  int
	bounds keyBounds
}

type keyBounds struct {
	lower, upper *TreeKey
}

func (step treeStep[P]) childBounds(i int) keyBounds {
	bounds := step.bounds
	if i > 0 {
		bounds.lower = &step.branch.entries[i-1].key
	}
	if i < len(step.branch.entries) {
		bounds.upper = &step.branch.entries[i].key
	}
	return bounds
}

func (b keyBounds) contains(n node) bool {
	var last TreeKey
	switch n := n.(type) {
	case *leafNode:
		root := b.lower == nil && b.upper == nil
		if root && n.hasNextLeaf {
			return false
		}
		if len(n.entries) == 0 {
			return root
		}
		if b.lower != nil && n.entries[0].Key.compare(*b.lower) < 0 {
			return false
		}
		last = n.entries[len(n.entries)-1].Key
	case *internalNode:
		last = n.entries[len(n.entries)-1].key
		// 首个分隔键左边还有一个子树，因此必须严格大于下界，沿路径回到祖先也会越界
		if b.lower != nil && n.entries[0].key.compare(*b.lower) <= 0 {
			return false
		}
	default:
		panic("unknown node type")
	}
	return b.upper == nil || last.compare(*b.upper) < 0
}

// CreateBTree 在当前批次分配空树，根页引用随同该批次提交
func CreateBTree(pages PageArena) (*BTree, error) {
	root, err := pages.Alloc()
	if err != nil {
		return nil, err
	}
	var empty leafNode
	if err := writeNode(root, &empty); err != nil {
		return nil, err
	}
	return newBTree(pages, root), nil
}

// OpenBTree 按同一数据库中保存的根页号打开树
func OpenBTree(pages PageArena, rootID physical.PageID) (*BTree, error) {
	t, err := OpenBTreeForEdit(pages, rootID)
	if err != nil {
		return nil, err
	}
	t.rootNode = nil
	return t, nil
}

// OpenBTreeForEdit 打开可写记录树并保留已校验的根节点供首次下降复用
func OpenBTreeForEdit(pages PageArena, rootID physical.PageID) (*BTree, error) {
	root, n, err := readBTreeNode(pages.Page, rootID, keyBounds{})
	if err != nil {
		return nil, err
	}
	t := newBTree(pages, root)
	t.rootNode = n
	return t, nil
}

func newBTree(pages PageArena, root physical.Page) *BTree {
	return &BTree{
		ReadBTree: ReadBTree{
			reader: arenaPageReader{
				pages: pages,
			},
			rootPage: root,
		},
		pages: pages,
		root:  root,
	}
}

// OpenReadBTree 在只读页视图上打开记录树并预校验根节点
func OpenReadBTree(pages PageReader, rootID physical.PageID) (*ReadBTree, error) {
	root, n, err := readBTreeNode(pages.Page, rootID, keyBounds{})
	if err != nil {
		return nil, err
	}
	return &ReadBTree{
		reader:   pages,
		rootPage: root,
		rootNode: n,
	}, nil
}

// NewReadBTree 使用已校验的只读根页与共享根节点构造只读记录树
func NewReadBTree(reader PageReader, rootPage ReadPage, root RootNode) *ReadBTree {
	return &ReadBTree{
		reader:   reader,
		rootPage: rootPage,
		rootNode: root.n,
	}
}

// InvalidateRootCache 清除缓存的根节点，使后续遍历重新从页视图读取
func (t *ReadBTree) InvalidateRootCache() {
	t.rootNode = nil
}

// RootPageID 返回可由表目录持久保存的根页号
func (t *ReadBTree) RootPageID() physical.PageID {
	return t.rootPage.ID()
}

// Find 返回行数据的独立副本，键缺失时返回 (nil, false, nil)
func (t *ReadBTree) Find(key TreeKey) ([]byte, bool, error) {
	row, found, err := t.FindBorrowed(key)
	return bytes.Clone(row), found, err
}

// FindBorrowed 返回借用自当前页解码结果的只读行切片，调用方不得修改或长期持有
func (t *ReadBTree) FindBorrowed(key TreeKey) ([]byte, bool, error) {
	_, leaf, err := t.locate(key)
	if err != nil {
		return nil, false, err
	}
	i, found := leaf.position(key)
	if !found {
		return nil, false, nil
	}
	return leaf.entries[i].Row, true, nil
}

func (n *leafNode) position(key TreeKey) (int, bool) {
	return slices.BinarySearchFunc(n.entries, key, func(entry Entry, target TreeKey) int {
		return entry.Key.compare(target)
	})
}

func (t *ReadBTree) locate(key TreeKey) (ReadPage, *leafNode, error) {
	return locateBTree(t.rootPage, t.rootNode, t.reader.Page, key, nil)
}

func (t *BTree) locate(key TreeKey) ([]treeStep[physical.Page], physical.Page, *leafNode, error) {
	var path []treeStep[physical.Page]
	rootNode := t.rootNode
	t.rootNode = nil
	page, leaf, err := locateBTree(t.root, rootNode, t.pages.Page, key, &path)
	return path, page, leaf, err
}

func locateBTree[P ReadPage](page P, n node, getPage func(physical.PageID) (P, error), key TreeKey, path *[]treeStep[P]) (P, *leafNode, error) {
	var bounds keyBounds
	var err error
	if n == nil {
		n, err = readPageNode(page, bounds)
		if err != nil {
			return page, nil, err
		}
	}
	for {
		switch n := n.(type) {
		case *leafNode:
			return page, n, nil
		case *internalNode:
			i := sort.Search(len(n.entries), func(i int) bool {
				return n.entries[i].key.compare(key) > 0
			})
			step := treeStep[P]{
				page:   page,
				branch: n,
				index:  i,
				bounds: bounds,
			}
			if path != nil {
				*path = append(*path, step)
			}
			bounds = step.childBounds(i)
			page, err = getPage(n.childAt(i))
			if err != nil {
				return page, nil, err
			}
		default:
			panic("unknown node type")
		}
		n, err = readPageNode(page, bounds)
		if err != nil {
			return page, nil, err
		}
	}
}

func (t *BTree) readNode(id physical.PageID, bounds keyBounds) (physical.Page, node, error) {
	return readBTreeNode(t.pages.Page, id, bounds)
}

func readBTreeNode[P ReadPage](getPage func(physical.PageID) (P, error), id physical.PageID, bounds keyBounds) (P, node, error) {
	page, err := getPage(id)
	if err != nil {
		return page, nil, err
	}
	n, err := readPageNode(page, bounds)
	return page, n, err
}

func readPageNode(page ReadPage, bounds keyBounds) (node, error) {
	data, err := page.Read()
	if err != nil {
		return nil, err
	}
	n, err := decodeNode(page.ID(), data)
	if err != nil {
		return nil, fmt.Errorf("B+ tree page %d: %w", page.ID(), err)
	}
	if !bounds.contains(n) {
		return nil, fmt.Errorf("invalid node for parent key range at page %d", page.ID())
	}
	return n, nil
}

func writeNode(page physical.Page, n node) error {
	return page.Write(encodeNode(n))
}

// CheckRowSize 校验编码行长度是否在单叶页最大记录限制内
func CheckRowSize(row []byte) error {
	if len(row) > MaxRowSize {
		return fmt.Errorf("row length %d exceeds maximum %d: %w", len(row), MaxRowSize, os.ErrInvalid)
	}
	return nil
}

// Add 在当前批次插入一行，重复键返回 ErrDuplicateKey
func (t *BTree) Add(key TreeKey, row []byte) error {
	if err := CheckRowSize(row); err != nil {
		return err
	}
	return t.AddRaw(key, row)
}

// AddRaw 插入调用方已校验长度的编码行
func (t *BTree) AddRaw(key TreeKey, row []byte) error {
	path, page, leaf, err := t.locate(key)
	if err != nil {
		return err
	}
	i, found := leaf.position(key)
	if found {
		return dberr.ErrDuplicateKey
	}
	leaf.entries = slices.Insert(leaf.entries, i, Entry{
		Key: key,
		Row: row,
	})
	return t.finishGrowth(path, page, leaf)
}

// Update 按原键替换行内容，键缺失时返回 ErrRowNotFound
func (t *BTree) Update(key TreeKey, row []byte) error {
	if err := CheckRowSize(row); err != nil {
		return err
	}
	return t.UpdateRaw(key, row)
}

// RecordLocation 保存同一次持锁写操作内定位到的记录路径与叶槽位
type RecordLocation struct {
	path []treeStep[physical.Page]
	page physical.Page
	leaf *leafNode
	slot int
}

// Row 返回已定位记录的借用字节切片，调用方不得修改
func (loc RecordLocation) Row() []byte {
	return loc.leaf.entries[loc.slot].Row
}

// LocateRecord 定位指定行键并保留其祖先路径供后续 UpdateAt / DeleteAt 复用
func (t *BTree) LocateRecord(key TreeKey) (RecordLocation, error) {
	path, page, leaf, err := t.locate(key)
	if err != nil {
		return RecordLocation{}, err
	}
	slot, found := leaf.position(key)
	if !found {
		return RecordLocation{}, dberr.ErrRowNotFound
	}
	return RecordLocation{
		path: path,
		page: page,
		leaf: leaf,
		slot: slot,
	}, nil
}

// UpdateRaw 按原键替换调用方已校验长度的编码行
func (t *BTree) UpdateRaw(key TreeKey, row []byte) error {
	loc, err := t.LocateRecord(key)
	if err != nil {
		return err
	}
	return t.UpdateAt(loc, row)
}

// UpdateAt 在已定位槽位上直接写入新的编码行
func (t *BTree) UpdateAt(loc RecordLocation, row []byte) error {
	oldSize := len(loc.Row())
	loc.leaf.entries[loc.slot].Row = row
	switch {
	case len(row) > oldSize:
		return t.finishGrowth(loc.path, loc.page, loc.leaf)
	case len(row) < oldSize:
		return t.finishShrink(loc.path, loc.page, loc.leaf)
	default:
		return writeNode(loc.page, loc.leaf)
	}
}

func (t *BTree) finishGrowth(path []treeStep[physical.Page], page physical.Page, n node) error {
	for n.state() == nodeOverflow {
		var parent treeStep[physical.Page]
		if len(path) == 0 {
			left, err := t.pages.Alloc()
			if err != nil {
				return err
			}
			if nodeReferences(n, left.ID()) {
				return fmt.Errorf("unallocated page %d already referenced by root", left.ID())
			}
			parent.page = page
			parent.branch = &internalNode{
				firstChild: left.ID(),
			}
			page = left
		} else {
			parent = path[len(path)-1]
			path = path[:len(path)-1]
		}
		if err := t.splitPages(parent, page, n); err != nil {
			return err
		}
		page, n = parent.page, parent.branch
	}
	return writeNode(page, n)
}

func (t *BTree) splitPages(parent treeStep[physical.Page], page physical.Page, n node) error {
	for {
		var cut int
		switch child := n.(type) {
		case *leafNode:
			cut = leafSplitIndex(child.entries)
		case *internalNode:
			cut = child.childCount()/2 - 1
		default:
			panic("unknown node type")
		}
		rightPage, err := t.pages.Alloc()
		if err != nil {
			return err
		}
		rightID := rightPage.ID()
		if nodeReferences(parent.branch, rightID) || nodeReferences(n, rightID) {
			return fmt.Errorf("unallocated page %d already referenced by tree", rightID)
		}
		right := parent.branch.splitChild(parent.index, n, cut, rightID)
		if err := writeNode(page, n); err != nil {
			return err
		}
		page, n = rightPage, right
		if n.state() != nodeOverflow {
			return writeNode(page, n)
		}
		parent.index++
	}
}

func nodeReferences(n node, id physical.PageID) bool {
	switch n := n.(type) {
	case *leafNode:
		return n.hasNextLeaf && n.nextLeaf == id
	case *internalNode:
		return n.firstChild == id || slices.ContainsFunc(n.entries, func(entry branchEntry) bool {
			return entry.child == id
		})
	default:
		panic("unknown node type")
	}
}

func leafSplitIndex(entries []Entry) int {
	total := 0
	for _, entry := range entries {
		total += leafEntryOverhead + len(entry.Row)
	}
	best, bestSize, used := 0, total+1, 0
	for i, entry := range entries {
		used += leafEntryOverhead + len(entry.Row)
		if used > leafCapacity {
			break
		}
		// 若无法一次分成两页，取能装下的最长前缀，余下的记录再分一次
		if size := max(used, total-used); size < bestSize {
			best, bestSize = i+1, size
		}
	}
	return best
}

// Delete 在当前批次删除一行，键缺失时返回 ErrRowNotFound
func (t *BTree) Delete(key TreeKey) error {
	loc, err := t.LocateRecord(key)
	if err != nil {
		return err
	}
	return t.DeleteAt(loc)
}

// DeleteAt 删除已定位槽位上的记录
func (t *BTree) DeleteAt(loc RecordLocation) error {
	loc.leaf.entries = slices.Delete(loc.leaf.entries, loc.slot, loc.slot+1)
	return t.finishShrink(loc.path, loc.page, loc.leaf)
}

func (t *BTree) finishShrink(path []treeStep[physical.Page], page physical.Page, n node) error {
	for len(path) > 0 && n.state() == nodeUnderfull {
		parent := path[len(path)-1]
		if err := t.repairChild(parent, page, n); err != nil {
			return err
		}
		path = path[:len(path)-1]
		page, n = parent.page, parent.branch
	}
	if root, ok := n.(*internalNode); ok && len(path) == 0 && len(root.entries) == 0 {
		child, replacement, err := t.readNode(root.firstChild, keyBounds{})
		if err != nil {
			return err
		}
		if err := writeNode(page, replacement); err != nil {
			return err
		}
		return child.Free()
	}
	return writeNode(page, n)
}

func (t *BTree) repairChild(step treeStep[physical.Page], page physical.Page, n node) error {
	parent, i := step.branch, step.index
	for _, j := range [...]int{i - 1, i + 1} {
		if j < 0 || j >= parent.childCount() {
			continue
		}
		siblingPage, sibling, err := t.readSibling(step, j, n)
		if err != nil {
			return err
		}
		leftPage, rightPage, left, right := page, siblingPage, n, sibling
		take := parent.takeFromRight
		if j < i {
			leftPage, rightPage, left, right = siblingPage, page, sibling, n
			take = parent.takeFromLeft
		}
		sepIndex := min(i, j)
		if parent.mergeChildren(sepIndex, left, right) {
			if err := writeNode(leftPage, left); err != nil {
				return err
			}
			return rightPage.Free()
		}
		taken := false
		for n.state() == nodeUnderfull && take(sepIndex, left, right) {
			taken = true
		}
		if taken {
			if err := writeNode(siblingPage, sibling); err != nil {
				return err
			}
		}
		if n.state() == nodeNormal {
			break
		}
	}
	// 变长行不可拆分，两侧均无法借出或合并时保留未满半页的叶节点
	return writeNode(page, n)
}

func (t *BTree) readSibling(parent treeStep[physical.Page], index int, child node) (physical.Page, node, error) {
	id := parent.branch.childAt(index)
	page, sibling, err := t.readNode(id, parent.childBounds(index))
	if err != nil {
		return page, nil, err
	}
	switch current := child.(type) {
	case *leafNode:
		peer, ok := sibling.(*leafNode)
		if !ok {
			return page, nil, fmt.Errorf("sibling %d must be a leaf", id)
		}
		left, rightID := current, id
		if index < parent.index {
			left, rightID = peer, parent.branch.childAt(parent.index)
		}
		if !left.hasNextLeaf || left.nextLeaf != rightID {
			return page, nil, fmt.Errorf("leaf chain does not lead to sibling %d", rightID)
		}
	case *internalNode:
		if _, ok := sibling.(*internalNode); !ok {
			return page, nil, fmt.Errorf("sibling %d must be an internal node", id)
		}
	default:
		panic("unknown node type")
	}
	return page, sibling, nil
}

// Entry 包含稳定行键及其编码后的行数据
type Entry struct {
	Key TreeKey
	Row []byte
}

// Scan 按键升序遍历 [lower, upper)，nil 表示该端无界，首次读页出错时返回错误并结束遍历
// 边界取调用时的值，扫描期间应保持页视图有效，并避免修改扫描中的可写树
func (t *ReadBTree) Scan(lower, upper *TreeKey) iter.Seq2[Entry, error] {
	entries := t.ScanBorrowed(lower, upper)
	if _, shared := t.rootNode.(*leafNode); !shared {
		return entries
	}
	return func(yield func(Entry, error) bool) {
		for entry, err := range entries {
			entry.Row = bytes.Clone(entry.Row)
			if !yield(entry, err) {
				return
			}
		}
	}
}

// ScanBorrowed 按升序返回借用自叶页缓冲的只读记录切片，调用方须立即消费且不得修改
func (t *ReadBTree) ScanBorrowed(lower, upper *TreeKey) iter.Seq2[Entry, error] {
	var start, end TreeKey
	if lower != nil {
		start = *lower
	}
	hasEnd := upper != nil
	if hasEnd {
		end = *upper
	}
	return func(yield func(Entry, error) bool) {
		var empty Entry
		if hasEnd && start.compare(end) >= 0 {
			return
		}
		_, leaf, err := t.locate(start)
		if err != nil {
			yield(empty, err)
			return
		}
		if len(leaf.entries) == 0 {
			return
		}
		i, _ := leaf.position(start)
		for {
			last := leaf.entries[len(leaf.entries)-1].Key
			for ; i < len(leaf.entries); i++ {
				entry := leaf.entries[i]
				if hasEnd && entry.Key.compare(end) >= 0 {
					return
				}
				if !yield(entry, nil) {
					return
				}
			}
			if !leaf.hasNextLeaf {
				return
			}
			id := leaf.nextLeaf
			_, next, err := readBTreeNode(t.reader.Page, id, keyBounds{
				lower: &last,
			})
			if err != nil {
				yield(empty, err)
				return
			}
			peer, ok := next.(*leafNode)
			if !ok || last.compare(peer.entries[0].Key) >= 0 {
				yield(empty, fmt.Errorf("invalid successor leaf at page %d", id))
				return
			}
			leaf, i = peer, 0
		}
	}
}

// Drop 在当前 Arena 批次释放整棵树，包含根页；中途失败时调用方须回滚该批次
func (t *BTree) Drop() error {
	rootNode := t.rootNode
	t.rootNode = nil
	return t.dropSubtree(t.root, keyBounds{}, rootNode)
}

func (t *BTree) dropSubtree(page physical.Page, bounds keyBounds, n node) error {
	if n == nil {
		var err error
		n, err = readPageNode(page, bounds)
		if err != nil {
			return err
		}
	}
	if branch, ok := n.(*internalNode); ok {
		step := treeStep[physical.Page]{
			branch: branch,
			bounds: bounds,
		}
		for i := range branch.childCount() {
			child, err := t.pages.Page(branch.childAt(i))
			if err != nil {
				return err
			}
			if err := t.dropSubtree(child, step.childBounds(i), nil); err != nil {
				return err
			}
		}
	}
	return page.Free()
}

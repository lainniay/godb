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

// IndexTree 以固定根页保存变长索引键，页读写失败时调用方须回滚当前批次
type IndexTree struct {
	ReadIndexTree
	pages PageArena
	root  physical.Page
}

// ReadIndexTree 在只读页视图上提供索引树范围扫描
type ReadIndexTree struct {
	reader   PageReader
	rootPage ReadPage
	rootNode indexNode
}

type indexBounds struct {
	lower       indexKey
	upper       indexKey
	strictLower bool
}

type indexTreeStep[P ReadPage] struct {
	page   P
	branch *indexInternalNode
	child  int
	bounds indexBounds
}

func (step indexTreeStep[P]) childBounds(i int) indexBounds {
	bounds := step.bounds
	if i > 0 {
		bounds.lower = step.branch.entries[i-1].key
	}
	if i < len(step.branch.entries) {
		bounds.upper = step.branch.entries[i].key
	}
	return bounds
}

// CreateIndexTree 在当前批次分配一棵空索引树
func CreateIndexTree(pages PageArena) (*IndexTree, error) {
	root, err := pages.Alloc()
	if err != nil {
		return nil, err
	}
	var empty indexLeafNode
	if err := writeIndexNode(root, &empty); err != nil {
		return nil, err
	}
	return newIndexTree(pages, root), nil
}

// OpenIndexTree 按持久化的根页号打开索引树
func OpenIndexTree(pages PageArena, rootID physical.PageID) (*IndexTree, error) {
	t, err := OpenIndexTreeForEdit(pages, rootID)
	if err != nil {
		return nil, err
	}
	t.rootNode = nil
	return t, nil
}

// OpenIndexTreeForEdit 打开可写索引树并保留已校验根节点供首次下降复用
func OpenIndexTreeForEdit(pages PageArena, rootID physical.PageID) (*IndexTree, error) {
	root, n, err := readIndexTreeNode(pages.Page, rootID, indexBounds{})
	if err != nil {
		return nil, err
	}
	t := newIndexTree(pages, root)
	t.rootNode = n
	return t, nil
}

func newIndexTree(pages PageArena, root physical.Page) *IndexTree {
	return &IndexTree{
		ReadIndexTree: ReadIndexTree{
			reader: arenaPageReader{
				pages: pages,
			},
			rootPage: root,
		},
		pages: pages,
		root:  root,
	}
}

// OpenReadIndexTree 在只读页视图上打开索引树并预校验根节点
func OpenReadIndexTree(pages PageReader, rootID physical.PageID) (*ReadIndexTree, error) {
	var bounds indexBounds
	root, n, err := readIndexTreeNode(pages.Page, rootID, bounds)
	if err != nil {
		return nil, err
	}
	return &ReadIndexTree{
		reader:   pages,
		rootPage: root,
		rootNode: n,
	}, nil
}

// InvalidateRootCache 清除缓存的根节点，使后续扫描重新从页视图读取
func (t *ReadIndexTree) InvalidateRootCache() {
	t.rootNode = nil
}

// RootPageID 返回索引固定根页的页号
func (t *ReadIndexTree) RootPageID() physical.PageID {
	return t.rootPage.ID()
}

func writeIndexNode(page physical.Page, n indexNode) error {
	return page.Write(encodeIndexNode(n))
}

func readIndexTreeNode[P ReadPage](getPage func(physical.PageID) (P, error), id physical.PageID, bounds indexBounds) (P, indexNode, error) {
	page, err := getPage(id)
	if err != nil {
		return page, nil, err
	}
	n, err := readIndexNode(page, bounds)
	return page, n, err
}

func readIndexNode(page ReadPage, bounds indexBounds) (indexNode, error) {
	data, err := page.Read()
	if err != nil {
		return nil, err
	}
	n, err := decodeIndexNode(page.ID(), data)
	if err != nil {
		return nil, fmt.Errorf("index tree page %d: %w", page.ID(), err)
	}
	leaf, isLeaf := n.(*indexLeafNode)
	if isLeaf {
		root := bounds.lower == nil && bounds.upper == nil
		if root && leaf.hasNextLeaf || !root && len(leaf.keys) == 0 {
			return nil, fmt.Errorf("invalid index leaf at page %d", page.ID())
		}
		if len(leaf.keys) == 0 {
			return leaf, nil
		}
	}
	if bounds.lower != nil {
		order := bytes.Compare(n.keyAt(0), bounds.lower)
		// 内部页首个分隔键左侧还有子树，必须留出严格小于它的范围
		if order < 0 || order == 0 && (!isLeaf || bounds.strictLower) {
			return nil, fmt.Errorf("page %d outside index parent key range", page.ID())
		}
	}
	if bounds.upper != nil && bytes.Compare(n.keyAt(n.keyCount()-1), bounds.upper) >= 0 {
		return nil, fmt.Errorf("page %d outside index parent key range", page.ID())
	}
	return n, nil
}

func (t *ReadIndexTree) locate(key []byte) (*indexLeafNode, error) {
	_, leaf, err := locateIndex(t.rootPage, t.rootNode, t.reader.Page, key, nil)
	return leaf, err
}

func (t *IndexTree) locate(key []byte) ([]indexTreeStep[physical.Page], physical.Page, *indexLeafNode, error) {
	var path []indexTreeStep[physical.Page]
	rootNode := t.rootNode
	t.rootNode = nil
	page, leaf, err := locateIndex(t.root, rootNode, t.pages.Page, key, &path)
	return path, page, leaf, err
}

func locateIndex[P ReadPage](page P, n indexNode, getPage func(physical.PageID) (P, error), key []byte, path *[]indexTreeStep[P]) (P, *indexLeafNode, error) {
	var bounds indexBounds
	var err error
	if n == nil {
		n, err = readIndexNode(page, bounds)
		if err != nil {
			return page, nil, err
		}
	}
	for {
		if leaf, ok := n.(*indexLeafNode); ok {
			return page, leaf, nil
		}
		branch := n.(*indexInternalNode)
		i := sort.Search(len(branch.entries), func(i int) bool {
			return bytes.Compare(branch.entries[i].key, key) > 0
		})
		step := indexTreeStep[P]{
			page:   page,
			branch: branch,
			child:  i,
			bounds: bounds,
		}
		if path != nil {
			*path = append(*path, step)
		}
		page, err = getPage(branch.childAt(i))
		if err != nil {
			return page, nil, err
		}
		bounds = step.childBounds(i)
		n, err = readIndexNode(page, bounds)
		if err != nil {
			return page, nil, err
		}
	}
}

// CheckIndexKeyLength 校验完整索引键长度是否在单页节点支持范围内
func CheckIndexKeyLength(size int) error {
	if size == 0 || size > maxIndexKeySize {
		return fmt.Errorf("index key length %d outside [1, %d]: %w", size, maxIndexKeySize, os.ErrInvalid)
	}
	return nil
}

// Add 插入一个完整索引键，重复键返回 ErrDuplicateKey
func (t *IndexTree) Add(key []byte) error {
	if err := CheckIndexKeyLength(len(key)); err != nil {
		return err
	}
	return t.AddRaw(key)
}

// AddRaw 插入调用方已校验长度的完整索引键
func (t *IndexTree) AddRaw(key []byte) error {
	path, page, leaf, err := t.locate(key)
	if err != nil {
		return err
	}
	i, found := indexKeyPosition(leaf.keys, key)
	if found {
		return dberr.ErrDuplicateKey
	}
	leaf.keys = slices.Insert(leaf.keys, i, indexKey(key))
	return t.finishEdit(path, page, leaf, false)
}

func indexKeyPosition(keys []indexKey, key []byte) (int, bool) {
	return slices.BinarySearchFunc(keys, key, func(candidate indexKey, target []byte) int {
		return bytes.Compare(candidate, target)
	})
}

// Delete 删除完整索引键，缺失时返回 ErrRowNotFound
func (t *IndexTree) Delete(key []byte) error {
	path, page, leaf, err := t.locate(key)
	if err != nil {
		return err
	}
	i, found := indexKeyPosition(leaf.keys, key)
	if !found {
		return dberr.ErrRowNotFound
	}
	leaf.keys = slices.Delete(leaf.keys, i, i+1)
	return t.finishEdit(path, page, leaf, true)
}

func (t *IndexTree) finishEdit(path []indexTreeStep[physical.Page], page physical.Page, n indexNode, shrink bool) error {
	for {
		size := n.state()
		if len(path) == 0 {
			if size == nodeOverflow {
				parent, err := t.splitRoot(page, n)
				if err != nil {
					return err
				}
				n = parent
				continue
			}
			if root, ok := n.(*indexInternalNode); ok && len(root.entries) == 0 {
				return t.collapseRoot(page, root.firstChild)
			}
			return writeIndexNode(page, n)
		}
		parent := path[len(path)-1]
		path = path[:len(path)-1]
		switch {
		case size == nodeOverflow:
			if err := t.splitPages(parent, page, n); err != nil {
				return err
			}
		case shrink && size == nodeUnderfull:
			if err := t.repairChild(parent, page, n); err != nil {
				return err
			}
		default:
			return writeIndexNode(page, n)
		}
		page, n = parent.page, parent.branch
	}
}

func (t *IndexTree) splitRoot(page physical.Page, n indexNode) (*indexInternalNode, error) {
	left, err := t.pages.Alloc()
	if err != nil {
		return nil, err
	}
	if indexNodeReferences(n, left.ID()) {
		return nil, fmt.Errorf("unallocated page %d already referenced by index root", left.ID())
	}
	parent := indexTreeStep[physical.Page]{
		page: page,
		branch: &indexInternalNode{
			firstChild: left.ID(),
		},
	}
	if err := t.splitPages(parent, left, n); err != nil {
		return nil, err
	}
	return parent.branch, nil
}

func indexNodeReferences(n indexNode, id physical.PageID) bool {
	switch n := n.(type) {
	case *indexLeafNode:
		return n.hasNextLeaf && n.nextLeaf == id
	case *indexInternalNode:
		return n.firstChild == id || slices.ContainsFunc(n.entries, func(entry indexBranchEntry) bool {
			return entry.child == id
		})
	default:
		panic("unknown index node")
	}
}

func (t *IndexTree) splitPages(parent indexTreeStep[physical.Page], page physical.Page, n indexNode) error {
	for {
		if parent.child < 0 || parent.child > len(parent.branch.entries) {
			panic("index split child out of range")
		}
		right, err := t.pages.Alloc()
		if err != nil {
			return err
		}
		rightID := right.ID()
		if indexNodeReferences(parent.branch, rightID) || indexNodeReferences(n, rightID) {
			return fmt.Errorf("unallocated page %d already referenced by index tree", rightID)
		}
		peer, separator := splitIndexNode(n, rightID)
		parent.branch.entries = slices.Insert(parent.branch.entries, parent.child, indexBranchEntry{
			key:   separator,
			child: rightID,
		})
		if err := writeIndexNode(page, n); err != nil {
			return err
		}
		if peer.state() != nodeOverflow {
			return writeIndexNode(right, peer)
		}
		page, n = right, peer
		parent.child++
	}
}

func (t *IndexTree) collapseRoot(root physical.Page, childID physical.PageID) error {
	child, err := t.pages.Page(childID)
	if err != nil {
		return err
	}
	var bounds indexBounds
	n, err := readIndexNode(child, bounds)
	if err != nil {
		return err
	}
	if err := writeIndexNode(root, n); err != nil {
		return err
	}
	return child.Free()
}

func (t *IndexTree) repairChild(parent indexTreeStep[physical.Page], page physical.Page, n indexNode) error {
	for _, i := range [...]int{parent.child - 1, parent.child + 1} {
		if i < 0 || i > len(parent.branch.entries) {
			continue
		}
		sibling, err := t.pages.Page(parent.branch.childAt(i))
		if err != nil {
			return err
		}
		peer, err := readIndexNode(sibling, parent.childBounds(i))
		if err != nil {
			return err
		}
		leftPage, rightPage, left, right := page, sibling, n, peer
		take := takeIndexFromRight
		if i < parent.child {
			leftPage, rightPage, left, right = sibling, page, peer, n
			take = takeIndexFromLeft
		}
		if err := checkIndexSiblings(left, right, rightPage.ID()); err != nil {
			return err
		}
		at := min(parent.child, i)
		separator := &parent.branch.entries[at].key
		if mergeIndexNodes(left, right, *separator) {
			parent.branch.entries = slices.Delete(parent.branch.entries, at, at+1)
			if err := writeIndexNode(leftPage, left); err != nil {
				return err
			}
			return rightPage.Free()
		}
		borrowed := false
		for n.state() == nodeUnderfull && take(left, right, separator) {
			borrowed = true
		}
		if borrowed {
			if err := writeIndexNode(sibling, peer); err != nil {
				return err
			}
		}
		if n.state() == nodeNormal {
			break
		}
	}
	return writeIndexNode(page, n)
}

func checkIndexSiblings(left, right indexNode, rightID physical.PageID) error {
	if leaf, ok := left.(*indexLeafNode); ok {
		if _, ok := right.(*indexLeafNode); !ok || !leaf.hasNextLeaf || leaf.nextLeaf != rightID {
			return fmt.Errorf("invalid index leaf sibling at page %d", rightID)
		}
	} else if _, ok := right.(*indexInternalNode); !ok {
		return fmt.Errorf("invalid index branch sibling at page %d", rightID)
	}
	return nil
}

// Scan 按完整索引键升序遍历 [lower, upper)，nil 表示该端无界
// 边界取调用时的值，扫描期间应保持页视图有效，并避免修改扫描中的可写树
func (t *ReadIndexTree) Scan(lower, upper []byte) iter.Seq2[[]byte, error] {
	entries := t.ScanBorrowed(bytes.Clone(lower), bytes.Clone(upper))
	return func(yield func([]byte, error) bool) {
		for key, err := range entries {
			if !yield(bytes.Clone(key), err) {
				return
			}
		}
	}
}

// ScanBorrowed 按升序返回借用自叶页缓冲的只读索引键切片，调用方须立即消费且不得修改
func (t *ReadIndexTree) ScanBorrowed(start, end []byte) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		if end != nil && bytes.Compare(start, end) >= 0 {
			return
		}
		leaf, err := t.locate(start)
		if err != nil {
			yield(nil, err)
			return
		}
		i, _ := indexKeyPosition(leaf.keys, start)
		for {
			for ; i < len(leaf.keys); i++ {
				key := leaf.keys[i]
				if end != nil && bytes.Compare(key, end) >= 0 {
					return
				}
				if !yield(key, nil) {
					return
				}
			}
			if !leaf.hasNextLeaf {
				return
			}
			bounds := indexBounds{
				lower:       leaf.keys[len(leaf.keys)-1],
				strictLower: true,
			}
			page, next, err := readIndexTreeNode(t.reader.Page, leaf.nextLeaf, bounds)
			if err != nil {
				yield(nil, err)
				return
			}
			peer, ok := next.(*indexLeafNode)
			if !ok {
				yield(nil, fmt.Errorf("invalid successor index leaf at page %d", page.ID()))
				return
			}
			leaf, i = peer, 0
		}
	}
}

// Drop 后序释放索引树全部页，中途失败时调用方须回滚当前批次
func (t *IndexTree) Drop() error {
	rootNode := t.rootNode
	t.rootNode = nil
	return t.dropSubtree(t.root, indexBounds{}, rootNode)
}

func (t *IndexTree) dropSubtree(page physical.Page, bounds indexBounds, n indexNode) error {
	if n == nil {
		var err error
		n, err = readIndexNode(page, bounds)
		if err != nil {
			return err
		}
	}
	if branch, ok := n.(*indexInternalNode); ok {
		step := indexTreeStep[physical.Page]{
			branch: branch,
			bounds: bounds,
		}
		for i := range len(branch.entries) + 1 {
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

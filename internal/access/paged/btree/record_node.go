package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/lainniay/godb/internal/physical"
)

const (
	PageSize   = 4096
	RowKeySize = 8
	PageIDSize = 8
	MaxRowSize = leafCapacity - leafEntryOverhead

	pageSize          = PageSize
	rowKeySize        = RowKeySize
	pageIDSize        = PageIDSize
	nodeHeaderSize    = 1 + 1 + 2 // 节点类型、标志位、条目数
	leafEntryOverhead = rowKeySize + 2
	leafCapacity      = pageSize - nodeHeaderSize - pageIDSize
	minLeafUsage      = (leafCapacity + 1) / 2
	maxChildren       = (pageSize - nodeHeaderSize + rowKeySize) / (pageIDSize + rowKeySize)
	minChildren       = (maxChildren + 1) / 2
)

// TreeKey 是分页 B+ Tree 按字节序比较的 8 字节行键
type TreeKey [rowKeySize]byte

func (k TreeKey) compare(other TreeKey) int {
	return bytes.Compare(k[:], other[:])
}

type nodeState uint8

const (
	nodeUnderfull nodeState = iota
	nodeNormal
	nodeOverflow
)

type node interface {
	// state 按非根节点的容量上下限判断当前占用，两个边界均属于 nodeNormal
	state() nodeState
}

type leafNode struct {
	entries     []Entry
	nextLeaf    physical.PageID
	hasNextLeaf bool
}

type branchEntry struct {
	key   TreeKey
	child physical.PageID
}

type internalNode struct {
	firstChild physical.PageID
	entries    []branchEntry
}

func (n *internalNode) childCount() int {
	return len(n.entries) + 1
}

func (n *internalNode) childAt(i int) physical.PageID {
	if i == 0 {
		return n.firstChild
	}
	return n.entries[i-1].child
}

func leafUsedBytes(entries []Entry) int {
	used := 0
	for _, entry := range entries {
		if len(entry.Row) > leafCapacity-used-leafEntryOverhead {
			// 超过一页后只需区分溢出状态
			return leafCapacity + 1
		}
		used += leafEntryOverhead + len(entry.Row)
	}
	return used
}

func (n *leafNode) state() nodeState {
	used := leafUsedBytes(n.entries)
	switch {
	case used < minLeafUsage:
		return nodeUnderfull
	case used > leafCapacity:
		return nodeOverflow
	default:
		return nodeNormal
	}
}

func (n *internalNode) state() nodeState {
	count := n.childCount()
	switch {
	case count < minChildren:
		return nodeUnderfull
	case count > maxChildren:
		return nodeOverflow
	default:
		return nodeNormal
	}
}

func (p *internalNode) splitChild(childIndex int, child node, splitAt int, rightID physical.PageID) node {
	if childIndex < 0 || childIndex >= p.childCount() {
		panic("split child index out of range")
	}
	if child == p {
		panic("split parent cannot be its own child")
	}

	var right node
	var separator TreeKey
	switch left := child.(type) {
	case *leafNode:
		leaf := left.split(splitAt, rightID)
		right = leaf
		separator = leaf.entries[0].Key
	case *internalNode:
		right, separator = left.split(splitAt)
	default:
		panic("unknown node type")
	}
	p.entries = slices.Insert(p.entries, childIndex, branchEntry{
		key:   separator,
		child: rightID,
	})
	return right
}

func (left *leafNode) split(splitAt int, rightID physical.PageID) *leafNode {
	if splitAt <= 0 || splitAt >= len(left.entries) {
		panic("leaf split must leave records on both sides")
	}

	right := &leafNode{
		entries:     left.entries[splitAt:],
		hasNextLeaf: left.hasNextLeaf,
		nextLeaf:    left.nextLeaf,
	}
	left.entries = left.entries[:splitAt:splitAt]
	left.nextLeaf = rightID
	left.hasNextLeaf = true
	return right
}

func (left *internalNode) split(splitAt int) (*internalNode, TreeKey) {
	if splitAt <= 0 || splitAt >= len(left.entries)-1 {
		panic("internal split must leave separators on both sides")
	}

	promoted := left.entries[splitAt]
	right := &internalNode{
		firstChild: promoted.child,
		entries:    left.entries[splitAt+1:],
	}
	left.entries = left.entries[:splitAt:splitAt]
	return right, promoted.key
}

func (p *internalNode) checkSiblings(sepIndex int, left, right node) {
	rightID := p.entries[sepIndex].child
	if left == right || left == p || right == p || p.childAt(sepIndex) == rightID {
		panic("parent and siblings must be distinct")
	}
	switch left := left.(type) {
	case *leafNode:
		if !left.hasNextLeaf || left.nextLeaf != rightID {
			panic("leaf siblings must be adjacent")
		}
	case *internalNode:
	default:
		panic("unknown node type")
	}
}

func (p *internalNode) mergeChildren(sepIndex int, left, right node) bool {
	p.checkSiblings(sepIndex, left, right)
	switch left := left.(type) {
	case *leafNode:
		right := right.(*leafNode)
		if leafUsedBytes(left.entries)+leafUsedBytes(right.entries) > leafCapacity {
			return false
		}
		left.entries = append(left.entries, right.entries...)
		left.nextLeaf, left.hasNextLeaf = right.nextLeaf, right.hasNextLeaf
	case *internalNode:
		right := right.(*internalNode)
		if left.childCount() > maxChildren-right.childCount() {
			return false
		}
		left.entries = append(left.entries, branchEntry{
			key:   p.entries[sepIndex].key,
			child: right.firstChild,
		})
		left.entries = append(left.entries, right.entries...)
	}
	p.entries = slices.Delete(p.entries, sepIndex, sepIndex+1)
	return true
}

func (p *internalNode) takeFromLeft(sepIndex int, left, right node) bool {
	p.checkSiblings(sepIndex, left, right)
	separator := &p.entries[sepIndex].key
	switch left := left.(type) {
	case *leafNode:
		right := right.(*leafNode)
		last := len(left.entries) - 1
		entry := left.entries[last]
		if !canTakeRow(left.entries[:last], right.entries, entry.Row) {
			return false
		}
		right.entries = slices.Insert(right.entries, 0, entry)
		left.entries = slices.Delete(left.entries, last, last+1)
		*separator = entry.Key
	case *internalNode:
		right := right.(*internalNode)
		if left.childCount() <= minChildren || right.childCount() >= maxChildren {
			panic("cannot take last child from left internal node")
		}
		last := len(left.entries) - 1
		moved := left.entries[last]
		right.entries = slices.Insert(right.entries, 0, branchEntry{
			key:   *separator,
			child: right.firstChild,
		})
		right.firstChild = moved.child
		*separator = moved.key
		left.entries = slices.Delete(left.entries, last, last+1)
	}
	return true
}

func (p *internalNode) takeFromRight(sepIndex int, left, right node) bool {
	p.checkSiblings(sepIndex, left, right)
	separator := &p.entries[sepIndex].key
	switch left := left.(type) {
	case *leafNode:
		right := right.(*leafNode)
		entry := right.entries[0]
		if !canTakeRow(right.entries[1:], left.entries, entry.Row) {
			return false
		}
		left.entries = append(left.entries, entry)
		right.entries = slices.Delete(right.entries, 0, 1)
		*separator = right.entries[0].Key
	case *internalNode:
		right := right.(*internalNode)
		if right.childCount() <= minChildren || left.childCount() >= maxChildren {
			panic("cannot take first child from right internal node")
		}
		left.entries = append(left.entries, branchEntry{
			key:   *separator,
			child: right.firstChild,
		})
		first := right.entries[0]
		*separator = first.key
		right.firstChild = first.child
		right.entries = slices.Delete(right.entries, 0, 1)
	}
	return true
}

func canTakeRow(donorRemaining, receiver []Entry, row []byte) bool {
	if leafUsedBytes(donorRemaining) < minLeafUsage {
		return false
	}
	if len(row) > leafCapacity-leafUsedBytes(receiver)-leafEntryOverhead {
		panic("borrowed row exceeds leaf capacity")
	}
	return true
}

const (
	leafPageKind     = 1
	internalPageKind = 2
	leafFlagHasNext  = 1 << 0
)

func encodeNode(n node) []byte {
	page := make([]byte, pageSize)
	body := page[nodeHeaderSize:]
	var count int

	switch n := n.(type) {
	case *leafNode:
		page[0] = leafPageKind
		if n.hasNextLeaf {
			page[1] = leafFlagHasNext
			binary.BigEndian.PutUint64(body, uint64(n.nextLeaf))
		}
		body = body[pageIDSize:]
		count = len(n.entries)
		for _, entry := range n.entries {
			if len(entry.Row) > len(body)-leafEntryOverhead {
				panic("leaf exceeds page capacity")
			}
			copy(body[:rowKeySize], entry.Key[:])
			binary.BigEndian.PutUint16(body[rowKeySize:], uint16(len(entry.Row)))
			copy(body[leafEntryOverhead:], entry.Row)
			body = body[leafEntryOverhead+len(entry.Row):]
		}
	case *internalNode:
		count = len(n.entries)
		if count >= maxChildren {
			panic("internal node exceeds page capacity")
		}
		page[0] = internalPageKind
		binary.BigEndian.PutUint64(body, uint64(n.firstChild))
		body = body[pageIDSize:]
		for _, entry := range n.entries {
			copy(body[:rowKeySize], entry.key[:])
			binary.BigEndian.PutUint64(body[rowKeySize:], uint64(entry.child))
			body = body[rowKeySize+pageIDSize:]
		}
	default:
		panic("unknown node type")
	}

	binary.BigEndian.PutUint16(page[2:], uint16(count))
	return page
}

func decodeNode(pageID physical.PageID, page []byte) (node, error) {
	if len(page) != pageSize {
		return nil, fmt.Errorf("invalid node page size %d, want %d", len(page), pageSize)
	}
	flags := page[1]
	count := int(binary.BigEndian.Uint16(page[2:]))
	body := page[nodeHeaderSize:]

	switch page[0] {
	case leafPageKind:
		if flags&^leafFlagHasNext != 0 {
			return nil, fmt.Errorf("unknown leaf flags %#x", flags)
		}
		if count > leafCapacity/leafEntryOverhead {
			return nil, errors.New("leaf key count exceeds page capacity")
		}
		n := &leafNode{
			nextLeaf:    physical.PageID(binary.BigEndian.Uint64(body)),
			hasNextLeaf: flags&leafFlagHasNext != 0,
			entries:     make([]Entry, count),
		}
		body = body[pageIDSize:]
		if n.hasNextLeaf && n.nextLeaf == pageID {
			return nil, errors.New("leaf links to itself")
		}
		if !n.hasNextLeaf && n.nextLeaf != 0 {
			return nil, errors.New("invalid next leaf reference")
		}
		for i := range n.entries {
			if len(body) < leafEntryOverhead {
				return nil, errors.New("truncated leaf entry")
			}
			entry := &n.entries[i]
			entry.Key = TreeKey(body[:rowKeySize])
			if i > 0 && n.entries[i-1].Key.compare(entry.Key) >= 0 {
				return nil, errors.New("node keys must be strictly increasing")
			}
			size := int(binary.BigEndian.Uint16(body[rowKeySize:]))
			body = body[leafEntryOverhead:]
			if size > len(body) {
				return nil, errors.New("leaf row exceeds page boundary")
			}
			entry.Row = body[:size:size]
			body = body[size:]
		}
		return n, nil
	case internalPageKind:
		if flags != 0 {
			return nil, fmt.Errorf("unknown internal flags %#x", flags)
		}
		if count == 0 || count >= maxChildren {
			return nil, fmt.Errorf("invalid internal key count %d", count)
		}
		n := &internalNode{
			firstChild: physical.PageID(binary.BigEndian.Uint64(body)),
			entries:    make([]branchEntry, count),
		}
		body = body[pageIDSize:]
		if n.firstChild == pageID {
			return nil, fmt.Errorf("invalid child page ID %d", n.firstChild)
		}
		seen := make(map[physical.PageID]struct{}, count+1)
		seen[n.firstChild] = struct{}{}
		for i := range n.entries {
			entry := &n.entries[i]
			entry.key = TreeKey(body[:rowKeySize])
			if i > 0 && n.entries[i-1].key.compare(entry.key) >= 0 {
				return nil, errors.New("node keys must be strictly increasing")
			}
			entry.child = physical.PageID(binary.BigEndian.Uint64(body[rowKeySize:]))
			if _, duplicate := seen[entry.child]; entry.child == pageID || duplicate {
				return nil, fmt.Errorf("invalid child page ID %d", entry.child)
			}
			seen[entry.child] = struct{}{}
			body = body[rowKeySize+pageIDSize:]
		}
		return n, nil
	default:
		return nil, fmt.Errorf("unknown node page kind %d", page[0])
	}
}

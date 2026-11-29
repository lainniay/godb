package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/lainniay/godb/internal/physical"
)

const (
	MaxIndexKeySize = 1000

	indexLeafPageKind     = 3
	indexInternalPageKind = 4
	maxIndexKeySize       = MaxIndexKeySize
	indexKeyLengthSize    = 2
	indexLeafCapacity     = pageSize - nodeHeaderSize - pageIDSize
	indexInternalCapacity = pageSize - nodeHeaderSize - pageIDSize
	minIndexLeafUsage     = (indexLeafCapacity + 1) / 2
	minIndexInternalUsage = (indexInternalCapacity + 1) / 2
)

type indexNode interface {
	node
	keyCount() int
	keyAt(int) indexKey
	usedBytes() int
}

type indexKey []byte

func (k indexKey) leafSize() int {
	return indexKeyLengthSize + len(k)
}

func (k indexKey) internalSize() int {
	return k.leafSize() + pageIDSize
}

type indexLeafNode struct {
	keys        []indexKey
	nextLeaf    physical.PageID
	hasNextLeaf bool
}

type indexBranchEntry struct {
	key   indexKey
	child physical.PageID
}

type indexInternalNode struct {
	firstChild physical.PageID
	entries    []indexBranchEntry
}

func (n *indexLeafNode) keyCount() int {
	return len(n.keys)
}

func (n *indexLeafNode) keyAt(i int) indexKey {
	return n.keys[i]
}

func (n *indexInternalNode) keyCount() int {
	return len(n.entries)
}

func (n *indexInternalNode) keyAt(i int) indexKey {
	return n.entries[i].key
}

func (n *indexInternalNode) childAt(i int) physical.PageID {
	if i == 0 {
		return n.firstChild
	}
	return n.entries[i-1].child
}

func (n *indexLeafNode) usedBytes() int {
	total := 0
	for _, key := range n.keys {
		total += key.leafSize()
	}
	return total
}

func (n *indexInternalNode) usedBytes() int {
	total := 0
	for _, entry := range n.entries {
		total += entry.key.internalSize()
	}
	return total
}

func indexNodeState(used, minUsage, capacity int) nodeState {
	switch {
	case used < minUsage:
		return nodeUnderfull
	case used > capacity:
		return nodeOverflow
	default:
		return nodeNormal
	}
}

func (n *indexLeafNode) state() nodeState {
	return indexNodeState(n.usedBytes(), minIndexLeafUsage, indexLeafCapacity)
}

func (n *indexInternalNode) state() nodeState {
	return indexNodeState(n.usedBytes(), minIndexInternalUsage, indexInternalCapacity)
}

func indexSplitIndex(n indexNode, internal bool) int {
	count := n.keyCount()
	maxCut, capacity := count-1, indexLeafCapacity
	size := indexKey.leafSize
	if internal {
		maxCut--
		capacity = indexInternalCapacity
		size = indexKey.internalSize
	}
	total := n.usedBytes()
	best, bestSize, used := 0, total+1, 0
	for i := range maxCut {
		used += size(n.keyAt(i))
		if used > capacity {
			break
		}
		cut := i + 1
		right := total - used
		if internal {
			right -= size(n.keyAt(cut))
		}
		if balance := max(used, right); balance < bestSize {
			best, bestSize = cut, balance
		}
	}
	if best == 0 {
		panic("cannot split index page")
	}
	return best
}

func splitIndexNode(left indexNode, rightID physical.PageID) (indexNode, indexKey) {
	switch left := left.(type) {
	case *indexLeafNode:
		cut := indexSplitIndex(left, false)
		right := &indexLeafNode{
			keys:        left.keys[cut:],
			hasNextLeaf: left.hasNextLeaf,
			nextLeaf:    left.nextLeaf,
		}
		left.keys = left.keys[:cut:cut]
		left.hasNextLeaf, left.nextLeaf = true, rightID
		return right, right.keys[0]
	case *indexInternalNode:
		cut := indexSplitIndex(left, true)
		pivot := left.entries[cut]
		right := &indexInternalNode{
			firstChild: pivot.child,
			entries:    left.entries[cut+1:],
		}
		left.entries = left.entries[:cut:cut]
		return right, pivot.key
	default:
		panic("unknown index node")
	}
}

func mergeIndexNodes(left, right indexNode, separator indexKey) bool {
	switch left := left.(type) {
	case *indexLeafNode:
		right := right.(*indexLeafNode)
		if left.usedBytes()+right.usedBytes() > indexLeafCapacity {
			return false
		}
		left.keys = append(left.keys, right.keys...)
		left.nextLeaf, left.hasNextLeaf = right.nextLeaf, right.hasNextLeaf
	case *indexInternalNode:
		right := right.(*indexInternalNode)
		if left.usedBytes()+separator.internalSize()+right.usedBytes() > indexInternalCapacity {
			return false
		}
		left.entries = append(left.entries, indexBranchEntry{
			key:   separator,
			child: right.firstChild,
		})
		left.entries = append(left.entries, right.entries...)
	default:
		panic("unknown index node")
	}
	return true
}

func takeIndexFromLeft(left, right indexNode, separator *indexKey) bool {
	switch left := left.(type) {
	case *indexLeafNode:
		right := right.(*indexLeafNode)
		last := len(left.keys) - 1
		key := left.keys[last]
		if left.usedBytes()-key.leafSize() < minIndexLeafUsage || right.usedBytes()+key.leafSize() > indexLeafCapacity {
			return false
		}
		right.keys = slices.Insert(right.keys, 0, key)
		left.keys = slices.Delete(left.keys, last, last+1)
		*separator = key
	case *indexInternalNode:
		right := right.(*indexInternalNode)
		last := len(left.entries) - 1
		if last < 1 {
			return false
		}
		entry := left.entries[last]
		if left.usedBytes()-entry.key.internalSize() < minIndexInternalUsage || right.usedBytes()+(*separator).internalSize() > indexInternalCapacity {
			return false
		}
		right.entries = slices.Insert(right.entries, 0, indexBranchEntry{
			key:   *separator,
			child: right.firstChild,
		})
		right.firstChild = entry.child
		*separator = entry.key
		left.entries = slices.Delete(left.entries, last, last+1)
	default:
		panic("unknown index node")
	}
	return true
}

func takeIndexFromRight(left, right indexNode, separator *indexKey) bool {
	switch left := left.(type) {
	case *indexLeafNode:
		right := right.(*indexLeafNode)
		key := right.keys[0]
		if right.usedBytes()-key.leafSize() < minIndexLeafUsage || left.usedBytes()+key.leafSize() > indexLeafCapacity {
			return false
		}
		left.keys = append(left.keys, key)
		right.keys = slices.Delete(right.keys, 0, 1)
		*separator = right.keys[0]
	case *indexInternalNode:
		right := right.(*indexInternalNode)
		if len(right.entries) < 2 {
			return false
		}
		entry := right.entries[0]
		if right.usedBytes()-entry.key.internalSize() < minIndexInternalUsage || left.usedBytes()+(*separator).internalSize() > indexInternalCapacity {
			return false
		}
		left.entries = append(left.entries, indexBranchEntry{
			key:   *separator,
			child: right.firstChild,
		})
		right.firstChild = entry.child
		*separator = entry.key
		right.entries = slices.Delete(right.entries, 0, 1)
	default:
		panic("unknown index node")
	}
	return true
}

func appendIndexNodeKey(body []byte, key indexKey) []byte {
	body = binary.BigEndian.AppendUint16(body, uint16(len(key)))
	return append(body, key...)
}

func encodeIndexNode(n indexNode) []byte {
	page := make([]byte, nodeHeaderSize, pageSize)
	binary.BigEndian.PutUint16(page[2:], uint16(n.keyCount()))
	switch n := n.(type) {
	case *indexLeafNode:
		page[0] = indexLeafPageKind
		if n.hasNextLeaf {
			page[1] = leafFlagHasNext
		}
		page = binary.BigEndian.AppendUint64(page, uint64(n.nextLeaf))
		for _, key := range n.keys {
			page = appendIndexNodeKey(page, key)
		}
	case *indexInternalNode:
		if len(n.entries) == 0 {
			panic("serialized index branch has only one child")
		}
		page[0] = indexInternalPageKind
		page = binary.BigEndian.AppendUint64(page, uint64(n.firstChild))
		for _, entry := range n.entries {
			page = appendIndexNodeKey(page, entry.key)
			page = binary.BigEndian.AppendUint64(page, uint64(entry.child))
		}
	default:
		panic("unknown index node")
	}
	if len(page) > pageSize {
		panic("index node exceeds page capacity")
	}
	return page[:pageSize]
}

func takeNodeBytes(body *[]byte, n int) ([]byte, error) {
	if n < 0 || n > len(*body) {
		return nil, io.ErrUnexpectedEOF
	}
	chunk := (*body)[:n:n]
	*body = (*body)[n:]
	return chunk, nil
}

func readIndexNodeKey(body *[]byte, prev indexKey) (indexKey, error) {
	length, err := takeNodeBytes(body, indexKeyLengthSize)
	if err != nil {
		return nil, err
	}
	size := int(binary.BigEndian.Uint16(length))
	if size == 0 || size > maxIndexKeySize {
		return nil, fmt.Errorf("invalid index key length %d", size)
	}
	key, err := takeNodeBytes(body, size)
	if err != nil {
		return nil, err
	}
	if bytes.Compare(prev, key) >= 0 {
		return nil, errors.New("index node keys must be strictly increasing")
	}
	return key, nil
}

func decodeIndexNode(id physical.PageID, page []byte) (indexNode, error) {
	if len(page) != pageSize {
		return nil, fmt.Errorf("invalid index node page size %d", len(page))
	}
	flags := page[1]
	count := int(binary.BigEndian.Uint16(page[2:]))
	ref := physical.PageID(binary.BigEndian.Uint64(page[nodeHeaderSize:]))
	body := page[nodeHeaderSize+pageIDSize:]
	var previous indexKey
	switch page[0] {
	case indexLeafPageKind:
		if flags & ^byte(leafFlagHasNext) != 0 || count > indexLeafCapacity/(indexKeyLengthSize+1) {
			return nil, errors.New("invalid index leaf header")
		}
		next := flags&leafFlagHasNext != 0
		if next && ref == id || !next && ref != 0 {
			return nil, fmt.Errorf("invalid index leaf link %d", ref)
		}
		n := &indexLeafNode{
			keys:        make([]indexKey, count),
			hasNextLeaf: next,
			nextLeaf:    ref,
		}
		for i := range n.keys {
			key, err := readIndexNodeKey(&body, previous)
			if err != nil {
				return nil, err
			}
			n.keys[i], previous = key, key
		}
		return n, nil
	case indexInternalPageKind:
		if flags != 0 || count == 0 || count > indexInternalCapacity/(pageIDSize+indexKeyLengthSize+1) {
			return nil, errors.New("invalid index internal header")
		}
		seen := make(map[physical.PageID]struct{}, count+2)
		seen[id] = struct{}{}
		n := &indexInternalNode{
			firstChild: ref,
			entries:    make([]indexBranchEntry, count),
		}
		if ref == id {
			return nil, fmt.Errorf("invalid index child reference %d", ref)
		}
		seen[ref] = struct{}{}
		for i := range n.entries {
			key, err := readIndexNodeKey(&body, previous)
			if err != nil {
				return nil, err
			}
			childBytes, err := takeNodeBytes(&body, pageIDSize)
			if err != nil {
				return nil, err
			}
			childID := physical.PageID(binary.BigEndian.Uint64(childBytes))
			if _, duplicate := seen[childID]; duplicate {
				return nil, fmt.Errorf("invalid index child reference %d", childID)
			}
			seen[childID] = struct{}{}
			n.entries[i] = indexBranchEntry{
				key:   key,
				child: childID,
			}
			previous = key
		}
		return n, nil
	default:
		return nil, fmt.Errorf("unknown index page kind %d", page[0])
	}
}

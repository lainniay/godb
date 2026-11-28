package paged

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

func newTestIndexTree(t *testing.T) (string, *physical.Arena, *IndexTree) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.db")
	arena, err := physical.Create(path, pageSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		arena.Close()
	})
	tree, err := CreateIndexTree(arena)
	if err != nil {
		t.Fatal(err)
	}
	return path, arena, tree
}

func assertIndexKeys(t *testing.T, tree *IndexTree, lower, upper []byte, want [][]byte) {
	t.Helper()
	var got [][]byte
	for key, err := range tree.Scan(lower, upper) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, key)
	}
	if !slices.EqualFunc(got, want, bytes.Equal) {
		t.Fatalf("scanned %d keys, want %d", len(got), len(want))
	}
}

func TestIndexTreeGrowthShrinkAndReopen(t *testing.T) {
	path, arena, tree := newTestIndexTree(t)
	root := tree.RootPageID()
	rng := rand.New(rand.NewSource(273))
	const count = 550
	keys := make([][]byte, count)
	for i := range keys {
		size := 3 + rng.Intn(maxIndexKeySize-2)
		if i%3 == 0 {
			size = maxIndexKeySize
		}
		if i%3 == 1 {
			size = 3
		}
		key := bytes.Repeat([]byte{'k'}, size)
		binary.BigEndian.PutUint16(key, uint16(i))
		keys[i] = key
	}
	for _, i := range rng.Perm(count) {
		if err := tree.Add(keys[i]); err != nil {
			t.Fatalf("Add(%d): %v", i, err)
		}
	}
	if err := tree.Add(keys[10]); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("duplicate Add: %v", err)
	}
	for _, bad := range [][]byte{nil, make([]byte, maxIndexKeySize+1)} {
		if err := tree.Add(bad); !errors.Is(err, os.ErrInvalid) {
			t.Fatalf("invalid Add(%d bytes): %v", len(bad), err)
		}
	}
	assertIndexKeys(t, tree, nil, nil, keys)
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	arena, err := physical.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	tree, err = OpenIndexTree(arena, root)
	if err != nil {
		t.Fatal(err)
	}
	assertIndexKeys(t, tree, keys[7], keys[446], keys[7:446])
	order := rng.Perm(count)
	removed := make([]bool, count)
	for step, i := range order {
		if err := tree.Delete(keys[i]); err != nil {
			t.Fatalf("Delete(%d) at step %d: %v", i, step, err)
		}
		removed[i] = true
		if step%29 == 0 {
			if err := tree.Delete(keys[i]); !errors.Is(err, dberr.ErrRowNotFound) {
				t.Fatalf("duplicate Delete(%d): %v", i, err)
			}
			var remaining [][]byte
			for j, key := range keys {
				if !removed[j] {
					remaining = append(remaining, key)
				}
			}
			assertIndexKeys(t, tree, nil, nil, remaining)
		}
	}
	if tree.RootPageID() != root {
		t.Fatal("root page changed")
	}
	var bounds indexBounds
	n, err := readIndexNode(tree.root, bounds)
	if err != nil {
		t.Fatal(err)
	}
	if leaf, ok := n.(*indexLeafNode); !ok || len(leaf.keys) != 0 {
		t.Fatalf("expected empty root leaf, got %#v", n)
	}
	if _, err := arena.Page(root + 1); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("child pages were not reclaimed: %v", err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertIndexKeys(t, tree, nil, nil, keys)
	if err := tree.Drop(); err != nil {
		t.Fatal(err)
	}
	if _, err := arena.Page(root); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("dropped root remains allocated: %v", err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertIndexKeys(t, tree, nil, nil, keys)
	if err := tree.Drop(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenIndexTree(arena, root); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("drop did not reclaim root: %v", err)
	}
}

func TestIndexTreeScanCapturesBounds(t *testing.T) {
	_, _, tree := newTestIndexTree(t)
	keys := [][]byte{[]byte("a"), []byte("ab"), []byte("b"), []byte("c")}
	for _, key := range keys {
		if err := tree.Add(key); err != nil {
			t.Fatal(err)
		}
	}
	lower, upper := []byte("a"), []byte("c")
	scan := tree.Scan(lower, upper)
	lower[0], upper[0] = 'z', 'a'
	var got [][]byte
	for key, err := range scan {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, key)
	}
	if !slices.EqualFunc(got, keys[:3], bytes.Equal) {
		t.Fatalf("scan returned %q, want %q", got, keys[:3])
	}
	assertIndexKeys(t, tree, nil, []byte{}, nil)
	assertIndexKeys(t, tree, []byte("b"), []byte("b"), nil)
}

func TestIndexNodeRejectsCorruption(t *testing.T) {
	const root = 19
	leaf := &indexLeafNode{
		keys: []indexKey{[]byte("a"), []byte("c")},
	}
	branch := &indexInternalNode{
		firstChild: 20,
		entries: []indexBranchEntry{
			{
				key:   []byte("b"),
				child: 21,
			},
		},
	}
	for _, tc := range []struct {
		name   string
		node   indexNode
		mutate func([]byte)
	}{
		{"wrong format", leaf, func(data []byte) { data[0] = leafPageKind }},
		{"leaf flag", leaf, func(data []byte) { data[1] = 2 }},
		{"branch flag", branch, func(data []byte) { data[1] = 1 }},
		{"leaf key size zero", leaf, func(data []byte) { data[13] = 0 }},
		{"leaf key too long", leaf, func(data []byte) { binary.BigEndian.PutUint16(data[12:], maxIndexKeySize+1) }},
		{"unsorted key", leaf, func(data []byte) { data[17] = 'a' }},
		{"unmarked leaf link", leaf, func(data []byte) { data[11] = 3 }},
		{"self leaf link", leaf, func(data []byte) {
			data[1] = leafFlagHasNext
			binary.BigEndian.PutUint64(data[4:], root)
		}},
		{"branch with one child", branch, func(data []byte) { data[3] = 0 }},
		{"self child", branch, func(data []byte) { binary.BigEndian.PutUint64(data[4:], root) }},
		{"duplicate child", branch, func(data []byte) { binary.BigEndian.PutUint64(data[15:], 20) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := encodeIndexNode(tc.node)
			tc.mutate(data)
			if _, err := decodeIndexNode(root, data); err == nil {
				t.Fatal("accepted corrupt node")
			}
		})
	}
	if _, err := decodeIndexNode(root, make([]byte, pageSize-1)); err == nil {
		t.Fatal("accepted truncated page")
	}
}

func TestIndexTreeRejectsCorruptLeafChain(t *testing.T) {
	_, arena, tree := newTestIndexTree(t)
	left, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	right, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if err := writeIndexNode(tree.root, &indexInternalNode{
		firstChild: left.ID(),
		entries: []indexBranchEntry{
			{
				key:   []byte("b"),
				child: right.ID(),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := writeIndexNode(left, &indexLeafNode{
		keys:        []indexKey{[]byte("a")},
		hasNextLeaf: true,
		nextLeaf:    right.ID(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := writeIndexNode(right, &indexLeafNode{
		keys: []indexKey{[]byte("a")},
	}); err != nil {
		t.Fatal(err)
	}
	count := 0
	for key, err := range tree.Scan(nil, nil) {
		if count == 0 && (err != nil || !bytes.Equal(key, []byte("a"))) || count == 1 && err == nil {
			t.Fatalf("entry %d: %q, %v", count, key, err)
		}
		count++
	}
	if count != 2 {
		t.Fatalf("scan returned %d entries including the corruption error, want 2", count)
	}
	if err := tree.Drop(); err == nil {
		t.Fatal("Drop accepted a child outside its bounds")
	}
}

func TestIndexDeleteCanSplitParent(t *testing.T) {
	_, arena, tree := newTestIndexTree(t)
	pages := make([]physical.Page, 6)
	for i := range pages {
		page, err := arena.Alloc()
		if err != nil {
			t.Fatal(err)
		}
		pages[i] = page
	}
	longKey := func(group, rank byte) indexKey {
		key := make(indexKey, maxIndexKeySize)
		key[0], key[1] = group, rank
		return key
	}
	branch := &indexInternalNode{
		firstChild: pages[0].ID(),
		entries:    make([]indexBranchEntry, len(pages)-1),
	}
	var keys [][]byte
	for i, page := range pages {
		leaf := &indexLeafNode{
			keys: []indexKey{
				longKey(byte(i), 0),
				longKey(byte(i), 1),
				longKey(byte(i), 2),
			},
		}
		if i == 1 {
			leaf.keys = append(leaf.keys, longKey(1, 3))
		}
		if i+1 < len(pages) {
			leaf.hasNextLeaf = true
			leaf.nextLeaf = pages[i+1].ID()
		}
		if i > 0 {
			separator := leaf.keys[0]
			if i == 1 {
				separator = separator[:1]
			}
			branch.entries[i-1] = indexBranchEntry{
				key:   separator,
				child: page.ID(),
			}
		}
		for _, key := range leaf.keys {
			keys = append(keys, key)
		}
		if err := writeIndexNode(page, leaf); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeIndexNode(tree.root, branch); err != nil {
		t.Fatal(err)
	}
	if err := tree.Delete(keys[0]); err != nil {
		t.Fatal(err)
	}
	assertIndexKeys(t, tree, nil, nil, keys[1:])
	var bounds indexBounds
	root, err := readIndexNode(tree.root, bounds)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(root.(*indexInternalNode).entries); got != 1 {
		t.Fatalf("root has %d separators, want 1 after splitting", got)
	}
	for _, key := range keys[1:] {
		if err := tree.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	assertIndexKeys(t, tree, nil, nil, nil)
}

func TestIndexSplitChecksParentSlotBeforeAlloc(t *testing.T) {
	_, arena, tree := newTestIndexTree(t)
	leaf := &indexLeafNode{
		keys: []indexKey{
			[]byte("left"),
			[]byte("right"),
		},
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("invalid parent slot did not panic")
			}
		}()
		_ = tree.splitPages(indexTreeStep[physical.Page]{
			branch: &indexInternalNode{},
			child:  1,
		}, tree.root, leaf)
	}()
	if len(leaf.keys) != 2 || leaf.hasNextLeaf {
		t.Fatal("invalid parent slot changed the child")
	}
	page, err := arena.Alloc()
	if err != nil || page.ID() != tree.RootPageID()+1 {
		t.Fatalf("invalid parent slot consumed a page: next=%d, err=%v", page.ID(), err)
	}
}

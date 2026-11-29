package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

func newTestBTree(t *testing.T) (string, *physical.Arena, *BTree) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tree.db")
	arena, err := physical.Create(path, pageSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		arena.Close()
	})
	tree, err := CreateBTree(arena)
	if err != nil {
		t.Fatal(err)
	}
	return path, arena, tree
}

func treeKey(value int) TreeKey {
	var key TreeKey
	binary.BigEndian.PutUint64(key[:], uint64(value))
	return key
}

func assertTreeRow(t *testing.T, tree *BTree, key int, want []byte, exists bool) {
	t.Helper()
	row, found, err := tree.Find(treeKey(key))
	if err != nil || found != exists || !bytes.Equal(row, want) {
		t.Fatalf("Find(%d): got len=%d, found=%v, err=%v; want len=%d, found=%v", key, len(row), found, err, len(want), exists)
	}
}

func TestBTreeUpdate(t *testing.T) {
	path, arena, tree := newTestBTree(t)
	rootID := tree.RootPageID()
	original := bytes.Repeat([]byte("a"), 1500)
	large := bytes.Repeat([]byte("b"), leafCapacity-leafEntryOverhead)
	for _, key := range []int{1, 2} {
		if err := tree.Add(treeKey(key), original); err != nil {
			t.Fatal(err)
		}
	}
	if err := tree.Update(treeKey(3), nil); !errors.Is(err, dberr.ErrRowNotFound) {
		t.Fatalf("updating missing key: %v", err)
	}
	if err := tree.Update(treeKey(2), make([]byte, len(large)+1)); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("updating oversized row: %v", err)
	}
	assertTreeRow(t, tree, 2, original, true)
	if err := tree.Update(treeKey(2), large); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tree.Update(treeKey(2), nil); err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, tree, 1, original, true)
	assertTreeRow(t, tree, 2, nil, true)
	n, err := readPageNode(tree.root, keyBounds{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := n.(*leafNode); !ok {
		t.Fatalf("root after shrinking updated row is %T", n)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, tree, 2, large, true)
	replacement := bytes.Repeat([]byte("c"), len(large))
	if err := tree.Update(treeKey(2), replacement); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := physical.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	tree, err = OpenBTree(reopened, rootID)
	if err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, tree, 1, original, true)
	assertTreeRow(t, tree, 2, replacement, true)
}

func TestBTreePointOperations(t *testing.T) {
	_, _, tree := newTestBTree(t)
	key := treeKey(7)
	row := []byte("record")
	assertTreeRow(t, tree, 7, nil, false)
	if err := tree.Add(key, row); err != nil {
		t.Fatal(err)
	}
	key[0]++
	row[0]++
	got, found, err := tree.Find(treeKey(7))
	if err != nil || !found || string(got) != "record" {
		t.Fatalf("Find(7) = %q, %v, %v", got, found, err)
	}
	got[0]++
	if err := tree.Add(treeKey(7), nil); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("duplicate Add = %v", err)
	}
	if err := tree.Add(treeKey(8), make([]byte, leafCapacity-leafEntryOverhead+1)); err == nil {
		t.Fatal("added oversized row")
	}
	if err := tree.Delete(treeKey(8)); !errors.Is(err, dberr.ErrRowNotFound) {
		t.Fatalf("Delete missing row = %v", err)
	}
	assertTreeRow(t, tree, 7, []byte("record"), true)
	if err := tree.Add(treeKey(9), nil); err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, tree, 9, nil, true)
}

func TestBTreeVariableLengthSplitAndRollback(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	left := bytes.Repeat([]byte("a"), 1800)
	middle := bytes.Repeat([]byte("b"), leafCapacity-leafEntryOverhead)
	right := bytes.Repeat([]byte("c"), 1800)
	if err := tree.Add(treeKey(3), right); err != nil {
		t.Fatal(err)
	}
	if err := tree.Add(treeKey(1), left); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tree.Add(treeKey(2), middle); err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, tree, 1, left, true)
	assertTreeRow(t, tree, 2, middle, true)
	assertTreeRow(t, tree, 3, right, true)
	if err := tree.Delete(treeKey(1)); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, tree, 1, left, true)
	assertTreeRow(t, tree, 2, nil, false)
	assertTreeRow(t, tree, 3, right, true)
}

func TestBTreeSplitRejectsAlreadyReferencedPage(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	left, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	missing := left.ID() + 1
	parent := &internalNode{
		firstChild: left.ID(),
		entries: []branchEntry{
			{
				key:   treeKey(10),
				child: missing,
			},
		},
	}
	leaf := &leafNode{
		entries: []Entry{
			{
				Key: treeKey(1),
				Row: make([]byte, leafCapacity-leafEntryOverhead),
			},
		},
		nextLeaf:    missing,
		hasNextLeaf: true,
	}
	seed := func(page physical.Page, n node) []byte {
		t.Helper()
		data := encodeNode(n)
		if err := page.Write(data); err != nil {
			t.Fatal(err)
		}
		return data
	}
	parentData := seed(tree.root, parent)
	leafData := seed(left, leaf)
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tree.Add(treeKey(2), nil); err == nil {
		t.Fatal("split accepted a new page already referenced by its parent")
	}
	checkPage := func(page physical.Page, want []byte) {
		t.Helper()
		got, err := page.Read()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("page %d changed on failed split, read error %v", page.ID(), err)
		}
	}
	checkPage(tree.root, parentData)
	checkPage(left, leafData)
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := arena.Page(missing); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("page allocated by rejected split is visible after rollback: %v", err)
	}
}

func TestBTreeGrowReopenAndShrink(t *testing.T) {
	path, arena, tree := newTestBTree(t)
	root := tree.RootPageID()
	page, err := arena.Page(root)
	if err != nil {
		t.Fatal(err)
	}
	emptyRoot, err := page.Read()
	if err != nil {
		t.Fatal(err)
	}
	const count = 281
	row := func(i int) []byte {
		key := treeKey(i)
		return bytes.Repeat(key[:], 264)
	}
	for step := range count {
		i := (step * 97) % count
		if err := tree.Add(treeKey(i), row(i)); err != nil {
			t.Fatalf("Add(%d): %v", i, err)
		}
	}
	if tree.RootPageID() != root {
		t.Fatal("root page ID changed during insertion")
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	arena, err = physical.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer arena.Close()
	tree, err = OpenBTree(arena, root)
	if err != nil {
		t.Fatal(err)
	}
	for i := range count {
		assertTreeRow(t, tree, i, row(i), true)
	}
	marker, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	for step := range count {
		i := (step * 53) % count
		if err := tree.Delete(treeKey(i)); err != nil {
			t.Fatalf("Delete(%d) at step %d: %v", i, step, err)
		}
		assertTreeRow(t, tree, i, nil, false)
	}
	page, err = arena.Page(root)
	if err != nil {
		t.Fatal(err)
	}
	shrunkRoot, err := page.Read()
	if err != nil {
		t.Fatal(err)
	}
	if tree.RootPageID() != root || !bytes.Equal(shrunkRoot, emptyRoot) {
		t.Fatal("deleting all records did not restore the empty root leaf")
	}
	for id := root + 1; id < marker.ID(); id++ {
		if _, err := arena.Page(id); !errors.Is(err, dberr.ErrInvalidPage) {
			t.Fatalf("merged page %d still accessible: %v", id, err)
		}
	}
	if err := tree.Add(treeKey(1), []byte("new")); err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, tree, 1, []byte("new"), true)
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	for i := range count {
		assertTreeRow(t, tree, i, row(i), true)
	}
}

func TestBTreeRolledBackRoot(t *testing.T) {
	_, arena, stale := newTestBTree(t)
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	tree, err := CreateBTree(arena)
	if err != nil {
		t.Fatal(err)
	}
	if tree.RootPageID() != stale.RootPageID() {
		t.Fatal("rolled-back root page was not reused")
	}
	if err := tree.Add(treeKey(1), []byte("kept")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := stale.Find(treeKey(1)); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("Find using stale root = %v", err)
	}
	if err := stale.Add(treeKey(2), nil); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("Add using stale root = %v", err)
	}
	if err := stale.Delete(treeKey(1)); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("Delete using stale root = %v", err)
	}
	assertTreeRow(t, tree, 1, []byte("kept"), true)
	assertTreeRow(t, tree, 2, nil, false)
}

func TestBTreeRejectsCorruptSearchPath(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	first, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	second, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	branch := &internalNode{
		firstChild: first.ID(),
		entries: []branchEntry{
			{
				key:   treeKey(10),
				child: second.ID(),
			},
		},
	}
	if err := writeNode(tree.root, branch); err != nil {
		t.Fatal(err)
	}
	leaf := &leafNode{
		entries: []Entry{
			{
				Key: treeKey(10),
			},
		},
	}
	if err := writeNode(first, leaf); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.Find(treeKey(1)); err == nil {
		t.Fatal("accepted a leaf outside its parent's key range")
	}
	branch.entries[0].key = treeKey(5)
	branch.firstChild = tree.RootPageID()
	if err := writeNode(first, branch); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.Find(treeKey(1)); err == nil {
		t.Fatal("accepted a cycle through two internal pages")
	}
	branch.entries[0].key = treeKey(10)
	branch.firstChild = first.ID()
	branch.entries[0].child = tree.RootPageID()
	if err := writeNode(second, branch); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.Find(treeKey(10)); err == nil {
		t.Fatal("accepted an internal separator equal to the subtree lower bound")
	}
}

func TestBTreeScan(t *testing.T) {
	_, _, tree := newTestBTree(t)
	for range tree.Scan(nil, nil) {
		t.Fatal("empty tree yielded an entry")
	}
	for _, key := range []int{8, 2, 12, 0, 10, 4, 6} {
		if err := tree.Add(treeKey(key), bytes.Repeat([]byte{byte(key)}, 1500)); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		lower, upper *TreeKey
		want         []byte
	}{
		{nil, nil, []byte{0, 2, 4, 6, 8, 10, 12}},
		{nil, new(TreeKey), nil},
		{new(treeKey(2)), new(treeKey(10)), []byte{2, 4, 6, 8}},
		{new(treeKey(3)), new(treeKey(9)), []byte{4, 6, 8}},
		{nil, new(treeKey(2)), []byte{0}},
		{new(treeKey(9)), nil, []byte{10, 12}},
		{new(treeKey(13)), nil, nil},
		{new(treeKey(8)), new(treeKey(8)), nil},
		{new(treeKey(8)), new(treeKey(2)), nil},
	} {
		var got []byte
		for entry, err := range tree.Scan(tc.lower, tc.upper) {
			if err != nil {
				t.Fatal(err)
			}
			key := byte(binary.BigEndian.Uint64(entry.Key[:]))
			if !bytes.Equal(entry.Row, bytes.Repeat([]byte{key}, 1500)) {
				t.Fatalf("unexpected row for key %d", key)
			}
			got = append(got, key)
			entry.Key[0] = 0xff
			entry.Row[0]++
		}
		if !bytes.Equal(got, tc.want) {
			t.Errorf("scan [%x,%x) = %v, want %v", tc.lower, tc.upper, got, tc.want)
		}
	}
}

func TestBTreeScanCapturesBounds(t *testing.T) {
	_, _, tree := newTestBTree(t)
	for i := range 3 {
		if err := tree.Add(treeKey(i), nil); err != nil {
			t.Fatal(err)
		}
	}
	lower, upper := treeKey(1), treeKey(2)
	scan := tree.Scan(&lower, &upper)
	lower, upper = treeKey(0), treeKey(3)
	count := 0
	for entry, err := range scan {
		if err != nil || entry.Key != treeKey(1) {
			t.Fatalf("scan [1, 2) yielded key %x, error %v", entry.Key, err)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("scan [1, 2) yielded %d entries", count)
	}
}

func TestBTreeScanLeafChain(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	for i := range 3 {
		if err := tree.Add(treeKey(i), make([]byte, leafCapacity-leafEntryOverhead)); err != nil {
			t.Fatal(err)
		}
	}
	_, first, _, err := tree.locate(treeKey(0))
	if err != nil {
		t.Fatal(err)
	}
	_, lastPage, last, err := tree.locate(treeKey(2))
	if err != nil {
		t.Fatal(err)
	}
	last.nextLeaf = first.ID()
	last.hasNextLeaf = true
	if err := writeNode(lastPage, last); err != nil {
		t.Fatal(err)
	}
	count := 0
	var scanErr error
	for _, err := range tree.Scan(nil, nil) {
		if err != nil {
			scanErr = err
			break
		}
		count++
		if count > 3 {
			t.Fatal("scan repeated a leaf")
		}
	}
	if count != 3 || scanErr == nil {
		t.Fatalf("scan over cycle returned %d entries, error %v", count, scanErr)
	}
	seen := 0
	for _, err := range tree.Scan(new(treeKey(2)), nil) {
		if err != nil {
			t.Fatal(err)
		}
		seen++
		break
	}
	if seen != 1 {
		t.Fatalf("early exit saw %d entries", seen)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	count = 0
	for _, err := range tree.Scan(nil, nil) {
		count++
		if !errors.Is(err, dberr.ErrArenaClosed) {
			t.Fatalf("scan after close: %v", err)
		}
	}
	if count != 1 {
		t.Fatalf("scan after close yielded %d results", count)
	}
}

func TestBTreeDropEmptyAndReusedRoot(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	if err := tree.Drop(); err != nil {
		t.Fatal(err)
	}
	replacement, err := CreateBTree(arena)
	if err != nil {
		t.Fatal(err)
	}
	if replacement.RootPageID() != tree.RootPageID() {
		t.Fatal("empty tree root was not reused")
	}
	if err := tree.Drop(); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("Drop with a stale root: %v", err)
	}
	if err := replacement.Add(treeKey(1), nil); err != nil {
		t.Fatal(err)
	}
}

func TestBTreeDropReclaimsTree(t *testing.T) {
	path, arena, tree := newTestBTree(t)
	other, err := CreateBTree(arena)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Add(treeKey(1), []byte("other table")); err != nil {
		t.Fatal(err)
	}
	row := bytes.Repeat([]byte{7}, leafCapacity-leafEntryOverhead)
	for i := range maxChildren + 1 {
		if err := tree.Add(treeKey(i), row); err != nil {
			t.Fatal(err)
		}
	}
	end, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tree.Drop(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	for i := range maxChildren + 1 {
		assertTreeRow(t, tree, i, row, true)
	}
	if err := tree.Drop(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := physical.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for id := tree.RootPageID(); id < end.ID(); id++ {
		if id == other.RootPageID() {
			continue
		}
		if _, err := reopened.Page(id); !errors.Is(err, dberr.ErrInvalidPage) {
			t.Fatalf("dropped page %d: %v", id, err)
		}
	}
	if _, err := reopened.Page(end.ID()); err != nil {
		t.Fatal(err)
	}
	other, err = OpenBTree(reopened, other.RootPageID())
	if err != nil {
		t.Fatal(err)
	}
	assertTreeRow(t, other, 1, []byte("other table"), true)
}

func TestBTreeDropRollsBackAfterMissingChild(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	row := make([]byte, leafCapacity-leafEntryOverhead)
	for i := range 2 {
		if err := tree.Add(treeKey(i), row); err != nil {
			t.Fatal(err)
		}
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	root, err := readPageNode(tree.root, keyBounds{})
	if err != nil {
		t.Fatal(err)
	}
	right, err := arena.Page(root.(*internalNode).childAt(1))
	if err != nil {
		t.Fatal(err)
	}
	if err := right.Free(); err != nil {
		t.Fatal(err)
	}
	if err := tree.Drop(); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("Drop with a missing child: %v", err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		assertTreeRow(t, tree, i, row, true)
	}
}

func TestBTreeRejectsLeafWithWrongRootRole(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	child, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	peer, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	rootLeaf := &leafNode{
		entries: []Entry{
			{
				Key: treeKey(1),
			},
		},
		nextLeaf:    peer.ID(),
		hasNextLeaf: true,
	}
	if err := writeNode(tree.root, rootLeaf); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenBTree(arena, tree.RootPageID()); err == nil {
		t.Fatal("opened root leaf with a successor")
	}
	if _, _, err := tree.Find(treeKey(1)); err == nil {
		t.Fatal("read root leaf with a successor")
	}
	branch := &internalNode{
		firstChild: child.ID(),
		entries: []branchEntry{
			{
				key:   treeKey(10),
				child: peer.ID(),
			},
		},
	}
	if err := writeNode(tree.root, branch); err != nil {
		t.Fatal(err)
	}
	if err := writeNode(child, &leafNode{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.Find(treeKey(3)); err == nil {
		t.Fatal("empty child leaf returned a normal lookup result")
	}
	if err := tree.Add(treeKey(3), nil); err == nil {
		t.Fatal("inserted into an empty non-root leaf")
	}
	for _, err := range tree.Scan(nil, nil) {
		if err != nil {
			return
		}
		t.Fatal("scan yielded an entry from the corrupt tree")
	}
	t.Fatal("scan omitted corruption")
}

func TestBTreeSplitRejectsDanglingLeafSuccessor(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	left, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	right, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	missing := right.ID() + 1
	parent := encodeNode(&internalNode{
		firstChild: left.ID(),
		entries: []branchEntry{
			{
				key:   treeKey(10),
				child: right.ID(),
			},
		},
	})
	leaf := encodeNode(&leafNode{
		entries: []Entry{
			{
				Key: treeKey(1),
				Row: make([]byte, leafCapacity-leafEntryOverhead),
			},
		},
		nextLeaf:    missing,
		hasNextLeaf: true,
	})
	if err := tree.root.Write(parent); err != nil {
		t.Fatal(err)
	}
	if err := left.Write(leaf); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tree.Add(treeKey(2), nil); err == nil {
		t.Fatal("split allocated a right leaf pointing at itself")
	}
	for page, want := range map[physical.Page][]byte{
		tree.root: parent,
		left:      leaf,
	} {
		got, err := page.Read()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("rejected split changed page %d, read error %v", page.ID(), err)
		}
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := arena.Page(missing); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("new page remained after rollback: %v", err)
	}
}

func TestReadBTreeSharedRootReturnsIndependentRows(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	key := treeKey(1)
	if err := tree.Add(key, []byte("row")); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := arena.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	reader := snapshotPageReader{
		snapshot: snapshot,
	}
	view, err := OpenReadBTree(reader, tree.RootPageID())
	if err != nil {
		t.Fatal(err)
	}
	for entry, err := range view.Scan(nil, nil) {
		if err != nil {
			t.Fatal(err)
		}
		entry.Row[0]++
	}
	row, found, err := view.Find(key)
	if err != nil || !found || string(row) != "row" {
		t.Fatalf("scan modified cached root: %q, %v, %v", row, found, err)
	}
	row[0]++
	row, found, err = view.FindBorrowed(key)
	if err != nil || !found || string(row) != "row" {
		t.Fatalf("Find modified cached root: %q, %v, %v", row, found, err)
	}
}

func TestBTreeRootSplitRejectsDanglingChild(t *testing.T) {
	_, arena, tree := newTestBTree(t)
	leaf, err := arena.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	if err := writeNode(leaf, &leafNode{
		entries: []Entry{
			{
				Key: treeKey(1),
				Row: make([]byte, leafCapacity-leafEntryOverhead),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	root := &internalNode{
		firstChild: leaf.ID(),
		entries:    make([]branchEntry, maxChildren-1),
	}
	for i := range root.entries {
		root.entries[i] = branchEntry{
			key:   treeKey(10 + i),
			child: leaf.ID() + 2 + physical.PageID(i),
		}
	}
	data := encodeNode(root)
	if err := tree.root.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := arena.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tree.Add(treeKey(2), nil); err == nil {
		t.Fatal("root split reused a referenced child page")
	}
	got, err := tree.root.Read()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("root changed after rejected split: %v", err)
	}
	if err := arena.Rollback(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []physical.PageID{leaf.ID() + 1, leaf.ID() + 2} {
		if _, err := arena.Page(id); !errors.Is(err, dberr.ErrInvalidPage) {
			t.Fatalf("page %d visible after rollback: %v", id, err)
		}
	}
	assertTreeRow(t, tree, 2, nil, false)
}

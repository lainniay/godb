package paged

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"github.com/lainniay/godb/internal/physical"
)

func TestNodePageLayout(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    node
		want []byte
	}{
		{
			name: "leaf linked to page zero",
			n: &leafNode{
				entries:     testLeafEntries(splitKeys("00000001", "00000003"), [][]byte{[]byte("abc"), []byte("")}),
				hasNextLeaf: true,
			},
			want: []byte("\x01\x01\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00" +
				"00000001\x00\x03abc" + "00000003\x00\x00"),
		},
		{
			name: "unlinked leaf",
			n: &leafNode{
				entries: []Entry{
					{
						Key: TreeKey{'a'},
						Row: []byte{1},
					},
				},
			},
			want: []byte("\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00" +
				"a\x00\x00\x00\x00\x00\x00\x00\x00\x01\x01"),
		},
		{
			name: "leaf linked to maximum page ID",
			n: &leafNode{
				entries: []Entry{
					{
						Key: TreeKey{'a'},
						Row: []byte{1},
					},
				},
				nextLeaf:    math.MaxUint64,
				hasNextLeaf: true,
			},
			want: []byte("\x01\x01\x00\x01\xff\xff\xff\xff\xff\xff\xff\xff" +
				"a\x00\x00\x00\x00\x00\x00\x00\x00\x01\x01"),
		},
		{
			name: "internal",
			n: &internalNode{
				firstChild: 1 << 63,
				entries:    testBranchEntries(splitKeys("00000004"), []physical.PageID{math.MaxUint64}),
			},
			want: []byte("\x02\x00\x00\x01\x80\x00\x00\x00\x00\x00\x00\x00" +
				"00000004\xff\xff\xff\xff\xff\xff\xff\xff"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := encodeNode(tc.n)
			if len(page) != pageSize || !bytes.Equal(page[:len(tc.want)], tc.want) {
				t.Fatalf("unexpected node page prefix %x", page[:len(tc.want)])
			}
			n, err := decodeNode(1, page)
			if err != nil || !reflect.DeepEqual(n, tc.n) {
				t.Fatalf("decoded %#v, want %#v, err %v", n, tc.n, err)
			}
			if leaf, ok := n.(*leafNode); ok {
				for _, entry := range leaf.entries {
					if cap(entry.Row) != len(entry.Row) {
						t.Fatal("decoded entry can overwrite its neighbor by appending")
					}
				}
			}
		})
	}
}

func TestNodePageCapacity(t *testing.T) {
	leaf := &leafNode{
		entries: testLeafEntries(splitKeys("00000001"), [][]byte{make([]byte, leafCapacity-leafEntryOverhead)}),
	}
	n, err := decodeNode(0, encodeNode(leaf))
	if err != nil || !reflect.DeepEqual(n, leaf) {
		t.Fatalf("full leaf round trip: %v", err)
	}
	leaf.entries[0].Row = append(leaf.entries[0].Row, 0)
	expectEncodePanic(t, leaf)
	branch := &internalNode{
		entries: make([]branchEntry, maxChildren-1),
	}
	for i := range branch.entries {
		branch.entries[i] = branchEntry{
			key:   treeKey(i),
			child: physical.PageID(i + 1),
		}
	}
	n, err = decodeNode(maxChildren, encodeNode(branch))
	if err != nil || !reflect.DeepEqual(n, branch) {
		t.Fatalf("full internal round trip: %v", err)
	}
	branch.entries = append(branch.entries, branchEntry{
		key:   treeKey(maxChildren),
		child: maxChildren,
	})
	expectEncodePanic(t, branch)
}

func expectEncodePanic(t *testing.T, n node) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("encoded invalid %T", n)
		}
	}()
	encodeNode(n)
}

func TestCorruptNodePage(t *testing.T) {
	leaf := encodeNode(&leafNode{
		entries: testLeafEntries(splitKeys("00000001", "00000002"), [][]byte{[]byte("abc"), []byte("")}),
	})
	branch := encodeNode(&internalNode{
		firstChild: 1,
		entries:    testBranchEntries(splitKeys("00000003"), []physical.PageID{2}),
	})
	for _, tc := range []struct {
		name   string
		page   []byte
		offset int
		bytes  []byte
	}{
		{"short node", leaf[:pageSize-1], 0, nil},
		{"unknown kind", leaf, 0, []byte{99}},
		{"unknown leaf flag", leaf, 1, []byte{2}},
		{"successor field set without flag", leaf, 11, []byte{3}},
		{"leaf links to itself", leaf, 1, []byte{1}},
		{"bad row size", leaf, 20, []byte{0xff, 0xff}},
		{"truncated second entry", leaf, 20, []byte{0x0f, 0xea}},
		{"leaf keys out of order", leaf, 19, []byte{'3'}},
		{"duplicate leaf key", leaf, 19, []byte{'2'}},
		{"too many leaf keys", leaf, 2, []byte{0xff, 0xff}},
		{"too many internal keys", branch, 2, []byte{0x01, 0x00}},
		{"duplicate child", branch, 27, []byte{1}},
		{"child links to parent", branch, 27, []byte{0}},
		{"internal node has only one child", branch, 3, []byte{0}},
		{"leaf flag on internal node", branch, 1, []byte{1}},
		{"first child links to parent", branch, 11, []byte{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := bytes.Clone(tc.page)
			copy(page[tc.offset:], tc.bytes)
			if _, err := decodeNode(0, page); err == nil {
				t.Fatal("accepted corrupt node")
			}
		})
	}
}

func TestMergeLeafChildren(t *testing.T) {
	keys := stateTestKeys(5)
	parent := internalNode{
		firstChild: 10,
		entries:    testBranchEntries([]TreeKey{keys[1], keys[4]}, []physical.PageID{20, 30}),
	}
	rows := [][]byte{{1}, bytes.Repeat([]byte{2}, leafCapacity-3*leafEntryOverhead-2), {3}}
	left := leafNode{
		entries:     testLeafEntries(keys[1:4], rows),
		nextLeaf:    30,
		hasNextLeaf: true,
	}
	right := parent.splitChild(1, &left, 1, 40).(*leafNode)
	right.entries[1].Row = []byte{3, 4}
	if parent.mergeChildren(1, &left, right) {
		t.Fatal("merge accepted one byte over leaf capacity")
	}
	checkBranch(t, &parent, []TreeKey{keys[1], keys[2], keys[4]}, []physical.PageID{10, 20, 40, 30})
	checkSplitValue(t, left.entries, testLeafEntries(keys[1:2], rows[:1]))
	checkNextLeaf(t, &left, 40)
	checkSplitValue(t, right.entries, testLeafEntries(keys[2:4], [][]byte{rows[1], {3, 4}}))
	checkNextLeaf(t, right, 30)

	right.entries[1].Row = rows[2]
	if !parent.mergeChildren(1, &left, right) {
		t.Fatal("could not merge leaves at the capacity limit")
	}
	checkBranch(t, &parent, []TreeKey{keys[1], keys[4]}, []physical.PageID{10, 20, 30})
	checkSplitValue(t, left.entries, testLeafEntries(keys[1:4], rows))
	checkNextLeaf(t, &left, 30)
}

func TestMergeInternalChildren(t *testing.T) {
	keys := stateTestKeys(maxChildren)
	pages := make([]physical.PageID, maxChildren+1)
	for i := range pages {
		pages[i] = physical.PageID(i + 3)
	}
	parent := internalNode{
		firstChild: 1,
	}
	left := internalNode{
		firstChild: pages[0],
		entries:    testBranchEntries(keys, pages[1:]),
	}
	middle := len(keys) / 2
	right := parent.splitChild(0, &left, middle, 2).(*internalNode)
	if parent.mergeChildren(0, &left, right) {
		t.Fatal("merge accepted one child over internal capacity")
	}
	checkBranch(t, &parent, keys[middle:middle+1], []physical.PageID{1, 2})
	checkBranch(t, &left, keys[:middle], pages[:middle+1])
	checkBranch(t, right, keys[middle+1:], pages[middle+1:])

	right.entries = right.entries[:len(right.entries)-1]
	if !parent.mergeChildren(0, &left, right) {
		t.Fatal("could not merge internal nodes at the capacity limit")
	}
	checkBranch(t, &parent, nil, []physical.PageID{1})
	checkBranch(t, &left, keys[:maxChildren-1], pages[:maxChildren])
}

func TestMergeLastLeaf(t *testing.T) {
	parent := internalNode{
		firstChild: 1,
	}
	left := leafNode{
		entries: testLeafEntries(stateTestKeys(2), [][]byte{{1}, {2}}),
	}
	right := parent.splitChild(0, &left, 1, 2)
	if !parent.mergeChildren(0, &left, right) {
		t.Fatal("could not merge last leaf")
	}
	if left.hasNextLeaf {
		t.Fatal("last leaf has a successor after merge")
	}
}

func TestMergeRejectsInvalidChildren(t *testing.T) {
	keys := stateTestKeys(2)
	parent := internalNode{
		firstChild: 1,
		entries:    testBranchEntries(keys[1:], []physical.PageID{2}),
	}
	left := leafNode{
		entries:     testLeafEntries(keys[:1], [][]byte{{1}}),
		nextLeaf:    2,
		hasNextLeaf: true,
	}
	right := leafNode{
		entries: testLeafEntries(keys[1:], [][]byte{{2}}),
	}
	branch := internalNode{
		firstChild: 3,
	}
	expectPanic := func(index int, sibling node) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatal("invalid merge did not panic")
			}
		}()
		parent.mergeChildren(index, &left, sibling)
	}
	expectPanic(-1, &right)
	expectPanic(1, &right)
	expectPanic(0, &branch)
	expectPanic(0, &left)
	checkBranch(t, &parent, stateTestKeys(2)[1:], []physical.PageID{1, 2})
	checkSplitValue(t, left.entries, testLeafEntries(stateTestKeys(1), [][]byte{{1}}))
	checkNextLeaf(t, &left, 2)
	checkSplitValue(t, right.entries, testLeafEntries(stateTestKeys(2)[1:], [][]byte{{2}}))
	if right.hasNextLeaf {
		t.Fatal("invalid merge changed right leaf")
	}
}

func testLeafEntries(keys []TreeKey, rows [][]byte) []Entry {
	entries := make([]Entry, len(keys))
	for i, key := range keys {
		entries[i] = Entry{
			Key: key,
			Row: rows[i],
		}
	}
	return entries
}

func testBranchEntries(keys []TreeKey, rightChildren []physical.PageID) []branchEntry {
	entries := make([]branchEntry, len(keys))
	for i, key := range keys {
		entries[i] = branchEntry{
			key:   key,
			child: rightChildren[i],
		}
	}
	return entries
}

func checkBranch(t *testing.T, n *internalNode, keys []TreeKey, children []physical.PageID) {
	t.Helper()
	if n.firstChild != children[0] || len(n.entries) != len(keys) {
		t.Fatalf("unexpected first child %d or entry count %d", n.firstChild, len(n.entries))
	}
	for i, entry := range n.entries {
		if entry.key != keys[i] || entry.child != children[i+1] {
			t.Fatalf("entry %d: got %#v, want key %v and child %d", i, entry, keys[i], children[i+1])
		}
	}
}

func checkNextLeaf(t *testing.T, leaf *leafNode, want physical.PageID) {
	t.Helper()
	if !leaf.hasNextLeaf || leaf.nextLeaf != want {
		t.Fatalf("successor: got %d (present %t), want %d", leaf.nextLeaf, leaf.hasNextLeaf, want)
	}
}

func splitKeys(values ...string) []TreeKey {
	keys := make([]TreeKey, len(values))
	for i, value := range values {
		copy(keys[i][:], value)
	}
	return keys
}

func checkSplitValue(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func expectSplitPanic(t *testing.T, parent *internalNode, childIndex int, child node, splitAt int, rightID physical.PageID) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("expected panic splitting %T at %d (child index %d, right page %d)", child, splitAt, childIndex, rightID)
		}
	}()
	parent.splitChild(childIndex, child, splitAt, rightID)
}

func TestSplitLeafChild(t *testing.T) {
	next := physical.PageID(30)
	parent := internalNode{
		firstChild: 10,
		entries:    testBranchEntries(splitKeys("b", "z"), []physical.PageID{20, 30}),
	}
	left := leafNode{
		entries:     testLeafEntries(splitKeys("b", "c", "d"), [][]byte{{1}, {2, 2}, {3}}),
		nextLeaf:    next,
		hasNextLeaf: true,
	}
	sibling := parent.splitChild(1, &left, 1, 40)
	right, ok := sibling.(*leafNode)
	if !ok || right == nil {
		t.Fatalf("split returned %T, want *leafNode", sibling)
	}
	checkBranch(t, &parent, splitKeys("b", "c", "z"), []physical.PageID{10, 20, 40, 30})
	checkSplitValue(t, left.entries, testLeafEntries(splitKeys("b"), [][]byte{{1}}))
	checkNextLeaf(t, &left, 40)
	checkNextLeaf(t, right, next)

	left.entries = append(left.entries, Entry{
		Key: TreeKey{'b', 'b'},
		Row: []byte{4},
	})
	checkSplitValue(t, right.entries, testLeafEntries(splitKeys("c", "d"), [][]byte{{2, 2}, {3}}))
	right.entries[0].Key[0] = 'x'
	checkSplitValue(t, parent.entries[1].key, TreeKey{'c'})
}

func TestSplitLastLeaf(t *testing.T) {
	parent := internalNode{
		firstChild: 10,
	}
	left := leafNode{
		entries: testLeafEntries(splitKeys("a", "b"), [][]byte{{1}, {2}}),
	}
	sibling := parent.splitChild(0, &left, 1, 20)
	right, ok := sibling.(*leafNode)
	if !ok || right == nil {
		t.Fatalf("split returned %T, want *leafNode", sibling)
	}
	checkNextLeaf(t, &left, 20)
	if right.hasNextLeaf {
		t.Fatal("last leaf has a successor")
	}
}

func TestSplitInternalChild(t *testing.T) {
	parent := internalNode{
		firstChild: 1,
		entries:    testBranchEntries(splitKeys("b", "z"), []physical.PageID{2, 3}),
	}
	left := internalNode{
		firstChild: 10,
		entries:    testBranchEntries(splitKeys("c", "d", "e"), []physical.PageID{20, 30, 40}),
	}
	sibling := parent.splitChild(1, &left, 1, 4)
	right, ok := sibling.(*internalNode)
	if !ok || right == nil {
		t.Fatalf("split returned %T, want *internalNode", sibling)
	}
	checkBranch(t, &parent, splitKeys("b", "d", "z"), []physical.PageID{1, 2, 4, 3})
	checkBranch(t, &left, splitKeys("c"), []physical.PageID{10, 20})
	left.entries = append(left.entries, branchEntry{
		key:   TreeKey{'c', 'a'},
		child: 11,
	}, branchEntry{
		key:   TreeKey{'c', 'b'},
		child: 12,
	})
	checkBranch(t, right, splitKeys("e"), []physical.PageID{30, 40})
}

func TestSplitRejectsInvalidPosition(t *testing.T) {
	parent := internalNode{
		firstChild: 1,
	}
	leaf := leafNode{
		entries: testLeafEntries(splitKeys("a", "b"), [][]byte{{1}, {2}}),
	}
	branch := internalNode{
		firstChild: 10,
		entries:    testBranchEntries(splitKeys("a", "b", "c"), []physical.PageID{20, 30, 40}),
	}
	for _, position := range [][2]int{{-1, 1}, {1, 1}, {0, 0}, {0, 2}} {
		child, split := position[0], position[1]
		expectSplitPanic(t, &parent, child, &leaf, split, 2)
		expectSplitPanic(t, &parent, child, &branch, split, 2)
	}
	checkBranch(t, &parent, nil, []physical.PageID{1})
	checkSplitValue(t, leaf.entries, testLeafEntries(splitKeys("a", "b"), [][]byte{{1}, {2}}))
	if leaf.hasNextLeaf {
		t.Fatal("invalid split changed successor")
	}
	checkBranch(t, &branch, splitKeys("a", "b", "c"), []physical.PageID{10, 20, 30, 40})
}

func TestSplitRejectsInvalidChild(t *testing.T) {
	parent := internalNode{
		firstChild: 1,
		entries:    testBranchEntries(splitKeys("g", "m", "s"), []physical.PageID{2, 3, 4}),
	}
	for _, child := range []node{nil, (*leafNode)(nil), (*internalNode)(nil), &parent} {
		expectSplitPanic(t, &parent, 1, child, 1, 5)
	}

	checkBranch(t, &parent, splitKeys("g", "m", "s"), []physical.PageID{1, 2, 3, 4})
}

func stateTestKeys(count int) []TreeKey {
	keys := make([]TreeKey, count)
	for i := range keys {
		keys[i] = treeKey(i + 1)
	}
	return keys
}

func TestInternalNodeState(t *testing.T) {
	for _, tc := range []struct {
		children int
		want     nodeState
	}{
		{127, nodeUnderfull},
		{128, nodeNormal},
		{129, nodeNormal},
		{256, nodeNormal},
		{257, nodeOverflow},
	} {
		children := make([]physical.PageID, tc.children)
		for i := range children {
			children[i] = physical.PageID(i + 1)
		}
		var n node = &internalNode{
			firstChild: children[0],
			entries:    testBranchEntries(stateTestKeys(tc.children-1), children[1:]),
		}
		if got := n.state(); got != tc.want {
			t.Errorf("%d children: got %v, want %v", tc.children, got, tc.want)
		}
	}
}

func TestLeafNodeState(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rowSizes []int
		want     nodeState
	}{
		{"empty", nil, nodeUnderfull},
		{"below half", []int{2031}, nodeUnderfull},
		{"exactly half", []int{2032}, nodeNormal},
		{"equal rows", []int{1036, 1036}, nodeNormal},
		{"shorter first row", []int{40, 2032}, nodeNormal},
		{"shorter last row", []int{2032, 40}, nodeNormal},
		{"exactly full", []int{2032, 2032}, nodeNormal},
		{"one byte over", []int{2032, 2033}, nodeOverflow},
	} {
		rows := make([][]byte, len(tc.rowSizes))
		for i, size := range tc.rowSizes {
			rows[i] = make([]byte, size)
		}
		var n node = &leafNode{
			entries: testLeafEntries(stateTestKeys(len(rows)), rows),
		}
		if got := n.state(); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestTakeLeaf(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fromLeft  bool
		widths    []int
		before    int
		after     int
		wantPanic bool
	}{
		{"from left fitting exactly", true, []int{2042, 50, 4034}, 2, 1, false},
		{"from right leaving exactly half", false, []int{2020, 50, 2042}, 1, 2, false},
		{"from overflowing left leaf", true, []int{2042, 2500, 20}, 2, 1, false},
		{"left boundary too large to lend", true, []int{50, 2042, 2000}, 2, 2, false},
		{"right record exceeds free space by one", false, []int{4035, 50, 2042}, 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := stateTestKeys(len(tc.widths) + 2)
			first, last := keys[0], keys[len(keys)-1]
			keys = keys[1 : len(keys)-1]
			rows := make([][]byte, len(keys))
			for i, width := range tc.widths {
				rows[i] = bytes.Repeat([]byte{byte(i + 1)}, width-leafEntryOverhead)
			}
			parent := internalNode{
				firstChild: 10,
				entries:    testBranchEntries([]TreeKey{first, keys[tc.before], last}, []physical.PageID{20, 30, 40}),
			}
			left := leafNode{
				entries:     testLeafEntries(keys[:tc.before], rows[:tc.before]),
				nextLeaf:    30,
				hasNextLeaf: true,
			}
			right := leafNode{
				entries:     testLeafEntries(keys[tc.before:], rows[tc.before:]),
				nextLeaf:    40,
				hasNextLeaf: true,
			}
			checkTake(t, tc.before != tc.after, tc.wantPanic, func() bool {
				if tc.fromLeft {
					return parent.takeFromLeft(1, &left, &right)
				}
				return parent.takeFromRight(1, &left, &right)
			})
			checkSplitValue(t, left.entries, testLeafEntries(keys[:tc.after], rows[:tc.after]))
			checkSplitValue(t, right.entries, testLeafEntries(keys[tc.after:], rows[tc.after:]))
			checkNextLeaf(t, &left, 30)
			checkNextLeaf(t, &right, 40)

			wantSeparator := keys[tc.after]
			right.entries[0].Key[0] ^= 1
			checkBranch(t, &parent, []TreeKey{first, wantSeparator, last}, []physical.PageID{10, 20, 30, 40})
		})
	}
}

func TestTakeInternal(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fromLeft bool
		left     int
		right    int
		wantLeft int
	}{
		{"from left", true, minChildren + 2, minChildren - 1, minChildren + 1},
		{"from right", false, minChildren - 1, minChildren + 2, minChildren},
		{"left at minimum", true, minChildren, minChildren - 1, minChildren},
		{"left already full", false, maxChildren, minChildren + 1, maxChildren},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pages := make([]physical.PageID, tc.left+tc.right)
			for i := range pages {
				pages[i] = physical.PageID(i + 10)
			}
			keys := stateTestKeys(len(pages) - 1)
			parent := internalNode{
				firstChild: 1,
				entries:    testBranchEntries([]TreeKey{keys[tc.left-1]}, []physical.PageID{2}),
			}
			left := internalNode{
				firstChild: pages[0],
				entries:    testBranchEntries(keys[:tc.left-1], pages[1:tc.left]),
			}
			right := internalNode{
				firstChild: pages[tc.left],
				entries:    testBranchEntries(keys[tc.left:], pages[tc.left+1:]),
			}
			wantTaken := tc.wantLeft != tc.left
			checkTake(t, wantTaken, !wantTaken, func() bool {
				if tc.fromLeft {
					return parent.takeFromLeft(0, &left, &right)
				}
				return parent.takeFromRight(0, &left, &right)
			})
			checkBranch(t, &parent, keys[tc.wantLeft-1:tc.wantLeft], []physical.PageID{1, 2})
			checkBranch(t, &left, keys[:tc.wantLeft-1], pages[:tc.wantLeft])
			checkBranch(t, &right, keys[tc.wantLeft:], pages[tc.wantLeft:])
		})
	}
}

func TestTakeRejectsMissingSibling(t *testing.T) {
	parent := internalNode{
		firstChild: 1,
	}
	left := leafNode{
		entries:     testLeafEntries(splitKeys("a"), [][]byte{{1}}),
		nextLeaf:    2,
		hasNextLeaf: true,
	}
	right := leafNode{
		entries: testLeafEntries(splitKeys("b"), [][]byte{{2}}),
	}
	for _, take := range []func(int, node, node) bool{parent.takeFromLeft, parent.takeFromRight} {
		checkTake(t, false, true, func() bool {
			return take(0, &left, &right)
		})
	}
	checkBranch(t, &parent, nil, []physical.PageID{1})
	checkSplitValue(t, left.entries, testLeafEntries(splitKeys("a"), [][]byte{{1}}))
	checkSplitValue(t, right.entries, testLeafEntries(splitKeys("b"), [][]byte{{2}}))
}

func checkTake(t *testing.T, wantTaken, wantPanic bool, take func() bool) {
	t.Helper()
	if wantPanic {
		defer func() {
			if recover() == nil {
				t.Fatal("invalid take did not panic")
			}
		}()
		take()
		return
	}
	if taken := take(); taken != wantTaken {
		t.Fatalf("take returned %v, want %v", taken, wantTaken)
	}
}

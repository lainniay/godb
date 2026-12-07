package execution

import (
	"cmp"
	"container/heap"
	"slices"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

type sortRecord struct {
	record execRecord
	keys   []datum.Value
	seq    int
}

type sortOperator struct {
	input   operator
	orderBy []plan.OrderByItem
	topN    int64
	records []sortRecord
	pos     int
}

func (o *sortOperator) Next() (execRecord, bool, error) {
	if o.input != nil {
		if err := o.load(); err != nil {
			return execRecord{}, false, err
		}
	}

	if o.pos >= len(o.records) {
		return execRecord{}, false, nil
	}

	record := o.records[o.pos].record
	o.pos++
	return record, true, nil
}

func (o *sortOperator) load() error {
	if o.topN > 0 {
		return o.loadTopN()
	}

	input := o.input
	o.input = nil

	var records []sortRecord
	for {
		record, ok, err := input.Next()
		if err != nil {
			_ = input.Close()
			return err
		}
		if !ok {
			break
		}

		keys, err := evalSortKeys(o.orderBy, record.row)
		if err != nil {
			_ = input.Close()
			return err
		}

		records = append(records, sortRecord{
			record: execRecord{
				row:      record.row.Clone(),
				identity: record.identity.clone(),
			},
			keys: keys,
		})
	}

	if err := input.Close(); err != nil {
		return err
	}

	var comparisonErr error
	slices.SortStableFunc(records, func(left, right sortRecord) int {
		order, err := compareSortKeys(o.orderBy, left.keys, right.keys)
		if err != nil && comparisonErr == nil {
			// 标准库的比较回调只能返回顺序，因此排序算子另行保存首次比较错误
			comparisonErr = err
		}
		return order
	})

	if comparisonErr != nil {
		return comparisonErr
	}
	o.records = records
	return nil
}

func (o *sortOperator) loadTopN() error {
	input := o.input
	o.input = nil

	initialCap := 1024
	if o.topN < int64(initialCap) {
		initialCap = int(o.topN)
	}
	h := topNHeap{
		orderBy: o.orderBy,
		items:   make([]sortRecord, 0, initialCap),
	}

	seq := 0
	keyBuf := make([]datum.Value, len(o.orderBy))
	for {
		record, ok, err := input.Next()
		if err != nil {
			_ = input.Close()
			return err
		}
		if !ok {
			break
		}

		if err := evalSortKeysInto(keyBuf, o.orderBy, record.row); err != nil {
			_ = input.Close()
			return err
		}

		candidate := sortRecord{
			keys: keyBuf,
			seq:  seq,
		}
		seq++

		if int64(len(h.items)) < o.topN {
			keys := make([]datum.Value, len(keyBuf))
			copy(keys, keyBuf)
			candidate.keys = keys
			candidate.record = execRecord{
				row:      record.row.Clone(),
				identity: record.identity.clone(),
			}
			heap.Push(&h, candidate)
			if h.err != nil {
				_ = input.Close()
				return h.err
			}
			continue
		}

		order, err := compareSortRecords(o.orderBy, candidate, h.items[0])
		if err != nil {
			_ = input.Close()
			return err
		}
		if order < 0 {
			keys := h.items[0].keys
			copy(keys, keyBuf)
			candidate.keys = keys
			candidate.record = execRecord{
				row:      record.row.Clone(),
				identity: record.identity.clone(),
			}
			h.items[0] = candidate
			heap.Fix(&h, 0)
			if h.err != nil {
				_ = input.Close()
				return h.err
			}
		}
	}

	if err := input.Close(); err != nil {
		return err
	}

	n := len(h.items)
	records := make([]sortRecord, n)
	for i := n - 1; i >= 0; i-- {
		records[i] = heap.Pop(&h).(sortRecord)
	}
	if h.err != nil {
		return h.err
	}
	o.records = records
	return nil
}

type topNHeap struct {
	orderBy []plan.OrderByItem
	items   []sortRecord
	err     error
}

func (h *topNHeap) Len() int {
	return len(h.items)
}

func (h *topNHeap) Less(i, j int) bool {
	// 大顶堆：把最靠后（最差）的记录放在堆顶以便 O(log K) 淘汰
	order, err := compareSortRecords(h.orderBy, h.items[i], h.items[j])
	if err != nil && h.err == nil {
		h.err = err
	}
	return order > 0
}

func (h *topNHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

func (h *topNHeap) Push(x any) {
	h.items = append(h.items, x.(sortRecord))
}

func (h *topNHeap) Pop() any {
	n := len(h.items)
	item := h.items[n-1]
	h.items[n-1] = sortRecord{}
	h.items = h.items[:n-1]
	return item
}

func evalSortKeys(orderBy []plan.OrderByItem, row datum.Row) ([]datum.Value, error) {
	keys := make([]datum.Value, len(orderBy))
	if err := evalSortKeysInto(keys, orderBy, row); err != nil {
		return nil, err
	}
	return keys, nil
}

func evalSortKeysInto(dst []datum.Value, orderBy []plan.OrderByItem, row datum.Row) error {
	for index, item := range orderBy {
		value, err := evalScalar(item.Expr, row)
		if err != nil {
			return err
		}
		dst[index] = value
	}
	return nil
}

func compareSortRecords(orderBy []plan.OrderByItem, left, right sortRecord) (int, error) {
	order, err := compareSortKeys(orderBy, left.keys, right.keys)
	if order != 0 || err != nil {
		return order, err
	}
	return cmp.Compare(left.seq, right.seq), nil
}

func compareSortKeys(orderBy []plan.OrderByItem, left, right []datum.Value) (int, error) {
	for index, item := range orderBy {
		order, err := compareSortKey(left[index], right[index], item.Desc)
		if err != nil {
			return order, err
		}
		if order != 0 {
			return order, nil
		}
	}
	return 0, nil
}

func compareSortKey(left, right datum.Value, desc bool) (int, error) {
	// GoDB 在升序和降序中都把 NULL 放在末尾，因此先处理空值
	switch {
	case left.IsNull() && right.IsNull():
		return 0, nil
	case left.IsNull():
		return 1, nil
	case right.IsNull():
		return -1, nil
	}

	order, err := compareNonNull(left, right)
	if err != nil {
		// 类型编号为排序回调提供确定的顺序，调用方仍会收到原比较错误
		order = cmp.Compare(left.Type, right.Type)
	}

	if desc {
		order = -order
	}
	return order, err
}

func (o *sortOperator) Close() error {
	o.records = nil
	o.pos = 0

	if o.input == nil {
		return nil
	}

	input := o.input
	o.input = nil
	return input.Close()
}

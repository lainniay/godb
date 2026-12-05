package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
)

type indexScanOperator struct {
	store    access.DataAccess
	txn      access.Txn
	tableID  access.TableID
	iterator access.IndexIterator
}

func (o *indexScanOperator) Next() (Record, bool, error) {
	if o.iterator == nil {
		return Record{}, false, nil
	}

	entry, ok, err := o.iterator.Next()
	if err != nil || !ok {
		return Record{}, false, err
	}

	row, found, err := o.store.Get(o.txn, o.tableID, entry.RowKey)
	if err != nil {
		return Record{}, false, err
	}
	if !found {
		// 同一事务中的索引项应指向可见的表记录
		return Record{}, false, dberr.ErrRowNotFound
	}

	return tableRecord(o.tableID, entry.RowKey, row), true, nil
}

func (o *indexScanOperator) Close() error {
	if o.iterator == nil {
		return nil
	}

	iterator := o.iterator
	o.iterator = nil
	return iterator.Close()
}

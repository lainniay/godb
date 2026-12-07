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

func (o *indexScanOperator) Next() (execRecord, bool, error) {
	if o.iterator == nil {
		return execRecord{}, false, nil
	}

	entry, ok, err := o.iterator.Next()
	if err != nil || !ok {
		return execRecord{}, false, err
	}

	row, found, err := o.store.Get(o.txn, o.tableID, entry.RowKey)
	if err != nil {
		return execRecord{}, false, err
	}
	if !found {
		// 同一事务中的索引项应指向可见的表记录
		return execRecord{}, false, dberr.ErrRowNotFound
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

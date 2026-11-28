package mvp

import (
	"errors"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/accesstest"
	"github.com/lainniay/godb/internal/dberr"
)

func TestStoreDataAccess(t *testing.T) {
	accesstest.RunDataAccessSuite(t, func(t *testing.T) access.DataAccess {
		return NewStore()
	})
}

func TestStoreRejectsConcurrentBegin(t *testing.T) {
	store := NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Begin(); !errors.Is(err, dberr.ErrTxnConflict) {
		t.Fatalf("second Begin = %v, want ErrTxnConflict", err)
	}
	if err := store.Rollback(txn); err != nil {
		t.Fatal(err)
	}
}

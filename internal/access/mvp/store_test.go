package mvp

import (
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/accesstest"
)

func TestStoreDataAccess(t *testing.T) {
	accesstest.RunDataAccessSuite(t, func(t *testing.T) access.DataAccess {
		return NewStore()
	})
}

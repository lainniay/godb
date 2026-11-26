package mvp

import (
	"errors"
	"testing"

	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/interpreter/interptest"
)

func TestInterpreterContractSuite(t *testing.T) {
	interptest.RunSuite(t, NewInterpreter())
}

func TestPrintStatementTrees(t *testing.T) {
	interptest.PrintSuiteTrees(t, NewInterpreter())
}

func TestInterpreterUnregisteredSQL(t *testing.T) {
	interp := NewInterpreter()
	if _, err := interp.Compile("SELECT unknown FROM nonexistent", nil); !errors.Is(err, dberr.ErrUnsupportedOp) {
		t.Fatalf("expected ErrUnsupportedOp, got %v", err)
	}
}

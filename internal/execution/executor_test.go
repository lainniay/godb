package execution_test

import (
	"testing"

	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/exectest"
)

func TestExecutionContractSuite(t *testing.T) {
	exectest.RunSuite(t, execution.NewTxnManager, execution.NewExecutor)
}

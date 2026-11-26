package main

import (
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/execution"
	interpmvp "github.com/lainniay/godb/internal/interpreter/mvp"
)

func main() {
	store := accessmvp.NewStore()
	interp := interpmvp.NewInterpreter()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)

	_, _, _ = interp, txnMgr, exec
}

package execution

import (
	"errors"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

func (e *executor) executeDDL(txn TxnContext, ddl plan.DDLPlan) error {
	handle := txn.AccessTxn()

	switch p := ddl.(type) {
	case *plan.CreateTablePlan:
		_, err := e.store.CreateTable(handle, p.Schema)

		if p.IfNotExists && errors.Is(err, dberr.ErrTableAlreadyExists) {
			return nil
		}
		return err

	case *plan.AlterTablePlan:
		_, err := e.store.AlterTable(handle, p.TableID, p.Action)
		return err

	case *plan.DropTablePlan:
		// Interpreter 用零表号表示 DROP TABLE IF EXISTS 的目标不存在
		if p.IfExists && p.TableID == 0 {
			return nil
		}

		err := e.store.DropTable(handle, p.TableID)
		if p.IfExists && errors.Is(err, dberr.ErrTableNotFound) {
			return nil
		}
		return err

	case *plan.CreateIndexPlan:
		_, err := e.store.CreateIndex(handle, p.Index)
		if p.IfNotExists && errors.Is(err, dberr.ErrIndexAlreadyExists) {
			return nil
		}
		return err

	case *plan.DropIndexPlan:
		// Interpreter 用零索引号表示 DROP INDEX IF EXISTS 的目标不存在
		if p.IfExists && p.IndexID == 0 {
			return nil
		}

		err := e.store.DropIndex(handle, p.TableID, p.IndexID)
		if p.IfExists && (errors.Is(err, dberr.ErrIndexNotFound) ||
			errors.Is(err, dberr.ErrTableNotFound)) {
			return nil
		}
		return err

	default:
		return dberr.ErrUnsupportedOp
	}
}

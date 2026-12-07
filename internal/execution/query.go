package execution

import "github.com/lainniay/godb/internal/execution/plan"

func (e *executor) executeQuery(txn TxnContext, query plan.QueryPlan) (*ExecResult, error) {
	ctx := &ExecutionContext{
		Txn:    txn,
		Access: e.store,
	}

	root, err := e.buildOperator(query, ctx)
	if err != nil {
		return nil, err
	}

	result := &ExecResult{
		Schema: query.OutputSchema(),
	}

	for {
		record, ok, err := root.Next()
		if err != nil {
			_ = root.Close()
			return nil, err
		}
		if !ok {
			break
		}

		// 查询结果复制行值，避免算子复用或释放缓冲区时改写结果
		result.Rows = append(result.Rows, record.Row.Clone())
	}

	if err := root.Close(); err != nil {
		return nil, err
	}
	return result, nil
}

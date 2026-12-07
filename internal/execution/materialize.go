package execution

type materializeOperator struct {
	input   operator
	records []execRecord
	pos     int
}

func (o *materializeOperator) Next() (execRecord, bool, error) {
	if o.input != nil {
		if err := o.load(); err != nil {
			return execRecord{}, false, err
		}
	}

	if o.pos >= len(o.records) {
		return execRecord{}, false, nil
	}

	record := o.records[o.pos]
	o.pos++
	return record, true, nil
}

func (o *materializeOperator) load() error {
	input := o.input
	o.input = nil

	var snapshot []execRecord
	for {
		record, ok, err := input.Next()
		if err != nil {
			_ = input.Close()
			return err
		}
		if !ok {
			break
		}

		// 物化算子复制行值和行键，避免子算子复用缓冲区时改写快照
		snapshot = append(snapshot, execRecord{
			row:      record.row.Clone(),
			identity: record.identity.clone(),
		})
	}

	// 物化算子关闭源扫描后才交出快照，使写入不会扰动自身扫描
	if err := input.Close(); err != nil {
		return err
	}
	o.records = snapshot
	return nil
}

func (o *materializeOperator) Close() error {
	o.records = nil
	o.pos = 0

	if o.input == nil {
		return nil
	}

	input := o.input
	o.input = nil
	return input.Close()
}

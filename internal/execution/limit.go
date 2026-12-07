package execution

type limitOperator struct {
	input           Operator
	remainingOffset int64
	remainingLimit  int64
	hasLimit        bool
}

func (o *limitOperator) Next() (Record, bool, error) {
	if o.input == nil || (o.hasLimit && o.remainingLimit <= 0) {
		return Record{}, false, nil
	}

	for o.remainingOffset > 0 {
		_, ok, err := o.input.Next()
		if err != nil || !ok {
			o.hasLimit = true
			o.remainingLimit = 0
			return Record{}, false, err
		}

		o.remainingOffset--
	}

	record, ok, err := o.input.Next()
	if err != nil || !ok {
		o.hasLimit = true
		o.remainingLimit = 0
		return Record{}, false, err
	}

	if o.hasLimit {
		o.remainingLimit--
	}
	return record, true, nil
}

func (o *limitOperator) Close() error {
	if o.input == nil {
		return nil
	}

	input := o.input
	o.input = nil
	return input.Close()
}

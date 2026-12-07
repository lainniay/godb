package execution

type limitOperator struct {
	input           operator
	remainingOffset int64
	remainingLimit  int64
	hasLimit        bool
}

func (o *limitOperator) Next() (execRecord, bool, error) {
	if o.input == nil || (o.hasLimit && o.remainingLimit <= 0) {
		return execRecord{}, false, nil
	}

	for o.remainingOffset > 0 {
		_, ok, err := o.input.Next()
		if err != nil || !ok {
			o.hasLimit = true
			o.remainingLimit = 0
			return execRecord{}, false, err
		}

		o.remainingOffset--
	}

	record, ok, err := o.input.Next()
	if err != nil || !ok {
		o.hasLimit = true
		o.remainingLimit = 0
		return execRecord{}, false, err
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

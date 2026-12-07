package execution

import (
	"encoding/binary"
	"math"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type aggregateState struct {
	count    int64
	sumInt   int64
	sumFloat float64
	extreme  datum.Value
	seen     map[string]struct{}
}

func (s *aggregateState) add(expr plan.AggregateExpr, row datum.Row) error {
	if expr.Func == plan.AggCount && expr.Arg == nil {
		s.count++
		return nil
	}

	value, err := evalScalar(expr.Arg, row)
	if err != nil {
		return err
	}
	if value.IsNull() {
		return nil
	}

	if expr.Distinct {
		if s.seen == nil {
			s.seen = make(map[string]struct{})
		}
		key := encodeAggregateKey(datum.Row{value})
		if _, exists := s.seen[key]; exists {
			return nil
		}
		s.seen[key] = struct{}{}
	}

	switch expr.Func {
	case plan.AggCount:

	case plan.AggSum, plan.AggAvg:
		if expr.Func == plan.AggSum && expr.Type == datum.TypeInt {
			if value.Type != datum.TypeInt {
				return dberr.ErrTypeMismatch
			}
			s.sumInt += value.Int
		} else {
			number, err := numberAsFloat(value)
			if err != nil {
				return err
			}
			s.sumFloat += number
		}

	case plan.AggMin, plan.AggMax:
		if s.count == 0 {
			s.extreme = value
		} else {
			order, err := compareNonNull(value, s.extreme)
			if err != nil {
				return err
			}
			if (expr.Func == plan.AggMin && order < 0) ||
				(expr.Func == plan.AggMax && order > 0) {
				s.extreme = value
			}
		}

	default:
		return dberr.ErrUnsupportedOp
	}

	s.count++
	return nil
}

func (s *aggregateState) result(expr plan.AggregateExpr) datum.Value {
	if expr.Func == plan.AggCount {
		return datum.IntValue(s.count)
	}

	if s.count == 0 {
		return datum.NullValue()
	}

	switch expr.Func {
	case plan.AggSum:
		if expr.Type == datum.TypeInt {
			return datum.IntValue(s.sumInt)
		}
		return datum.FloatValue(s.sumFloat)

	case plan.AggAvg:
		return datum.FloatValue(s.sumFloat / float64(s.count))

	case plan.AggMin, plan.AggMax:
		return s.extreme

	default:
		panic("unsupported aggregate function")
	}
}

func encodeAggregateKey(values datum.Row) string {
	return string(appendEncodedKey(nil, values))
}

func appendEncodedKey(key []byte, values datum.Row) []byte {
	for _, value := range values {
		key = append(key, byte(value.Type))

		switch value.Type {
		case datum.TypeNull:

		case datum.TypeInt:
			key = binary.BigEndian.AppendUint64(key, uint64(value.Int))

		case datum.TypeFloat:
			bits := math.Float64bits(value.Float)
			// 分组键统一浮点零和 NaN 的各自表示，使键相等规则与值比较一致
			if value.Float == 0 {
				bits = 0
			} else if math.IsNaN(value.Float) {
				bits = math.Float64bits(math.NaN())
			}
			key = binary.BigEndian.AppendUint64(key, bits)

		case datum.TypeText:
			// 长度前缀保留复合分组键中的文本列边界
			key = binary.AppendUvarint(key, uint64(len(value.Text)))
			key = append(key, value.Text...)

		case datum.TypeBool:
			if value.Bool {
				key = append(key, 1)
			} else {
				key = append(key, 0)
			}
		}
	}
	return key
}

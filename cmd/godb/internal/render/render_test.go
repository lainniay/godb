package render

import (
	"encoding/csv"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
)

func TestQueryOutputFormats(t *testing.T) {
	result := &execution.ExecResult{
		Schema: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "value",
					Type: datum.TypeInt,
				},
				{
					Name: "value",
					Type: datum.TypeText,
				},
				{
					Name: "ok",
					Type: datum.TypeBool,
				},
				{
					Name: "score",
					Type: datum.TypeFloat,
				},
				{
					Name: "optional",
					Type: datum.TypeNull,
				},
			},
		},
		Rows: []datum.Row{
			{
				datum.IntValue(9007199254740993),
				datum.TextValue("one,\"two\"\nthree"),
				datum.BoolValue(true),
				datum.FloatValue(1.25),
				datum.NullValue(),
			},
		},
	}
	for _, test := range []struct {
		name string
		mode Mode
		want string
	}{
		{
			name: "table",
			mode: ModeTable,
			want: "value             value                 ok    score  optional\n" +
				"-----             -----                 --    -----  --------\n" +
				"9007199254740993  \"one,\\\"two\\\"\\nthree\"  true  1.25   EMPTY\n",
		},
		{
			name: "csv",
			mode: ModeCSV,
			want: "value,value,ok,score,optional\n9007199254740993,\"one,\"\"two\"\"\nthree\",true,1.25,EMPTY\n",
		},
		{
			name: "json",
			mode: ModeJSON,
			want: `{"columns":["value","value","ok","score","optional"],"rows":[[9007199254740993,"one,\"two\"\nthree",true,1.25,null]]}` + "\n",
		},
		{
			name: "line",
			mode: ModeLine,
			want: "value = 9007199254740993\nvalue = \"one,\\\"two\\\"\\nthree\"\nok = true\nscore = 1.25\noptional = EMPTY\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var out strings.Builder
			options := Options{
				Mode:      test.mode,
				Headers:   true,
				NullValue: "EMPTY",
			}
			err := WriteOutcome(&out, options, session.Outcome{
				Kind:   session.OutcomeQuery,
				Result: result,
			})
			if err != nil || out.String() != test.want {
				t.Fatalf("WriteOutcome = (%q, %v), want %q", out.String(), err, test.want)
			}
		})
	}
}

func TestEmptyQueryAndNonQueryOutput(t *testing.T) {
	result := &execution.ExecResult{
		Schema: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "x",
					Type: datum.TypeInt,
				},
			},
		},
	}
	var out strings.Builder
	for _, test := range []struct {
		mode    Mode
		headers bool
		want    string
	}{
		{
			mode:    ModeTable,
			headers: true,
			want:    "x\n-\n",
		},
		{
			mode: ModeTable,
		},
		{
			mode:    ModeCSV,
			headers: true,
			want:    "x\n",
		},
		{
			mode: ModeCSV,
		},
		{
			mode: ModeJSON,
			want: `{"columns":["x"],"rows":[]}` + "\n",
		},
	} {
		out.Reset()
		err := WriteOutcome(&out, Options{
			Mode:    test.mode,
			Headers: test.headers,
		}, session.Outcome{
			Kind:   session.OutcomeQuery,
			Result: result,
		})
		if err != nil || out.String() != test.want {
			t.Fatalf("format %d with headers=%t: got (%q, %v), want %q", test.mode, test.headers, out.String(), err, test.want)
		}
	}
	for _, mode := range []Mode{ModeTable, ModeLine, ModeCSV, ModeJSON} {
		out.Reset()
		options := Options{
			Mode: mode,
		}
		for _, kind := range []session.OutcomeKind{session.OutcomeDDL, session.OutcomeTxnControl, session.OutcomeMutation} {
			err := WriteOutcome(&out, options, session.Outcome{
				Kind: kind,
				Result: &execution.ExecResult{
					RowsAffected: 1,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		want := ""
		if mode == ModeTable || mode == ModeLine {
			want = "1 row affected\n"
		}
		if out.String() != want {
			t.Fatalf("format %d: got %q, want %q", mode, out.String(), want)
		}
	}
}

func TestJSONOutputNonFiniteFloats(t *testing.T) {
	for _, value := range []float64{math.Inf(-1), math.Inf(1), math.NaN()} {
		if got, want := jsonValue(datum.FloatValue(value)), textValue(datum.FloatValue(value), ""); got != want {
			t.Fatalf("jsonValue(%v) = %#v, want %q", value, got, want)
		}
	}
}

func TestSingleColumnCSVPreservesEmptyRecords(t *testing.T) {
	result := &execution.ExecResult{
		Schema: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "value",
					Type: datum.TypeText,
				},
			},
		},
		Rows: []datum.Row{
			{
				datum.TextValue("before"),
			},
			{
				datum.TextValue(""),
			},
			{
				datum.NullValue(),
			},
			{
				datum.TextValue("after"),
			},
		},
	}
	var out strings.Builder
	options := Options{
		Mode:    ModeCSV,
		Headers: true,
	}
	if err := writeCSV(&out, options, result); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(strings.NewReader(out.String())).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, row := range rows {
		got = append(got, row[0])
	}
	if want := []string{"value", "before", "", "", "after"}; !slices.Equal(got, want) {
		t.Fatalf("CSV rows = %q, want %q", got, want)
	}
}

func TestFormatOutputErrors(t *testing.T) {
	failure := errors.New("output unavailable")
	w := failingOutput{
		err: failure,
	}
	result := &execution.ExecResult{
		Schema: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "x",
					Type: datum.TypeInt,
				},
			},
		},
		Rows: []datum.Row{
			{
				datum.IntValue(1),
			},
		},
	}
	for _, mode := range []Mode{ModeTable, ModeCSV, ModeJSON, ModeLine} {
		err := WriteOutcome(w, Options{
			Mode: mode,
		}, session.Outcome{
			Kind:   session.OutcomeQuery,
			Result: result,
		})
		if !errors.Is(err, failure) {
			t.Fatalf("format %d: got %v, want %v", mode, err, failure)
		}
	}
	if err := WritePlan(w, &plan.ValuesPlan{}); !errors.Is(err, failure) {
		t.Fatalf("WritePlan: got %v, want %v", err, failure)
	}
}

type failingOutput struct {
	err error
}

func (w failingOutput) Write([]byte) (int, error) {
	return 0, w.err
}

func TestExplainPlanTree(t *testing.T) {
	stmt := &plan.InsertPlan{
		TableID:       2,
		SchemaVersion: 1,
		Input: &plan.JoinPlan{
			Type: plan.JoinInner,
			Left: &plan.FilterPlan{
				Input: &plan.IndexScanPlan{
					TableID:       1,
					IndexID:       3,
					SchemaVersion: 2,
					Range: access.KeyRange{
						Start: access.InclusiveBound(datum.IntValue(1)),
						End:   access.ExclusiveBound(datum.IntValue(9)),
					},
				},
				Predicate: &plan.BinaryExpr{
					Op: plan.BinaryLt,
					Left: &plan.ColumnRefExpr{
						ColIndex: 0,
					},
					Right: &plan.LiteralExpr{
						Value: datum.IntValue(8),
					},
				},
			},
			Right: &plan.ValuesPlan{},
		},
	}
	var out strings.Builder
	if err := WritePlan(&out, stmt); err != nil {
		t.Fatal(err)
	}
	want := "Insert(tableID=2, schemaVersion=1)\n" +
		"└── Join(type=INNER)\n" +
		"    ├── Filter((col#0 < 8))\n" +
		"    │   └── IndexScan(tableID=1, schemaVersion=2, indexID=3, range=[1, 9))\n" +
		"    └── Values(rows=0)\n"
	if out.String() != want {
		t.Fatalf("plan:\n%s\nwant:\n%s", out.String(), want)
	}
}

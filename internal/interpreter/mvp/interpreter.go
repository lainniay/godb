package mvp

import (
	"strings"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

var (
	_ interpreter.Interpreter = (*Interpreter)(nil)
	_ interpreter.Optimizer   = (*Optimizer)(nil)
)

type StatementBuilder func(catalog access.CatalogView) (plan.Statement, error)

type Interpreter struct {
	builders map[string]StatementBuilder
}

func NewInterpreter() *Interpreter {
	interp := &Interpreter{
		builders: make(map[string]StatementBuilder),
	}
	interp.registerDDL()
	interp.registerDML()
	interp.registerQueries()
	return interp
}

func (i *Interpreter) Register(sql string, builder StatementBuilder) {
	i.builders[normalizeSQL(sql)] = builder
}

func (i *Interpreter) Compile(sql string, catalog access.CatalogView) (plan.Statement, error) {
	builder, ok := i.builders[normalizeSQL(sql)]
	if !ok {
		return nil, dberr.ErrUnsupportedOp
	}
	return builder(catalog)
}

type Optimizer struct {
}

func NewOptimizer() *Optimizer {
	return new(Optimizer)
}

func (*Optimizer) Optimize(plan plan.Plan, catalog access.CatalogView) (plan.Plan, error) {
	return plan, nil
}

func normalizeSQL(sql string) string {
	cleaned := stripSQLComments(sql)
	trimmed := strings.TrimSpace(cleaned)
	trimmed = strings.TrimSuffix(trimmed, ";")
	fields := strings.Fields(trimmed)
	return strings.Join(fields, " ")
}

func stripSQLComments(sql string) string {
	var b strings.Builder
	b.Grow(len(sql))
	inString := false
	for i := 0; i < len(sql); {
		if inString {
			ch := sql[i]
			b.WriteByte(ch)
			if ch == '\'' {
				if i+1 < len(sql) && sql[i+1] == '\'' {
					b.WriteByte(sql[i+1])
					i += 2
					continue
				}
				inString = false
			}
			i++
			continue
		}
		if sql[i] == '\'' {
			inString = true
			b.WriteByte(sql[i])
			i++
			continue
		}
		if sql[i] == '-' && i+1 < len(sql) && sql[i+1] == '-' {
			i += 2
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
			continue
		}
		if sql[i] == '/' && i+1 < len(sql) && sql[i+1] == '*' {
			i += 2
			for i+1 < len(sql) && !(sql[i] == '*' && sql[i+1] == '/') {
				i++
			}
			if i+1 < len(sql) {
				i += 2
			} else {
				i = len(sql)
			}
			b.WriteByte(' ')
			continue
		}
		b.WriteByte(sql[i])
		i++
	}
	return b.String()
}

func requireTable(catalog access.CatalogView, name string) (*access.TableSchema, error) {
	if catalog == nil {
		return nil, dberr.ErrTableNotFound
	}
	return catalog.GetTableByName(name)
}

func findColumn(tbl *access.TableSchema, name string) (int, datum.DataType, error) {
	for i, col := range tbl.Columns {
		if col.Name == name {
			return i, col.Type, nil
		}
	}
	return -1, datum.TypeNull, dberr.ErrColumnNotFound
}

func findIndex(tbl *access.TableSchema, name string) (*access.IndexSchema, error) {
	for i := range tbl.Indexes {
		if tbl.Indexes[i].Name == name {
			return &tbl.Indexes[i], nil
		}
	}
	return nil, dberr.ErrIndexNotFound
}

func tableOutputSchema(tbl *access.TableSchema) plan.OutputSchema {
	cols := make([]plan.OutputColumn, len(tbl.Columns))
	for i, col := range tbl.Columns {
		cols[i] = plan.OutputColumn{
			Name: col.Name,
			Type: col.Type,
		}
	}
	return plan.OutputSchema{
		Columns: cols,
	}
}

package mvp

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

const (
	SQLSelectAll              = "SELECT * FROM students"
	SQLSelectAdults           = "SELECT name, age FROM students WHERE age > 18"
	SQLSelectComplexWhere     = "SELECT name, age + 1 FROM students WHERE (age >= 18 AND score > 80.0) OR NOT (name = 'Bob')"
	SQLSelectArithmeticAndNeg = "SELECT name, -age AS neg_age, (score - 10.0) * 2.0 / 5.0 AS adjusted FROM students WHERE score != 0.0"
	SQLSelectNullAge          = "SELECT name FROM students WHERE age IS NULL"
	SQLSelectNotNullAge       = "SELECT name FROM students WHERE age IS NOT NULL"
	SQLSelectNullEqNull       = "SELECT name FROM students WHERE age = NULL"
	SQLSelectSortLimit        = "SELECT name FROM students ORDER BY score DESC LIMIT 2 OFFSET 1"
	SQLSelectInnerJoin        = "SELECT students.name, courses.title FROM students INNER JOIN courses ON students.id = courses.student_id"
	SQLSelectLeftJoin         = "SELECT students.name, courses.title FROM students LEFT JOIN courses ON students.id = courses.student_id"
	SQLSelectAliasJoin        = "SELECT s.name AS student_name, c.title AS course_title FROM students AS s INNER JOIN courses AS c ON s.id = c.student_id WHERE s.name != 'Bob'"
	SQLSelectGroupByHaving    = "SELECT age, COUNT(*), AVG(score), MAX(score) FROM students GROUP BY age HAVING COUNT(*) > 1"
	SQLSelectAggAll           = "SELECT age, COUNT(*) AS cnt, SUM(score) AS total, AVG(score) AS avg_score, MIN(score) AS min_score, MAX(score) AS max_score FROM students GROUP BY age"
	SQLSelectIndexScanAge     = "SELECT name, age FROM students WHERE age >= 18 AND age <= 25"
)

func (i *Interpreter) registerQueries() {
	i.Register(SQLSelectAll, buildSelectAll)
	i.Register(SQLSelectAdults, buildSelectAdults)
	i.Register(SQLSelectComplexWhere, buildSelectComplexWhere)
	i.Register(SQLSelectArithmeticAndNeg, buildSelectArithmeticAndNeg)
	i.Register(SQLSelectNullAge, buildSelectNullAge)
	i.Register(SQLSelectNotNullAge, buildSelectNotNullAge)
	i.Register(SQLSelectNullEqNull, buildSelectNullEqNull)
	i.Register(SQLSelectSortLimit, buildSelectSortLimit)
	i.Register(SQLSelectInnerJoin, buildSelectInnerJoin)
	i.Register(SQLSelectLeftJoin, buildSelectLeftJoin)
	i.Register(SQLSelectAliasJoin, buildSelectAliasJoin)
	i.Register(SQLSelectGroupByHaving, buildSelectGroupByHaving)
	i.Register(SQLSelectAggAll, buildSelectAggAll)
	i.Register(SQLSelectIndexScanAge, buildSelectIndexScanAge)
}

func buildSelectAll(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}, nil
}

func buildSelectAdults(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	nameIdx, nameType, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	filter := &plan.FilterPlan{
		Input: scan,
		Predicate: &plan.BinaryExpr{
			Op: plan.BinaryGt,
			Left: &plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.IntValue(18),
			},
			Type: datum.TypeBool,
		},
	}
	return &plan.ProjectPlan{
		Input: filter,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
			&plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "name",
					Type: nameType,
				},
				{
					Name: "age",
					Type: ageType,
				},
			},
		},
	}, nil
}

func buildSelectComplexWhere(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	nameIdx, nameType, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}
	scoreIdx, scoreType, err := findColumn(tbl, "score")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	condLeft := &plan.BinaryExpr{
		Op: plan.BinaryAnd,
		Left: &plan.BinaryExpr{
			Op: plan.BinaryGte,
			Left: &plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.IntValue(18),
			},
			Type: datum.TypeBool,
		},
		Right: &plan.BinaryExpr{
			Op: plan.BinaryGt,
			Left: &plan.ColumnRefExpr{
				ColIndex: scoreIdx,
				Type:     scoreType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.FloatValue(80.0),
			},
			Type: datum.TypeBool,
		},
		Type: datum.TypeBool,
	}
	condRight := &plan.UnaryExpr{
		Op: plan.UnaryNot,
		Expr: &plan.BinaryExpr{
			Op: plan.BinaryEq,
			Left: &plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.TextValue("Bob"),
			},
			Type: datum.TypeBool,
		},
		Type: datum.TypeBool,
	}
	filter := &plan.FilterPlan{
		Input: scan,
		Predicate: &plan.BinaryExpr{
			Op:    plan.BinaryOr,
			Left:  condLeft,
			Right: condRight,
			Type:  datum.TypeBool,
		},
	}
	return &plan.ProjectPlan{
		Input: filter,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
			&plan.BinaryExpr{
				Op: plan.BinaryAdd,
				Left: &plan.ColumnRefExpr{
					ColIndex: ageIdx,
					Type:     ageType,
				},
				Right: &plan.LiteralExpr{
					Value: datum.IntValue(1),
				},
				Type: ageType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "name",
					Type: nameType,
				},
				{
					Name: "age + 1",
					Type: ageType,
				},
			},
		},
	}, nil
}

func buildSelectNullAge(catalog access.CatalogView) (plan.Statement, error) {
	return buildSelectAgeNullity(catalog, plan.UnaryIsNull)
}

func buildSelectNotNullAge(catalog access.CatalogView) (plan.Statement, error) {
	return buildSelectAgeNullity(catalog, plan.UnaryIsNotNull)
}

func buildSelectAgeNullity(catalog access.CatalogView, op plan.UnaryOp) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	nameIdx, nameType, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	filter := &plan.FilterPlan{
		Input: scan,
		Predicate: &plan.UnaryExpr{
			Op: op,
			Expr: &plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
			Type: datum.TypeBool,
		},
	}
	return &plan.ProjectPlan{
		Input: filter,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "name",
					Type: nameType,
				},
			},
		},
	}, nil
}

func buildSelectNullEqNull(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	nameIdx, nameType, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	filter := &plan.FilterPlan{
		Input: scan,
		Predicate: &plan.BinaryExpr{
			Op: plan.BinaryEq,
			Left: &plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.NullValue(),
			},
			Type: datum.TypeBool,
		},
	}
	return &plan.ProjectPlan{
		Input: filter,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "name",
					Type: nameType,
				},
			},
		},
	}, nil
}

func buildSelectSortLimit(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	nameIdx, nameType, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	scoreIdx, scoreType, err := findColumn(tbl, "score")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	sortPlan := &plan.SortPlan{
		Input: scan,
		OrderBy: []plan.OrderByItem{
			{
				Expr: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Desc: true,
			},
		},
	}
	proj := &plan.ProjectPlan{
		Input: sortPlan,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "name",
					Type: nameType,
				},
			},
		},
	}
	return &plan.LimitPlan{
		Input:  proj,
		Limit:  2,
		Offset: 1,
	}, nil
}

func buildSelectInnerJoin(catalog access.CatalogView) (plan.Statement, error) {
	return buildSelectJoin(catalog, plan.JoinInner)
}

func buildSelectLeftJoin(catalog access.CatalogView) (plan.Statement, error) {
	return buildSelectJoin(catalog, plan.JoinLeft)
}

func buildSelectJoin(catalog access.CatalogView, joinType plan.JoinType) (plan.Statement, error) {
	students, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	courses, err := requireTable(catalog, "courses")
	if err != nil {
		return nil, err
	}
	sIDIdx, sIDType, err := findColumn(students, "id")
	if err != nil {
		return nil, err
	}
	sNameIdx, sNameType, err := findColumn(students, "name")
	if err != nil {
		return nil, err
	}
	cStudentIDIdx, cStudentIDType, err := findColumn(courses, "student_id")
	if err != nil {
		return nil, err
	}
	cTitleIdx, cTitleType, err := findColumn(courses, "title")
	if err != nil {
		return nil, err
	}

	leftScan := &plan.SeqScanPlan{
		TableID:       students.ID,
		SchemaVersion: students.Version,
		Output:        tableOutputSchema(students),
	}
	rightScan := &plan.SeqScanPlan{
		TableID:       courses.ID,
		SchemaVersion: courses.Version,
		Output:        tableOutputSchema(courses),
	}

	leftLen := len(students.Columns)
	joinCols := make([]plan.OutputColumn, 0, leftLen+len(courses.Columns))
	for _, col := range students.Columns {
		joinCols = append(joinCols, plan.OutputColumn{
			Name: "students." + col.Name,
			Type: col.Type,
		})
	}
	for _, col := range courses.Columns {
		joinCols = append(joinCols, plan.OutputColumn{
			Name: "courses." + col.Name,
			Type: col.Type,
		})
	}

	joinPlan := &plan.JoinPlan{
		Left:  leftScan,
		Right: rightScan,
		Type:  joinType,
		Condition: &plan.BinaryExpr{
			Op: plan.BinaryEq,
			Left: &plan.ColumnRefExpr{
				ColIndex: sIDIdx,
				Type:     sIDType,
			},
			Right: &plan.ColumnRefExpr{
				ColIndex: leftLen + cStudentIDIdx,
				Type:     cStudentIDType,
			},
			Type: datum.TypeBool,
		},
		Output: plan.OutputSchema{
			Columns: joinCols,
		},
	}

	return &plan.ProjectPlan{
		Input: joinPlan,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: sNameIdx,
				Type:     sNameType,
			},
			&plan.ColumnRefExpr{
				ColIndex: leftLen + cTitleIdx,
				Type:     cTitleType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "students.name",
					Type: sNameType,
				},
				{
					Name: "courses.title",
					Type: cTitleType,
				},
			},
		},
	}, nil
}

func buildSelectGroupByHaving(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}
	scoreIdx, scoreType, err := findColumn(tbl, "score")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	agg := &plan.AggregatePlan{
		Input: scan,
		GroupBy: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
		},
		Aggregates: []plan.AggExpr{
			&plan.AggregateExpr{
				Func: plan.AggCount,
				Type: datum.TypeInt,
			},
			&plan.AggregateExpr{
				Func: plan.AggAvg,
				Arg: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Type: datum.TypeFloat,
			},
			&plan.AggregateExpr{
				Func: plan.AggMax,
				Arg: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Type: scoreType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "age",
					Type: ageType,
				},
				{
					Name: "COUNT(*)",
					Type: datum.TypeInt,
				},
				{
					Name: "AVG(score)",
					Type: datum.TypeFloat,
				},
				{
					Name: "MAX(score)",
					Type: scoreType,
				},
			},
		},
	}
	return &plan.FilterPlan{
		Input: agg,
		Predicate: &plan.BinaryExpr{
			Op: plan.BinaryGt,
			Left: &plan.ColumnRefExpr{
				ColIndex: 1,
				Type:     datum.TypeInt,
			},
			Right: &plan.LiteralExpr{
				Value: datum.IntValue(1),
			},
			Type: datum.TypeBool,
		},
	}, nil
}

func buildSelectIndexScanAge(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	idx, err := findIndex(tbl, "idx_students_age")
	if err != nil {
		return nil, err
	}
	nameIdx, nameType, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}

	idxScan := &plan.IndexScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		IndexID:       idx.ID,
		Range: access.KeyRange{
			Start: access.KeyBound{
				Key: []datum.Value{
					datum.IntValue(18),
				},
				Inclusive: true,
			},
			End: access.KeyBound{
				Key: []datum.Value{
					datum.IntValue(25),
				},
				Inclusive: true,
			},
		},
		Output: tableOutputSchema(tbl),
	}
	return &plan.ProjectPlan{
		Input: idxScan,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
			&plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "name",
					Type: nameType,
				},
				{
					Name: "age",
					Type: ageType,
				},
			},
		},
	}, nil
}

func buildSelectArithmeticAndNeg(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	nameIdx, nameType, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}
	scoreIdx, scoreType, err := findColumn(tbl, "score")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	filter := &plan.FilterPlan{
		Input: scan,
		Predicate: &plan.BinaryExpr{
			Op: plan.BinaryNeq,
			Left: &plan.ColumnRefExpr{
				ColIndex: scoreIdx,
				Type:     scoreType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.FloatValue(0.0),
			},
			Type: datum.TypeBool,
		},
	}
	adjusted := &plan.BinaryExpr{
		Op: plan.BinaryDiv,
		Left: &plan.BinaryExpr{
			Op: plan.BinaryMul,
			Left: &plan.BinaryExpr{
				Op: plan.BinarySub,
				Left: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Right: &plan.LiteralExpr{
					Value: datum.FloatValue(10.0),
				},
				Type: scoreType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.FloatValue(2.0),
			},
			Type: scoreType,
		},
		Right: &plan.LiteralExpr{
			Value: datum.FloatValue(5.0),
		},
		Type: scoreType,
	}
	return &plan.ProjectPlan{
		Input: filter,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
			&plan.UnaryExpr{
				Op: plan.UnaryNeg,
				Expr: &plan.ColumnRefExpr{
					ColIndex: ageIdx,
					Type:     ageType,
				},
				Type: ageType,
			},
			adjusted,
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "name",
					Type: nameType,
				},
				{
					Name: "neg_age",
					Type: ageType,
				},
				{
					Name: "adjusted",
					Type: scoreType,
				},
			},
		},
	}, nil
}

func buildSelectAliasJoin(catalog access.CatalogView) (plan.Statement, error) {
	students, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	courses, err := requireTable(catalog, "courses")
	if err != nil {
		return nil, err
	}
	sIDIdx, sIDType, err := findColumn(students, "id")
	if err != nil {
		return nil, err
	}
	sNameIdx, sNameType, err := findColumn(students, "name")
	if err != nil {
		return nil, err
	}
	cStudentIDIdx, cStudentIDType, err := findColumn(courses, "student_id")
	if err != nil {
		return nil, err
	}
	cTitleIdx, cTitleType, err := findColumn(courses, "title")
	if err != nil {
		return nil, err
	}

	leftScan := &plan.SeqScanPlan{
		TableID:       students.ID,
		SchemaVersion: students.Version,
		Output:        tableOutputSchema(students),
	}
	rightScan := &plan.SeqScanPlan{
		TableID:       courses.ID,
		SchemaVersion: courses.Version,
		Output:        tableOutputSchema(courses),
	}

	leftLen := len(students.Columns)
	joinCols := make([]plan.OutputColumn, 0, leftLen+len(courses.Columns))
	for _, col := range students.Columns {
		joinCols = append(joinCols, plan.OutputColumn{
			Name: "s." + col.Name,
			Type: col.Type,
		})
	}
	for _, col := range courses.Columns {
		joinCols = append(joinCols, plan.OutputColumn{
			Name: "c." + col.Name,
			Type: col.Type,
		})
	}

	joinPlan := &plan.JoinPlan{
		Left:  leftScan,
		Right: rightScan,
		Type:  plan.JoinInner,
		Condition: &plan.BinaryExpr{
			Op: plan.BinaryEq,
			Left: &plan.ColumnRefExpr{
				ColIndex: sIDIdx,
				Type:     sIDType,
			},
			Right: &plan.ColumnRefExpr{
				ColIndex: leftLen + cStudentIDIdx,
				Type:     cStudentIDType,
			},
			Type: datum.TypeBool,
		},
		Output: plan.OutputSchema{
			Columns: joinCols,
		},
	}
	filter := &plan.FilterPlan{
		Input: joinPlan,
		Predicate: &plan.BinaryExpr{
			Op: plan.BinaryNeq,
			Left: &plan.ColumnRefExpr{
				ColIndex: sNameIdx,
				Type:     sNameType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.TextValue("Bob"),
			},
			Type: datum.TypeBool,
		},
	}
	return &plan.ProjectPlan{
		Input: filter,
		Exprs: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: sNameIdx,
				Type:     sNameType,
			},
			&plan.ColumnRefExpr{
				ColIndex: leftLen + cTitleIdx,
				Type:     cTitleType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "student_name",
					Type: sNameType,
				},
				{
					Name: "course_title",
					Type: cTitleType,
				},
			},
		},
	}, nil
}

func buildSelectAggAll(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	ageIdx, ageType, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}
	scoreIdx, scoreType, err := findColumn(tbl, "score")
	if err != nil {
		return nil, err
	}

	scan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Output:        tableOutputSchema(tbl),
	}
	return &plan.AggregatePlan{
		Input: scan,
		GroupBy: []plan.ScalarExpr{
			&plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
		},
		Aggregates: []plan.AggExpr{
			&plan.AggregateExpr{
				Func: plan.AggCount,
				Type: datum.TypeInt,
			},
			&plan.AggregateExpr{
				Func: plan.AggSum,
				Arg: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Type: scoreType,
			},
			&plan.AggregateExpr{
				Func: plan.AggAvg,
				Arg: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Type: datum.TypeFloat,
			},
			&plan.AggregateExpr{
				Func: plan.AggMin,
				Arg: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Type: scoreType,
			},
			&plan.AggregateExpr{
				Func: plan.AggMax,
				Arg: &plan.ColumnRefExpr{
					ColIndex: scoreIdx,
					Type:     scoreType,
				},
				Type: scoreType,
			},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{
					Name: "age",
					Type: ageType,
				},
				{
					Name: "cnt",
					Type: datum.TypeInt,
				},
				{
					Name: "total",
					Type: scoreType,
				},
				{
					Name: "avg_score",
					Type: datum.TypeFloat,
				},
				{
					Name: "min_score",
					Type: scoreType,
				},
				{
					Name: "max_score",
					Type: scoreType,
				},
			},
		},
	}, nil
}

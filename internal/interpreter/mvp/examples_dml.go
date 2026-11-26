package mvp

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

const (
	SQLInsertStudents    = "INSERT INTO students VALUES (1, 'Alice', 20, 95.5), (2, 'Bob', 17, 72.0), (3, 'Carol', NULL, 88.0), (4, 'Dave', 20, NULL)"
	SQLInsertPartialCols = "INSERT INTO students (id, name) VALUES (5, 'Eve')"
	SQLInsertCourses     = "INSERT INTO courses VALUES (101, 1, 'Databases'), (102, 1, 'OS'), (103, 2, 'Algorithms')"
	SQLInsertDuplicatePK = "INSERT INTO students VALUES (1, 'Dup', 30, 50.0)"
	SQLInsertSelfSelect  = "INSERT INTO students SELECT id + 100, name, age, score FROM students"
	SQLUpdateAlice       = "UPDATE students SET age = age + 1, score = score + 2.5 WHERE name = 'Alice'"
	SQLUpdateHalloween   = "UPDATE students SET age = age + 10 WHERE age < 25"
	SQLDeleteMinors      = "DELETE FROM students WHERE age < 18"
)

func (i *Interpreter) registerDML() {
	i.Register(SQLInsertStudents, buildInsertStudents)
	i.Register(SQLInsertPartialCols, buildInsertPartialCols)
	i.Register(SQLInsertCourses, buildInsertCourses)
	i.Register(SQLInsertDuplicatePK, buildInsertDuplicatePK)
	i.Register(SQLInsertSelfSelect, buildInsertSelfSelect)
	i.Register(SQLUpdateAlice, buildUpdateAlice)
	i.Register(SQLUpdateHalloween, buildUpdateHalloween)
	i.Register(SQLDeleteMinors, buildDeleteMinors)
}

func buildInsertStudents(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.InsertPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input: &plan.ValuesPlan{
			Output: tableOutputSchema(tbl),
			Rows: [][]plan.ScalarExpr{
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(1),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Alice"),
					},
					&plan.LiteralExpr{
						Value: datum.IntValue(20),
					},
					&plan.LiteralExpr{
						Value: datum.FloatValue(95.5),
					},
				},
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(2),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Bob"),
					},
					&plan.LiteralExpr{
						Value: datum.IntValue(17),
					},
					&plan.LiteralExpr{
						Value: datum.FloatValue(72.0),
					},
				},
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(3),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Carol"),
					},
					&plan.LiteralExpr{
						Value: datum.NullValue(),
					},
					&plan.LiteralExpr{
						Value: datum.FloatValue(88.0),
					},
				},
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(4),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Dave"),
					},
					&plan.LiteralExpr{
						Value: datum.IntValue(20),
					},
					&plan.LiteralExpr{
						Value: datum.NullValue(),
					},
				},
			},
		},
	}, nil
}

func buildInsertPartialCols(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.InsertPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input: &plan.ValuesPlan{
			Output: tableOutputSchema(tbl),
			Rows: [][]plan.ScalarExpr{
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(5),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Eve"),
					},
					&plan.LiteralExpr{
						Value: datum.NullValue(),
					},
					&plan.LiteralExpr{
						Value: datum.NullValue(),
					},
				},
			},
		},
	}, nil
}

func buildInsertCourses(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "courses")
	if err != nil {
		return nil, err
	}
	return &plan.InsertPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input: &plan.ValuesPlan{
			Output: tableOutputSchema(tbl),
			Rows: [][]plan.ScalarExpr{
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(101),
					},
					&plan.LiteralExpr{
						Value: datum.IntValue(1),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Databases"),
					},
				},
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(102),
					},
					&plan.LiteralExpr{
						Value: datum.IntValue(1),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("OS"),
					},
				},
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(103),
					},
					&plan.LiteralExpr{
						Value: datum.IntValue(2),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Algorithms"),
					},
				},
			},
		},
	}, nil
}

func buildInsertDuplicatePK(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.InsertPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input: &plan.ValuesPlan{
			Output: tableOutputSchema(tbl),
			Rows: [][]plan.ScalarExpr{
				{
					&plan.LiteralExpr{
						Value: datum.IntValue(1),
					},
					&plan.LiteralExpr{
						Value: datum.TextValue("Dup"),
					},
					&plan.LiteralExpr{
						Value: datum.IntValue(30),
					},
					&plan.LiteralExpr{
						Value: datum.FloatValue(50.0),
					},
				},
			},
		},
	}, nil
}

func buildInsertSelfSelect(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	idIdx, idType, err := findColumn(tbl, "id")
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
	proj := &plan.ProjectPlan{
		Input: scan,
		Exprs: []plan.ScalarExpr{
			&plan.BinaryExpr{
				Op: plan.BinaryAdd,
				Left: &plan.ColumnRefExpr{
					ColIndex: idIdx,
					Type:     idType,
				},
				Right: &plan.LiteralExpr{
					Value: datum.IntValue(100),
				},
				Type: idType,
			},
			&plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
			&plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
			&plan.ColumnRefExpr{
				ColIndex: scoreIdx,
				Type:     scoreType,
			},
		},
		Output: tableOutputSchema(tbl),
	}
	mat := &plan.MaterializePlan{
		Input: proj,
	}
	return &plan.InsertPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input:         mat,
	}, nil
}

func buildUpdateAlice(catalog access.CatalogView) (plan.Statement, error) {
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
			Op: plan.BinaryEq,
			Left: &plan.ColumnRefExpr{
				ColIndex: nameIdx,
				Type:     nameType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.TextValue("Alice"),
			},
			Type: datum.TypeBool,
		},
	}
	mat := &plan.MaterializePlan{
		Input: filter,
	}
	return &plan.UpdatePlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input:         mat,
		Assignments: []plan.ColumnAssignment{
			{
				ColIndex: ageIdx,
				Expr: &plan.BinaryExpr{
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
			{
				ColIndex: scoreIdx,
				Expr: &plan.BinaryExpr{
					Op: plan.BinaryAdd,
					Left: &plan.ColumnRefExpr{
						ColIndex: scoreIdx,
						Type:     scoreType,
					},
					Right: &plan.LiteralExpr{
						Value: datum.FloatValue(2.5),
					},
					Type: scoreType,
				},
			},
		},
	}, nil
}

func buildUpdateHalloween(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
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
			Op: plan.BinaryLt,
			Left: &plan.ColumnRefExpr{
				ColIndex: ageIdx,
				Type:     ageType,
			},
			Right: &plan.LiteralExpr{
				Value: datum.IntValue(25),
			},
			Type: datum.TypeBool,
		},
	}
	mat := &plan.MaterializePlan{
		Input: filter,
	}
	return &plan.UpdatePlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input:         mat,
		Assignments: []plan.ColumnAssignment{
			{
				ColIndex: ageIdx,
				Expr: &plan.BinaryExpr{
					Op: plan.BinaryAdd,
					Left: &plan.ColumnRefExpr{
						ColIndex: ageIdx,
						Type:     ageType,
					},
					Right: &plan.LiteralExpr{
						Value: datum.IntValue(10),
					},
					Type: ageType,
				},
			},
		},
	}, nil
}

func buildDeleteMinors(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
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
			Op: plan.BinaryLt,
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
	mat := &plan.MaterializePlan{
		Input: filter,
	}
	return &plan.DeletePlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input:         mat,
	}, nil
}

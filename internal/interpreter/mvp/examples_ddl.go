package mvp

import (
	"errors"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

const (
	SQLBegin                      = "BEGIN"
	SQLCommit                     = "COMMIT"
	SQLRollback                   = "ROLLBACK"
	SQLCreateStudents             = "CREATE TABLE students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT)"
	SQLCreateStudentsIfNotExists  = "CREATE TABLE IF NOT EXISTS students (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, score FLOAT)"
	SQLCreateCourses              = "CREATE TABLE courses (id INT PRIMARY KEY, student_id INT NOT NULL, title TEXT NOT NULL)"
	SQLCreateUsers                = "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, active BOOL NOT NULL DEFAULT TRUE)"
	SQLAlterAddGrade              = "ALTER TABLE students ADD COLUMN grade TEXT"
	SQLAlterAddActiveDefault      = "ALTER TABLE students ADD COLUMN active BOOL NOT NULL DEFAULT TRUE"
	SQLAlterRenameGradeToLevel    = "ALTER TABLE students RENAME COLUMN grade TO level"
	SQLAlterDropLevel             = "ALTER TABLE students DROP COLUMN level"
	SQLAlterRenameStudentsToPupil = "ALTER TABLE students RENAME TO pupils"
	SQLDropStudents               = "DROP TABLE students"
	SQLDropStudentsIfExists       = "DROP TABLE IF EXISTS students"
	SQLCreateIndexAge             = "CREATE INDEX idx_students_age ON students (age)"
	SQLCreateUniqueIndexName      = "CREATE UNIQUE INDEX idx_students_name ON students (name)"
	SQLDropIndexAgeIfExists       = "DROP INDEX IF EXISTS idx_students_age"
)

func (i *Interpreter) registerDDL() {
	i.Register(SQLBegin, buildBegin)
	i.Register(SQLCommit, buildCommit)
	i.Register(SQLRollback, buildRollback)
	i.Register(SQLCreateStudents, buildCreateStudents)
	i.Register(SQLCreateStudentsIfNotExists, buildCreateStudentsIfNotExists)
	i.Register(SQLCreateCourses, buildCreateCourses)
	i.Register(SQLCreateUsers, buildCreateUsers)
	i.Register(SQLAlterAddGrade, buildAlterAddGrade)
	i.Register(SQLAlterAddActiveDefault, buildAlterAddActiveDefault)
	i.Register(SQLAlterRenameGradeToLevel, buildAlterRenameGradeToLevel)
	i.Register(SQLAlterDropLevel, buildAlterDropLevel)
	i.Register(SQLAlterRenameStudentsToPupil, buildAlterRenameStudentsToPupil)
	i.Register(SQLDropStudents, buildDropStudents)
	i.Register(SQLDropStudentsIfExists, buildDropStudentsIfExists)
	i.Register(SQLCreateIndexAge, buildCreateIndexAge)
	i.Register(SQLCreateUniqueIndexName, buildCreateUniqueIndexName)
	i.Register(SQLDropIndexAgeIfExists, buildDropIndexAgeIfExists)
}

func buildBegin(catalog access.CatalogView) (plan.Statement, error) {
	return plan.TransactionControl{
		Action: plan.TxnBegin,
	}, nil
}

func buildCommit(catalog access.CatalogView) (plan.Statement, error) {
	return plan.TransactionControl{
		Action: plan.TxnCommit,
	}, nil
}

func buildRollback(catalog access.CatalogView) (plan.Statement, error) {
	return plan.TransactionControl{
		Action: plan.TxnRollback,
	}, nil
}

func studentsTableSchema() *access.TableSchema {
	return &access.TableSchema{
		Name: "students",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
				NotNull:    true,
				Unique:     true,
			},
			{
				Name:    "name",
				Type:    datum.TypeText,
				NotNull: true,
			},
			{
				Name: "age",
				Type: datum.TypeInt,
			},
			{
				Name: "score",
				Type: datum.TypeFloat,
			},
		},
	}
}

func buildCreateStudents(catalog access.CatalogView) (plan.Statement, error) {
	return &plan.CreateTablePlan{
		Schema: studentsTableSchema(),
	}, nil
}

func buildCreateStudentsIfNotExists(catalog access.CatalogView) (plan.Statement, error) {
	return &plan.CreateTablePlan{
		Schema:      studentsTableSchema(),
		IfNotExists: true,
	}, nil
}

func buildCreateCourses(catalog access.CatalogView) (plan.Statement, error) {
	return &plan.CreateTablePlan{
		Schema: &access.TableSchema{
			Name: "courses",
			Columns: []access.ColumnSchema{
				{
					Name:       "id",
					Type:       datum.TypeInt,
					PrimaryKey: true,
					NotNull:    true,
					Unique:     true,
				},
				{
					Name:    "student_id",
					Type:    datum.TypeInt,
					NotNull: true,
				},
				{
					Name:    "title",
					Type:    datum.TypeText,
					NotNull: true,
				},
			},
		},
	}, nil
}

func buildCreateUsers(catalog access.CatalogView) (plan.Statement, error) {
	defTrue := datum.BoolValue(true)
	return &plan.CreateTablePlan{
		Schema: &access.TableSchema{
			Name: "users",
			Columns: []access.ColumnSchema{
				{
					Name:       "id",
					Type:       datum.TypeInt,
					PrimaryKey: true,
					NotNull:    true,
					Unique:     true,
				},
				{
					Name:   "email",
					Type:   datum.TypeText,
					Unique: true,
				},
				{
					Name:    "active",
					Type:    datum.TypeBool,
					NotNull: true,
					Default: &defTrue,
				},
			},
		},
	}, nil
}

func buildAlterAddGrade(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.AlterTablePlan{
		TableID: tbl.ID,
		Action: access.AlterAction{
			Kind: access.AlterAddColumn,
			Column: &access.ColumnSchema{
				Name: "grade",
				Type: datum.TypeText,
			},
		},
	}, nil
}

func buildAlterAddActiveDefault(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	defTrue := datum.BoolValue(true)
	return &plan.AlterTablePlan{
		TableID: tbl.ID,
		Action: access.AlterAction{
			Kind: access.AlterAddColumn,
			Column: &access.ColumnSchema{
				Name:    "active",
				Type:    datum.TypeBool,
				NotNull: true,
				Default: &defTrue,
			},
		},
	}, nil
}

func buildAlterRenameGradeToLevel(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.AlterTablePlan{
		TableID: tbl.ID,
		Action: access.AlterAction{
			Kind:       access.AlterRenameColumn,
			ColumnName: "grade",
			NewName:    "level",
		},
	}, nil
}

func buildAlterDropLevel(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.AlterTablePlan{
		TableID: tbl.ID,
		Action: access.AlterAction{
			Kind:       access.AlterDropColumn,
			ColumnName: "level",
		},
	}, nil
}

func buildAlterRenameStudentsToPupil(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.AlterTablePlan{
		TableID: tbl.ID,
		Action: access.AlterAction{
			Kind:    access.AlterRenameTable,
			NewName: "pupils",
		},
	}, nil
}

func buildDropStudents(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	return &plan.DropTablePlan{
		TableID: tbl.ID,
	}, nil
}

func buildDropStudentsIfExists(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		if errors.Is(err, dberr.ErrTableNotFound) {
			return &plan.DropTablePlan{
				IfExists: true,
			}, nil
		}
		return nil, err
	}
	return &plan.DropTablePlan{
		TableID:  tbl.ID,
		IfExists: true,
	}, nil
}

func buildCreateIndexAge(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	ageIdx, _, err := findColumn(tbl, "age")
	if err != nil {
		return nil, err
	}
	return &plan.CreateIndexPlan{
		Index: &access.IndexSchema{
			TableID: tbl.ID,
			Name:    "idx_students_age",
			ColumnIDs: []access.ColumnID{
				tbl.Columns[ageIdx].ID,
			},
			Capabilities: access.IndexCapabilities{
				EqualityLookup: true,
				RangeScan:      true,
				OrderedScan:    true,
			},
		},
	}, nil
}

func buildCreateUniqueIndexName(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		return nil, err
	}
	nameIdx, _, err := findColumn(tbl, "name")
	if err != nil {
		return nil, err
	}
	return &plan.CreateIndexPlan{
		Index: &access.IndexSchema{
			TableID: tbl.ID,
			Name:    "idx_students_name",
			ColumnIDs: []access.ColumnID{
				tbl.Columns[nameIdx].ID,
			},
			Capabilities: access.IndexCapabilities{
				EqualityLookup: true,
				RangeScan:      true,
				OrderedScan:    true,
				Unique:         true,
			},
		},
	}, nil
}

func buildDropIndexAgeIfExists(catalog access.CatalogView) (plan.Statement, error) {
	tbl, err := requireTable(catalog, "students")
	if err != nil {
		if errors.Is(err, dberr.ErrTableNotFound) {
			return &plan.DropIndexPlan{
				IfExists: true,
			}, nil
		}
		return nil, err
	}
	idx, err := findIndex(tbl, "idx_students_age")
	if err != nil {
		if errors.Is(err, dberr.ErrIndexNotFound) {
			return &plan.DropIndexPlan{
				TableID:  tbl.ID,
				IfExists: true,
			}, nil
		}
		return nil, err
	}
	return &plan.DropIndexPlan{
		TableID:  tbl.ID,
		IndexID:  idx.ID,
		IfExists: true,
	}, nil
}

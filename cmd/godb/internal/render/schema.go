package render

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
)

// WriteSchema 将表结构与二级索引格式化为 SQL DDL 定义
func WriteSchema(w io.Writer, table *access.TableSchema) error {
	var schema strings.Builder
	tableName := quotedSQLName(table.Name)
	fmt.Fprintf(&schema, "CREATE TABLE %s (\n", tableName)
	columnNames := make(map[access.ColumnID]string, len(table.Columns))
	var primary []string
	for i, col := range table.Columns {
		name := quotedSQLName(col.Name)
		columnNames[col.ID] = name
		fmt.Fprintf(&schema, "  %s %s", name, col.Type)
		if col.PrimaryKey {
			primary = append(primary, name)
		} else if col.Unique {
			schema.WriteString(" UNIQUE")
		}
		if col.NotNull {
			schema.WriteString(" NOT NULL")
		}
		if col.Default != nil {
			fmt.Fprintf(&schema, " DEFAULT %s", sqlLiteral(*col.Default))
		}
		if i+1 < len(table.Columns) {
			schema.WriteString(",\n")
		}
	}
	if len(primary) > 0 {
		fmt.Fprintf(&schema, ",\n  PRIMARY KEY (%s)", strings.Join(primary, ", "))
	}
	schema.WriteString("\n);\n")
	suppressedUnique := make(map[access.ColumnID]bool)
	for _, index := range table.Indexes {
		if index.Primary {
			continue
		}
		names := make([]string, len(index.ColumnIDs))
		for i, id := range index.ColumnIDs {
			names[i] = columnNames[id]
		}
		if index.Capabilities.Unique && len(index.ColumnIDs) == 1 {
			id := index.ColumnIDs[0]
			col := table.Columns[slices.IndexFunc(table.Columns, func(col access.ColumnSchema) bool {
				return col.ID == id
			})]
			if col.Unique && !col.PrimaryKey && !suppressedUnique[id] && strings.HasPrefix(index.Name, "uq_") {
				suppressedUnique[id] = true
				continue
			}
		}
		schema.WriteString("CREATE ")
		if index.Capabilities.Unique {
			schema.WriteString("UNIQUE ")
		}
		fmt.Fprintf(&schema, "INDEX %s ON %s (%s);\n", quotedSQLName(index.Name), tableName, strings.Join(names, ", "))
	}
	_, err := io.WriteString(w, schema.String())
	return err
}

func quotedSQLName(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func sqlLiteral(v datum.Value) string {
	switch v.Type {
	case datum.TypeText:
		return "'" + strings.ReplaceAll(v.Text, "'", "''") + "'"
	case datum.TypeBool:
		if v.Bool {
			return "TRUE"
		}
		return "FALSE"
	default:
		return textValue(v, "NULL")
	}
}

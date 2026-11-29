package render

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"text/tabwriter"
	"unicode"
	"unicode/utf8"

	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution"
)

// Mode 标识查询与变更结果的输出格式
type Mode uint8

const (
	ModeTable Mode = iota + 1
	ModeCSV
	ModeJSON
	ModeLine
)

// Options 控制结果集的输出格式、表头显示与 NULL 文本表示
type Options struct {
	Mode      Mode
	Headers   bool
	NullValue string
}

// ParseMode 在命令与参数边界将文本解析为强类型输出模式
func ParseMode(value string) (Mode, error) {
	switch strings.ToLower(value) {
	case "table":
		return ModeTable, nil
	case "csv":
		return ModeCSV, nil
	case "json":
		return ModeJSON, nil
	case "line":
		return ModeLine, nil
	default:
		return 0, fmt.Errorf("invalid output mode %q (want table, csv, json, or line)", value)
	}
}

// WriteOutcome 按语句结果类别与输出格式写入结果
func WriteOutcome(w io.Writer, options Options, outcome session.Outcome) error {
	switch outcome.Kind {
	case session.OutcomeQuery:
		switch options.Mode {
		case ModeTable:
			return writeTable(w, options, outcome.Result)
		case ModeCSV:
			return writeCSV(w, options, outcome.Result)
		case ModeJSON:
			return writeJSON(w, outcome.Result)
		case ModeLine:
			return writeLines(w, options, outcome.Result)
		default:
			panic("invalid output mode")
		}
	case session.OutcomeMutation:
		switch options.Mode {
		case ModeTable, ModeLine:
			label := "rows"
			if outcome.Result.RowsAffected == 1 {
				label = "row"
			}
			_, err := fmt.Fprintf(w, "%d %s affected\n", outcome.Result.RowsAffected, label)
			return err
		case ModeCSV, ModeJSON:
			return nil
		default:
			panic("invalid output mode")
		}
	case session.OutcomeDDL, session.OutcomeTxnControl:
		return nil
	default:
		panic("invalid statement outcome")
	}
}

func writeTable(w io.Writer, options Options, result *execution.ExecResult) error {
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	cols := result.Schema.Columns
	cells := make([]string, len(cols))
	if options.Headers {
		for i, col := range cols {
			cells[i] = displayCell(col.Name)
		}
		if _, err := fmt.Fprintln(table, strings.Join(cells, "\t")); err != nil {
			return err
		}
		for i, name := range cells {
			cells[i] = strings.Repeat("-", max(1, utf8.RuneCountInString(name)))
		}
		if _, err := fmt.Fprintln(table, strings.Join(cells, "\t")); err != nil {
			return err
		}
	}
	for _, row := range result.Rows {
		for i, value := range row {
			cells[i] = displayCell(textValue(value, options.NullValue))
		}
		if _, err := fmt.Fprintln(table, strings.Join(cells, "\t")); err != nil {
			return err
		}
	}
	return table.Flush()
}

func writeCSV(w io.Writer, options Options, result *execution.ExecResult) error {
	writer := csv.NewWriter(w)
	writeRecord := func(record []string) error {
		if len(record) == 1 && record[0] == "" {
			// 部分 CSV 解析器会跳过空行，单列空串显式写成引号空字段
			writer.Flush()
			if err := writer.Error(); err != nil {
				return err
			}
			_, err := io.WriteString(w, "\"\"\n")
			return err
		}
		return writer.Write(record)
	}
	record := make([]string, len(result.Schema.Columns))
	if options.Headers {
		for i, col := range result.Schema.Columns {
			record[i] = col.Name
		}
		if err := writeRecord(record); err != nil {
			return err
		}
	}
	for _, row := range result.Rows {
		for i, value := range row {
			record[i] = textValue(value, options.NullValue)
		}
		if err := writeRecord(record); err != nil {
			return err
		}
	}
	writer.Flush()
	return writer.Error()
}

func writeJSON(w io.Writer, result *execution.ExecResult) error {
	data := struct {
		Columns []string `json:"columns"`
		Rows    [][]any  `json:"rows"`
	}{
		Columns: make([]string, len(result.Schema.Columns)),
		Rows:    make([][]any, len(result.Rows)),
	}
	for i, col := range result.Schema.Columns {
		data.Columns[i] = col.Name
	}
	for i, row := range result.Rows {
		cells := make([]any, len(row))
		for j, value := range row {
			cells[j] = jsonValue(value)
		}
		data.Rows[i] = cells
	}
	return json.NewEncoder(w).Encode(data)
}

func writeLines(w io.Writer, options Options, result *execution.ExecResult) error {
	labels := make([]string, len(result.Schema.Columns))
	for i, col := range result.Schema.Columns {
		labels[i] = displayCell(col.Name)
	}
	for i, row := range result.Rows {
		if i > 0 {
			if _, err := fmt.Fprintln(w); err != nil {
				return err
			}
		}
		for j, value := range row {
			if _, err := fmt.Fprintf(w, "%s = %s\n", labels[j], displayCell(textValue(value, options.NullValue))); err != nil {
				return err
			}
		}
	}
	return nil
}

func displayCell(cell string) string {
	if strings.IndexFunc(cell, unicode.IsControl) >= 0 {
		return strconv.Quote(cell)
	}
	return cell
}

func textValue(value datum.Value, nullValue string) string {
	switch value.Type {
	case datum.TypeNull:
		return nullValue
	case datum.TypeInt:
		return strconv.FormatInt(value.Int, 10)
	case datum.TypeFloat:
		return strconv.FormatFloat(value.Float, 'g', -1, 64)
	case datum.TypeText:
		return value.Text
	case datum.TypeBool:
		return strconv.FormatBool(value.Bool)
	default:
		panic("invalid value type")
	}
}

func jsonValue(value datum.Value) any {
	switch value.Type {
	case datum.TypeNull:
		return nil
	case datum.TypeInt:
		return value.Int
	case datum.TypeFloat:
		if math.IsNaN(value.Float) || math.IsInf(value.Float, 0) {
			return textValue(value, "")
		}
		return value.Float
	case datum.TypeText:
		return value.Text
	case datum.TypeBool:
		return value.Bool
	default:
		panic("invalid value type")
	}
}

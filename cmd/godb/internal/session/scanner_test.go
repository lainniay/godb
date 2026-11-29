package session

import (
	"reflect"
	"testing"
)

func TestSQLScannerPreservesStatementText(t *testing.T) {
	var scanner SQLScanner
	var statements []string
	visit := func(statement string) error {
		statements = append(statements, statement)
		return nil
	}
	lines := []struct {
		line    string
		pending bool
	}{
		{
			line: "-- ignore this ;\n",
		},
		{
			line:    "/* continues ;\n",
			pending: true,
		},
		{
			line:    "*/ SELECT 'now;\n",
			pending: true,
		},
		{
			line: "later ''quoted''', \"a\"\";b\"; -- ;\n",
		},
		{
			line:    "; SELECT /* in;side */ 2",
			pending: true,
		},
	}
	for _, row := range lines {
		if err := scanner.Feed(row.line, visit); err != nil {
			t.Fatal(err)
		}
		if scanner.Pending() != row.pending {
			t.Fatalf("after %q, pending = %v", row.line, scanner.Pending())
		}
	}
	if err := scanner.Finish(visit); err != nil {
		t.Fatal(err)
	}
	expected := []string{
		"/* continues ;\n*/ SELECT 'now;\nlater ''quoted''', \"a\"\";b\";",
		"SELECT /* in;side */ 2",
	}
	if !reflect.DeepEqual(statements, expected) {
		t.Fatalf("statements = %#v", statements)
	}
}

func TestSQLScannerEndOfInput(t *testing.T) {
	for _, input := range []string{
		"SELECT 'missing",
		"SELECT \"missing",
		"/* missing",
	} {
		var scanner SQLScanner
		visit := func(statement string) error {
			t.Fatalf("incomplete input executed: %q", statement)
			return nil
		}
		if err := scanner.Feed(input, visit); err != nil {
			t.Fatal(err)
		}
		if err := scanner.Finish(visit); err == nil {
			t.Errorf("unterminated input accepted: %q", input)
		}
	}
}

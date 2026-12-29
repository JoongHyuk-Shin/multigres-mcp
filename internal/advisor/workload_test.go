package advisor

import (
	"strings"
	"testing"
)

func TestAQueryThatCrashesTheParserIsSkippedAndTheRestIsKept(t *testing.T) {
	crashes := []string{
		`SELECT id FROM orders WHERE note COLLATE "C" IS NULL`,
		"SELECT id FROM orders WHERE doc IS NOT JSON IS NULL",
	}
	reads := "SELECT id FROM orders WHERE customer_id = $1"
	analysis := &Analysis{}
	parsed := parseWorkload([]Query{{Text: crashes[0]}, {Text: crashes[1]}, {Text: reads}}, analysis)
	if len(parsed) != 1 || parsed[0].Text != reads {
		t.Fatalf("kept %d queries, want only %q", len(parsed), reads)
	}
	if len(analysis.Skipped) != len(crashes) {
		t.Fatalf("skipped %+v, want the %d queries that crash the parser", analysis.Skipped, len(crashes))
	}
	for i, skipped := range analysis.Skipped {
		if skipped.Query.Text != crashes[i] || !strings.Contains(skipped.Reason, `(name COLLATE "C") IS NULL`) {
			t.Errorf("skipped %q: %s", skipped.Query.Text, skipped.Reason)
		}
	}
}

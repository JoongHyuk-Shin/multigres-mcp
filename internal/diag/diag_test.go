package diag

import "testing"

func TestActivityVerdictCountsHiddenSessionsAsIdleInTransaction(t *testing.T) {
	for _, c := range []struct {
		total, idle, hidden int64
		want                string
	}{
		{17, 2, 0, "healthy (postgres-mcp thresholds: 500 connections, 100 idle in transaction)"},
		{17, 0, 16, "healthy (postgres-mcp thresholds: 500 connections, 100 idle in transaction, met even if the 16 sessions hidden from this role are idle in transaction)"},
		{300, 90, 10, "healthy (postgres-mcp thresholds: 500 connections, 100 idle in transaction, met even if the 10 sessions hidden from this role are idle in transaction)"},
		{300, 90, 11, "unknown (the 11 sessions hidden from this role could take the connections idle in transaction over 100, the postgres-mcp threshold)"},
		{300, 0, 101, "unknown (the 101 sessions hidden from this role could take the connections idle in transaction over 100, the postgres-mcp threshold)"},
		{300, 101, 50, "warning (more than 100 connections idle in transaction, postgres-mcp threshold)"},
		{501, 0, 0, "warning (more than 500 connections, postgres-mcp threshold)"},
		{600, 0, 200, "warning (more than 500 connections, postgres-mcp threshold)"},
	} {
		if got := activityVerdict(c.total, c.idle, c.hidden); got != c.want {
			t.Errorf("%d connections, %d idle in transaction, %d hidden: verdict %q, want %q", c.total, c.idle, c.hidden, got, c.want)
		}
	}
}

func TestSequenceVerdictDoesNotCallHiddenSequencesHealthy(t *testing.T) {
	for _, c := range []struct {
		above, hidden int
		want          string
	}{
		{0, 0, "healthy (postgres-mcp threshold 90%)"},
		{1, 0, "warning (1 sequences above 90% of the values from their start to their limit, postgres-mcp threshold)"},
		{2, 3, "warning (2 sequences above 90% of the values from their start to their limit, postgres-mcp threshold)"},
		{0, 1, "unknown (this role is shown neither a last nor a next value of 1 sequences, so this check cannot rule out the postgres-mcp threshold of 90%)"},
		{0, 4, "unknown (this role is shown neither a last nor a next value of 4 sequences, so this check cannot rule out the postgres-mcp threshold of 90%)"},
	} {
		if got := sequenceVerdict(c.above, c.hidden); got != c.want {
			t.Errorf("%d sequences above the threshold, %d hidden: verdict %q, want %q", c.above, c.hidden, got, c.want)
		}
	}
}

func TestSequenceCountsCountEachSequenceOnce(t *testing.T) {
	row := func(schema, name string, readable bool, used any) map[string]any {
		return map[string]any{"sequence_schema": schema, "sequence": name, "readable": readable, "fraction_used": used}
	}
	rows := []map[string]any{
		row("s", "parted", true, 0.95),
		row("s", "parted", true, 0.95),
		row("t", "parted", true, 0.91),
		row("s", "shared", true, 0.5),
		row("s", "shared", true, 0.95),
		row("s", "edge", true, 0.9),
		row("s", "low", true, 0.5),
		row("s", "unused", true, nil),
		row("s", "kept", false, nil),
		row("s", "kept", false, nil),
	}
	above, hidden, total := sequenceCounts(rows)
	if above != 3 || hidden != 1 || total != 7 {
		t.Errorf("sequence counts: %d above 90%%, %d hidden, %d in all; want 3 above (s.parted, t.parted, s.shared), 1 hidden (s.kept) and 7 in all, each sequence counted once by schema and name whatever the number of its rows", above, hidden, total)
	}
}

func TestIndexVerdictCountsTheIndexesLeftOutOfTheBloatEstimate(t *testing.T) {
	for _, c := range []struct {
		found          bool
		leftOut, large int64
		want           string
	}{
		{false, 0, 0, "healthy (postgres-mcp thresholds)"},
		{false, 3, 0, "healthy (postgres-mcp thresholds, met even if the 3 btree indexes left out of the bloat estimate were in it, as none is larger than 100MB by its page count in pg_class)"},
		{false, 3, 1, "unknown (this check cannot rule out the postgres-mcp threshold of 100MB wasted for the 1 btree indexes left out of the bloat estimate that are larger than 100MB by their page count in pg_class)"},
		{false, 3, 3, "unknown (this check cannot rule out the postgres-mcp threshold of 100MB wasted for the 3 btree indexes left out of the bloat estimate that are larger than 100MB by their page count in pg_class)"},
		{true, 3, 1, "warning (postgres-mcp thresholds)"},
		{true, 0, 0, "warning (postgres-mcp thresholds)"},
	} {
		if got := indexVerdict(c.found, c.leftOut, c.large); got != c.want {
			t.Errorf("found %v, %d left out, %d of them larger than 100MB by page count: verdict %q, want %q", c.found, c.leftOut, c.large, got, c.want)
		}
	}
}

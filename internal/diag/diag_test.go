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

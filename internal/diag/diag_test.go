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

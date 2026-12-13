package diag

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/JoongHyuk-Shin/multigres-mcp/internal/db"
)

type Sink interface {
	Line(format string, args ...any) bool
	JSON(label string, value any) bool
}

type Callbacks struct {
	SlowQueries  func(ctx context.Context, tx *db.Tx, sink Sink) error
	Log          func(ctx context.Context, sink Sink) error
	Describe     func(error) string
	CheckTimeout time.Duration
}

type check struct {
	name string
	run  func(ctx context.Context, tx *db.Tx, sink Sink, cb Callbacks) error
}

var checks = []check{
	{"bloat", bloat},
	{"vacuum", vacuum},
	{"locks", locks},
	{"activity", activity},
	{"waits", waits},
	{"slow_queries", func(ctx context.Context, tx *db.Tx, sink Sink, cb Callbacks) error {
		return cb.SlowQueries(ctx, tx, sink)
	}},
	{"missing_indexes", missingIndexes},
	{"cache", cache},
	{"log", func(ctx context.Context, _ *db.Tx, sink Sink, cb Callbacks) error { return cb.Log(ctx, sink) }},
	{"index_health", indexHealth},
	{"sequences", sequences},
	{"replication", replication},
	{"constraints", constraints},
}

func Names() []string {
	names := make([]string, len(checks))
	for i, c := range checks {
		names[i] = c.name
	}
	return names
}

func Validate(selected []string) error {
	for _, name := range selected {
		if !isCheck(name) {
			return fmt.Errorf("unknown check %q; checks: %s", name, strings.Join(Names(), ", "))
		}
	}
	return nil
}

func Run(ctx context.Context, tx *db.Tx, selected []string, sink Sink, cb Callbacks) error {
	want := map[string]bool{}
	for _, name := range selected {
		want[name] = true
	}
	var filtered, hidden, sessions int64
	if err := tx.QueryRow(ctx, sessionCountsQuery, db.ApplicationName).Scan(&filtered, &hidden, &sessions); err != nil {
		return err
	}
	sink.Line("sessions of this server left out of activity, lock and wait checks: %d", filtered)
	if hidden > 0 {
		sink.Line("sessions hidden from this role: %d of %d; Postgres shows the state, query and wait of a session only to superusers, roles with the privileges of pg_read_all_stats and roles with the privileges of the session's role, so the activity check does not count these as idle in transaction or list them, the wait check does not count them, the lock check shows their queries as <insufficient privilege> and their state, wait and times as null, and the vacuums in progress show their table, phase and block counts as null", hidden, sessions)
	}
	for i, c := range checks {
		if len(want) > 0 && !want[c.name] {
			continue
		}
		if !sink.Line("") || !sink.Line("%d. %s", i+1, c.name) {
			return nil
		}
		checkCtx, cancel := context.WithTimeout(ctx, cb.CheckTimeout)
		err := tx.Try(checkCtx, func() error { return c.run(checkCtx, tx, sink, cb) })
		cancel()
		if err != nil {
			sink.Line("could not check: %s", cb.Describe(err))
		}
	}
	return nil
}

func Count(selected []string) int {
	if len(selected) == 0 {
		return len(checks)
	}
	return len(selected)
}

func isCheck(name string) bool {
	for _, c := range checks {
		if c.name == name {
			return true
		}
	}
	return false
}

func rowsOf(ctx context.Context, tx *db.Tx, query db.Query, args ...any) ([]map[string]any, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToMap)
}

func show(ctx context.Context, tx *db.Tx, sink Sink, label string, query db.Query, args ...any) ([]map[string]any, error) {
	rows, err := rowsOf(ctx, tx, query, args...)
	if err != nil {
		return nil, err
	}
	sink.JSON(label, rows)
	return rows, nil
}

func nullCount(rows []map[string]any, column string) int {
	n := 0
	for _, row := range rows {
		if row[column] == nil {
			n++
		}
	}
	return n
}

func ExtensionSchema(ctx context.Context, tx *db.Tx, name string) (string, error) {
	var schema *string
	err := tx.QueryRow(ctx, extensionLookupQuery, name).Scan(&schema)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if schema == nil {
		return "", nil
	}
	return *schema, nil
}

func withSchema(template db.Query, schema string) db.Query {
	return db.Query(fmt.Sprintf(string(template), pgx.Identifier{schema}.Sanitize()))
}

func bloat(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	sink.Line("verdict: none (no threshold in postgres-mcp; ranked values only)")
	sink.Line("dead rows are per-node statistics estimates, not the free space left in the table")
	if _, err := show(ctx, tx, sink, "(a) dead row pressure, by dead rows", deadRowsQuery); err != nil {
		return err
	}
	schema, err := ExtensionSchema(ctx, tx, "pgstattuple")
	if err != nil {
		return err
	}
	if schema == "" {
		sink.Line("(b) free space: the pgstattuple extension is not installed; install it to measure free space with pgstattuple_approx")
		return nil
	}
	err = tx.Try(ctx, func() error {
		_, err := show(ctx, tx, sink, "(b) free space of the 10 largest tables (pgstattuple_approx skips pages marked all-visible)", withSchema(freeSpaceTemplate, schema))
		return err
	})
	if err != nil {
		sink.Line("(b) free space could not be measured (needs superuser or the pg_stat_scan_tables role): %v", err)
	}
	return nil
}

func vacuum(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	danger, err := show(ctx, tx, sink, "tables and materialized views under 10,000,000 transactions or multixacts left, both counted as postgres-mcp counts transactions, 2,146,483,648 minus the age, which is about 2,000,000 when Postgres stops assigning new IDs (system catalogs and temporary tables included, a TOAST table counted with its table)", wraparoundQuery)
	if err != nil {
		return err
	}
	if len(danger) > 0 {
		sink.Line("verdict: danger (postgres-mcp threshold: fewer than 10,000,000 transactions left, which this check applies to multixacts too)")
	} else {
		sink.Line("verdict: healthy (no table or materialized view in this database under the postgres-mcp threshold of 10,000,000 transactions left, which this check applies to multixacts too)")
	}
	if err := aggressiveVacuums(ctx, tx, sink); err != nil {
		return err
	}
	if _, err := show(ctx, tx, sink, "autovacuum and autoanalyze, oldest first", autovacuumQuery); err != nil {
		return err
	}
	_, err = show(ctx, tx, sink, "vacuums in progress", vacuumProgressQuery)
	return err
}

func aggressiveVacuums(ctx context.Context, tx *db.Tx, sink Sink) error {
	var tableAge, maxAge, multiTableAge, multiMaxAge, databaseAge, databaseMultiAge int64
	err := tx.QueryRow(ctx, freezeSettingsQuery).Scan(&tableAge, &maxAge, &multiTableAge, &multiMaxAge, &databaseAge, &databaseMultiAge)
	if err != nil {
		return err
	}
	sink.Line("aggressive autovacuum (it reads every page that is not all-frozen yet): Postgres makes the next autovacuum of a relation aggressive when age(relfrozenxid) >= min(the relation's autovacuum_freeze_table_age, else vacuum_freeze_table_age %d; 0.95 x autovacuum_freeze_max_age %d) or mxid_age(relminmxid) >= min(the relation's autovacuum_multixact_freeze_table_age, else vacuum_multixact_freeze_table_age %d; 0.95 x autovacuum_multixact_freeze_max_age %d, which Postgres lowers when multixact member space runs short, out of sight of SQL); a TOAST table with no storage parameters of its own takes its table's",
		tableAge, maxAge, multiTableAge, multiMaxAge)
	sink.Line("this database: age(datfrozenxid) %d, mxid_age(datminmxid) %d (the oldest of all its relations, system catalogs included)", databaseAge, databaseMultiAge)
	rows, err := rowsOf(ctx, tx, aggressiveListQuery)
	if err != nil {
		return err
	}
	var aggressive int64
	for _, row := range rows {
		aggressive, _ = row["aggressive_total"].(int64)
		delete(row, "aggressive_total")
	}
	sink.Line("relations whose next autovacuum is aggressive: %d (tables, materialized views and their TOAST tables; system catalogs, information_schema tables and temporary tables left out)", aggressive)
	sink.JSON("up to 10 relations: aggressive ones first, then those with the fewest transactions left before their next autovacuum is aggressive", rows)
	return nil
}

func locks(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	sink.Line("verdict: none (no threshold in postgres-mcp)")
	_, err := show(ctx, tx, sink, "waiting sessions and the sessions blocking them", locksQuery, db.ApplicationName)
	return err
}

func activity(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	var total, idle, hidden, maxConnections int64
	if err := tx.QueryRow(ctx, connectionsQuery).Scan(&total, &idle, &hidden, &maxConnections); err != nil {
		return err
	}
	counts := fmt.Sprintf("connections: %d of max_connections %d; idle in transaction: %d", total, maxConnections, idle)
	if hidden > 0 {
		counts += fmt.Sprintf(", not counting the %d sessions hidden from this role", hidden)
	}
	sink.Line("%s", counts)
	sink.Line("verdict: %s", activityVerdict(total, idle, hidden))
	sink.Line("sessions that came through the gateway have no client_addr and show the query as the gateway rewrote it; application_name is shown instead")
	_, err := show(ctx, tx, sink, "active and idle-in-transaction sessions, longest first", sessionsQuery, db.ApplicationName)
	return err
}

func activityVerdict(total, idle, hidden int64) string {
	switch {
	case total > maxTotalConnections:
		return fmt.Sprintf("warning (more than %d connections, postgres-mcp threshold)", maxTotalConnections)
	case idle > maxIdleConnections:
		return fmt.Sprintf("warning (more than %d connections idle in transaction, postgres-mcp threshold)", maxIdleConnections)
	case idle+hidden > maxIdleConnections:
		return fmt.Sprintf("unknown (the %d sessions hidden from this role could take the connections idle in transaction over %d, the postgres-mcp threshold)", hidden, maxIdleConnections)
	case hidden > 0:
		return fmt.Sprintf("healthy (postgres-mcp thresholds: %d connections, %d idle in transaction, met even if the %d sessions hidden from this role are idle in transaction)", maxTotalConnections, maxIdleConnections, hidden)
	default:
		return fmt.Sprintf("healthy (postgres-mcp thresholds: %d connections, %d idle in transaction)", maxTotalConnections, maxIdleConnections)
	}
}

func waits(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	sink.Line("verdict: none (no threshold in postgres-mcp)")
	_, err := show(ctx, tx, sink, "wait events of active sessions", waitsQuery, db.ApplicationName)
	return err
}

func missingIndexes(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	sink.Line("verdict: none (no threshold in postgres-mcp)")
	if _, err := show(ctx, tx, sink, "tables with the most rows read by sequential scans", seqScanQuery); err != nil {
		return err
	}
	sink.Line("for index suggestions, call analyze_workload_indexes or analyze_query_indexes")
	return nil
}

func cache(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	var database, tables, indexes *float64
	if err := tx.QueryRow(ctx, hitRatesQuery).Scan(&database, &tables, &indexes); err != nil {
		return err
	}
	low := false
	for _, rate := range []struct {
		label string
		value *float64
	}{{"database", database}, {"table", tables}, {"index", indexes}} {
		if rate.value == nil {
			sink.Line("%s cache hit rate: no statistics", rate.label)
			continue
		}
		percent := *rate.value * 100
		low = low || percent < hitRateThreshold
		sink.Line("%s cache hit rate: %.1f%%", rate.label, percent)
	}
	if low {
		sink.Line("verdict: warning (below %.0f%%, postgres-mcp threshold)", hitRateThreshold)
	} else {
		sink.Line("verdict: healthy (postgres-mcp threshold %.0f%%)", hitRateThreshold)
	}
	return nil
}

func constraints(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	invalid, err := show(ctx, tx, sink, "constraints that are not validated (NOT VALID)", invalidConstraintsQuery)
	if err != nil {
		return err
	}
	if len(invalid) > 0 {
		sink.Line("verdict: warning (postgres-mcp reports any invalid constraint)")
	} else {
		sink.Line("verdict: healthy")
	}
	return nil
}

func replication(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	var replica bool
	var lag *float64
	if err := tx.QueryRow(ctx, replicationLagQuery).Scan(&replica, &lag); err != nil {
		return err
	}
	sink.Line("this node is a replica: %t", replica)
	if lag != nil {
		sink.Line("replication lag: %.1f seconds", *lag)
	}
	if _, err := show(ctx, tx, sink, "replication slots", slotsQuery); err != nil {
		return err
	}
	senders, err := rowsOf(ctx, tx, walSendersQuery)
	if err != nil {
		return err
	}
	if hidden := nullCount(senders, "state"); hidden > 0 {
		sink.Line("replication connections hidden from this role: %d of %d; Postgres shows their state, positions and lag only to superusers and roles with the privileges of pg_read_all_stats, so these are null below", hidden, len(senders))
	}
	sink.JSON("replication connections from this node", senders)
	sink.Line("verdict: none (postgres-mcp reports lag and slots without a threshold); for the Multigres view of primaries, replicas and lag, call cluster_status")
	return nil
}

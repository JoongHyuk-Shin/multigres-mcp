//go:build cluster

package diag

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/JoongHyuk-Shin/multigres-mcp/internal/db"
	"github.com/JoongHyuk-Shin/multigres-mcp/internal/testenv"
)

func TestExtensionSchemaReportsFailedLookups(t *testing.T) {
	d, err := db.Open(db.Options{URL: testenv.GatewayURL()})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	_, err = d.Read(context.Background(), db.Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
		if schema, err := ExtensionSchema(ctx, tx, "pg_stat_statements"); schema == "" || err != nil {
			t.Errorf("installed extension: schema %q, error %v", schema, err)
		}
		if schema, err := ExtensionSchema(ctx, tx, "no_such_extension"); schema != "" || err != nil {
			t.Errorf("missing extension: schema %q, error %v", schema, err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := ExtensionSchema(cancelled, tx, "pg_stat_statements"); err == nil {
			t.Error("a lookup that never ran was reported as a missing extension")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

type lines []string

func (l *lines) Line(format string, args ...any) bool {
	*l = append(*l, fmt.Sprintf(format, args...))
	return true
}

func (l *lines) JSON(label string, value any) bool { return true }

type fullSink struct{ full bool }

func (s *fullSink) Line(format string, args ...any) bool { return !s.full }

func (s *fullSink) JSON(label string, value any) bool {
	s.full = true
	return false
}

func TestChecksStopOnceTheResultIsFull(t *testing.T) {
	var ran []string
	record := func(name string) func(context.Context, *db.Tx, Sink, Callbacks) error {
		return func(ctx context.Context, tx *db.Tx, sink Sink, cb Callbacks) error {
			ran = append(ran, name)
			sink.JSON("rows", nil)
			return nil
		}
	}
	defer func(saved []check) { checks = saved }(checks)
	checks = []check{{"fills", record("fills")}, {"after", record("after")}}
	d, err := db.Open(db.Options{URL: testenv.GatewayURL()})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	_, err = d.Read(context.Background(), db.Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
		return Run(ctx, tx, nil, &fullSink{}, Callbacks{CheckTimeout: 5 * time.Second, Describe: func(err error) string { return err.Error() }})
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(ran, ",") != "fills" {
		t.Fatalf("checks that ran after the result was full: %v", ran)
	}
}

func TestPeriodLeavesTheTransactionUsableWhenItsLookupsFail(t *testing.T) {
	roleQuery, extensionLookupQuery, restartedQuery = "SELECT (1/0) = 1", "SELECT $1::text || (1/0)::text", "SELECT (1/0)::int8"
	defer func() {
		roleQuery, extensionLookupQuery, restartedQuery = nodeRoleQuery, extensionSchemaQuery, restartedTablesQuery
	}()
	d, err := db.Open(db.Options{URL: testenv.GatewayURL()})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var period lines
	_, err = d.Read(context.Background(), db.Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
		Period(ctx, tx, &period, "test node", func(err error) string { return err.Error() })
		var one int
		return tx.QueryRow(ctx, "SELECT 1").Scan(&one)
	})
	text := strings.Join(period, "\n")
	if err != nil {
		t.Fatalf("the statement after the statistics period failed: %v\n%s", err, text)
	}
	for _, want := range []string{"role unknown: ", "pg_stat_statements reset: unknown (", "while the catalog has rows: unknown ("} {
		if !strings.Contains(text, want) {
			t.Fatalf("the period does not report the failed lookup %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "database statistics reset: unknown") {
		t.Fatalf("a lookup that was not made to fail could not run:\n%s", text)
	}
}

func TestBloatEstimateLeavesOutIndexesWithAColumnHiddenFromTheRole(t *testing.T) {
	const role = "mcp_colonly"
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$", role))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1 AND (rolsuper OR rolbypassrls OR pg_catalog.pg_has_role(oid, 'pg_read_all_data', 'USAGE'))", role) != 0 {
		t.Fatalf("%s may read every column, so this test does not reach a column whose statistics pg_stats hides", role)
	}
	schema := testenv.Schema(t, "bloatcols")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.split (a int, b int);
INSERT INTO %[1]s.split SELECT g, g %% 100 FROM generate_series(1, 5000) g;
CREATE INDEX split_a ON %[1]s.split (a);
CREATE INDEX split_ab ON %[1]s.split (a, b);
GRANT USAGE ON SCHEMA %[1]s TO %[2]s;
GRANT SELECT (a) ON %[1]s.split TO %[2]s;
ANALYZE %[1]s.split`, schema, role))
	roleURL := fmt.Sprintf("postgres://%[1]s:%[1]s@localhost:15432/postgres", role)
	if got := estimatedNames(bloatEstimates(t, roleURL, schema)); got != "split_a" {
		t.Errorf("as %s, which may read column a alone, the bloat estimate covers %q, want split_a and not split_ab, whose column b pg_stats hides", role, got)
	}
	if got := estimatedNames(bloatEstimates(t, testenv.GatewayURL(), schema)); got != "split_a,split_ab" {
		t.Errorf("as postgres, the bloat estimate covers %q, want split_a,split_ab", got)
	}
}

func TestBloatEstimateReadsAnIndexExpressionFromTheIndexStatistics(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	schema := testenv.Schema(t, "bloatexpr")
	twin := testenv.Schema(t, "bloattwin")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.pairs (label text, a bigint, b bigint, doubled bigint) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.pairs SELECT repeat('x', 40) || g, g, g %% 100, g * 2 FROM generate_series(1, 20000) g;
CREATE INDEX doubled_expression ON %[1]s.pairs ((a * 2));
CREATE INDEX doubled_stored ON %[1]s.pairs (doubled);
CREATE INDEX mixed_expression ON %[1]s.pairs (b, (a * 2));
CREATE INDEX mixed_stored ON %[1]s.pairs (b, doubled);
CREATE INDEX doubled_included ON %[1]s.pairs (a) INCLUDE (doubled);
CREATE INDEX doubled_keyed ON %[1]s.pairs (a, doubled);
ANALYZE %[1]s.pairs;
CREATE TABLE %[2]s.pairs (label text, a text, b text, doubled text) WITH (autovacuum_enabled = off);
INSERT INTO %[2]s.pairs SELECT g, repeat('y', 60) || g, repeat('y', 60) || g, repeat('y', 60) || g FROM generate_series(1, 1000) g;
ANALYZE %[2]s.pairs`, schema, twin))
	estimates := bloatEstimates(t, testenv.GatewayURL(), schema)
	for _, pair := range [][2]string{{"doubled_expression", "doubled_stored"}, {"mixed_expression", "mixed_stored"}} {
		if got, want := estimates[pair[0]], estimates[pair[1]]; got == "" || got != want {
			t.Errorf("as postgres, the bloat estimate of %s, which holds a * 2, is %q, want %q as for %s, which holds the same values stored in a column, with a table of the same name and wider columns in schema %s", pair[0], got, want, pair[1], twin)
		}
	}
	if got, want := estimates["doubled_included"], estimates["doubled_keyed"]; got == "" || got != want {
		t.Errorf("as postgres, the bloat estimate of doubled_included, which holds doubled as an INCLUDE column, is %q, want %q as for doubled_keyed, which holds it as a key column", got, want)
	}
	if got, want := estimates["doubled_stored"], "57344 bytes wasted of 466944"; got != want {
		t.Errorf("as postgres, the bloat estimate of doubled_stored, which holds one bigint column of a table without inheritance children, is %q, want %q as 0.1.19 gave", got, want)
	}
}

func TestBloatEstimateCountsTheColumnsOfAnInheritanceParentOnce(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	schema := testenv.Schema(t, "bloatinherit")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.parent (a bigint) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.child () INHERITS (%[1]s.parent) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.alone (a bigint) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.parent SELECT g FROM generate_series(1, 20000) g;
INSERT INTO %[1]s.alone SELECT g FROM generate_series(1, 20000) g;
CREATE INDEX parent_a ON %[1]s.parent (a);
CREATE INDEX alone_a ON %[1]s.alone (a);
ANALYZE %[1]s.parent; ANALYZE %[1]s.alone`, schema))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_stats WHERE schemaname = $1 AND tablename = 'parent' AND inherited", schema) != 1 {
		t.Fatalf("pg_stats has no statistics of %s.parent taken with its child, so this test does not reach them", schema)
	}
	estimates := bloatEstimates(t, testenv.GatewayURL(), schema)
	if got, want := estimates["parent_a"], estimates["alone_a"]; got == "" || got != want {
		t.Errorf("as postgres, the bloat estimate of parent_a, on a table with an inheritance child, is %q, want %q as for alone_a, which holds the same rows in a table without one", got, want)
	}
}

func TestIndexesWithoutStatisticsAreLeftOutOfTheBloatEstimateAndCounted(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	schema := testenv.Schema(t, "bloatnostats")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.fresh (a int) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.fresh SELECT g FROM generate_series(1, 5000) g;
CREATE INDEX fresh_a ON %[1]s.fresh (a);
CREATE INDEX fresh_hash ON %[1]s.fresh USING hash (a);
CREATE TABLE %[1]s.late (a int, b int) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.late SELECT g, g %% 100 FROM generate_series(1, 5000) g;
ANALYZE %[1]s.late;
ALTER TABLE %[1]s.late ADD COLUMN c int DEFAULT 1;
CREATE INDEX late_a ON %[1]s.late (a);
CREATE INDEX late_ac ON %[1]s.late (a, c);
CREATE INDEX late_a_expression ON %[1]s.late (a, (b * 2));
CREATE TABLE %[1]s.empty_parent (a int) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.filled_child () INHERITS (%[1]s.empty_parent) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.filled_child SELECT g FROM generate_series(1, 5000) g;
CREATE INDEX empty_parent_a ON %[1]s.empty_parent (a)`, schema))
	d, err := db.Open(db.Options{URL: testenv.GatewayURL()})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	leftOut := func() int64 {
		t.Helper()
		var all, large int64
		_, err := d.Read(context.Background(), db.Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
			return tx.QueryRow(ctx, bloatLeftOutQuery, 0).Scan(&all, &large)
		})
		if err != nil {
			t.Fatal(err)
		}
		return all
	}
	countedBefore := leftOut()
	if got := estimatedNames(bloatEstimates(t, testenv.GatewayURL(), schema)); got != "late_a" {
		t.Errorf("as postgres, before the tables are analyzed again, the bloat estimate covers %q, want late_a alone, as fresh_a, late_ac and late_a_expression hold a column or an expression without statistics", got)
	}
	testenv.Exec(t, setup, fmt.Sprintf("ANALYZE %[1]s.fresh; ANALYZE %[1]s.late; ANALYZE %[1]s.empty_parent", schema))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_stats WHERE schemaname = $1 AND tablename = 'empty_parent' AND inherited", schema) != 1 {
		t.Fatalf("pg_stats has no statistics of %s.empty_parent taken with its child, so this test does not reach an index whose table has only those", schema)
	}
	if got := estimatedNames(bloatEstimates(t, testenv.GatewayURL(), schema)); got != "fresh_a,late_a,late_a_expression,late_ac" {
		t.Errorf("as postgres, once the tables are analyzed, the bloat estimate covers %q, want fresh_a,late_a,late_a_expression,late_ac and neither empty_parent_a, whose table has statistics only with its child, nor the hash index fresh_hash", got)
	}
	if countedAfter := leftOut(); countedBefore-countedAfter != 3 {
		t.Errorf("as postgres, analyzing the tables took the indexes left out of the bloat estimate from %d to %d, want 3 fewer for fresh_a, late_ac and late_a_expression, with empty_parent_a still left out and the hash index fresh_hash never counted", countedBefore, countedAfter)
	}
}

func bloatEstimates(t *testing.T, url, schema string) map[string]string {
	t.Helper()
	d, err := db.Open(db.Options{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	estimates := map[string]string{}
	_, err = d.Read(context.Background(), db.Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
		rows, err := rowsOf(ctx, tx, indexBloatQuery, 0)
		for _, row := range rows {
			if row["schema"] == schema {
				estimates[fmt.Sprint(row["index"])] = fmt.Sprintf("%v bytes wasted of %v", row["bloat_bytes"], row["index_bytes"])
			}
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return estimates
}

func estimatedNames(estimates map[string]string) string {
	names := make([]string, 0, len(estimates))
	for name := range estimates {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ",")
}

func TestIndexesLeftOutOfTheBloatEstimateAreSizedByTheirPageCount(t *testing.T) {
	const role = "mcp_colonly"
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$", role))
	schema := testenv.Schema(t, "bloatsize")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.grown (a int, b int) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.grown SELECT g, g FROM generate_series(1, 100) g;
CREATE INDEX grown_ab ON %[1]s.grown (a, b);
ANALYZE %[1]s.grown;
INSERT INTO %[1]s.grown SELECT g, g FROM generate_series(101, 20000) g;
GRANT USAGE ON SCHEMA %[1]s TO %[2]s;
GRANT SELECT (a) ON %[1]s.grown TO %[2]s`, schema, role))
	index := schema + ".grown_ab"
	size := testenv.Count(t, setup, "SELECT pg_catalog.pg_relation_size($1::text::regclass)", index)
	counted := testenv.Count(t, setup, "SELECT relpages::bigint * pg_catalog.current_setting('block_size')::bigint FROM pg_catalog.pg_class WHERE oid = $1::text::regclass", index)
	if counted >= size {
		t.Fatalf("pg_class.relpages of %s already covers its %d bytes (%d), so this test does not tell its file size from the size the bloat estimate uses", index, size, counted)
	}
	d, err := db.Open(db.Options{URL: fmt.Sprintf("postgres://%[1]s:%[1]s@localhost:15432/postgres", role)})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	leftOut := func(threshold int64) (all, large int64) {
		t.Helper()
		_, err := d.Read(context.Background(), db.Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
			return tx.QueryRow(ctx, bloatLeftOutQuery, threshold).Scan(&all, &large)
		})
		if err != nil {
			t.Fatal(err)
		}
		return all, large
	}
	thresholds := []int64{counted - 1, counted, size - 1}
	wantFewer := []int64{1, 0, 0}
	userBtree := testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_stat_user_indexes ui JOIN pg_catalog.pg_class ic ON ic.oid = ui.indexrelid JOIN pg_catalog.pg_am am ON am.oid = ic.relam WHERE am.amname = 'btree'")
	hiddenAll, _ := leftOut(size)
	if hiddenAll > userBtree {
		t.Errorf("as %s, %d indexes are said to be left out of the bloat estimate, more than the %d btree indexes of user tables it covers", role, hiddenAll, userBtree)
	}
	hiddenLarge := make([]int64, len(thresholds))
	for i, threshold := range thresholds {
		_, hiddenLarge[i] = leftOut(threshold)
	}
	testenv.Exec(t, setup, fmt.Sprintf("GRANT SELECT (b) ON %s.grown TO %s", schema, role))
	if shownAll, _ := leftOut(size); hiddenAll-shownAll != 1 {
		t.Errorf("granting %s column b of %s.grown, the indexes left out went from %d to %d; want one fewer", role, schema, hiddenAll, shownAll)
	}
	for i, threshold := range thresholds {
		if _, shownLarge := leftOut(threshold); hiddenLarge[i]-shownLarge != wantFewer[i] {
			t.Errorf("with a threshold of %d bytes, granting %s column b of %s.grown took %d indexes off those counted as larger than it, want %d, as pg_class.relpages counts %d bytes for %s and its file is %d bytes", threshold, role, schema, hiddenLarge[i]-shownLarge, wantFewer[i], counted, index, size)
		}
	}
}

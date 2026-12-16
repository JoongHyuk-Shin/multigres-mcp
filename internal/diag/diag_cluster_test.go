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
	estimated := func(url string) string {
		t.Helper()
		d, err := db.Open(db.Options{URL: url})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		var names []string
		_, err = d.Read(context.Background(), db.Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
			rows, err := rowsOf(ctx, tx, indexBloatQuery, 0)
			for _, row := range rows {
				if row["schema"] == schema {
					names = append(names, fmt.Sprint(row["index"]))
				}
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		sort.Strings(names)
		return strings.Join(names, ",")
	}
	roleURL := fmt.Sprintf("postgres://%[1]s:%[1]s@localhost:15432/postgres", role)
	if got := estimated(roleURL); got != "split_a" {
		t.Errorf("as %s, which may read column a alone, the bloat estimate covers %q, want split_a and not split_ab, whose column b pg_stats hides", role, got)
	}
	if got := estimated(testenv.GatewayURL()); got != "split_a,split_ab" {
		t.Errorf("as postgres, the bloat estimate covers %q, want split_a,split_ab", got)
	}
}

func TestIndexesLeftOutOfTheBloatEstimateAreSizedByTheirPageCount(t *testing.T) {
	const role = "mcp_colonly"
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$", role))
	schema := testenv.Schema(t, "bloatsize")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.grown (a int, b int) WITH (autovacuum_enabled = off);
CREATE INDEX grown_ab ON %[1]s.grown (a, b);
INSERT INTO %[1]s.grown SELECT g, g FROM generate_series(1, 20000) g;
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

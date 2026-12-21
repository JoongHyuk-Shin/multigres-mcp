//go:build cluster

package diag

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"sort"
	"strconv"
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

func TestSequenceRowsCoverEverySequenceUpToItsLimit(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	schema := testenv.Schema(t, "seqlimits")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.ident (id int GENERATED ALWAYS AS IDENTITY, v int);
SELECT setval(pg_get_serial_sequence('%[1]s.ident', 'id'), 2000000000);
CREATE TABLE %[1]s.widened (id serial, v int);
ALTER TABLE %[1]s.widened ALTER COLUMN id TYPE bigint;
SELECT setval('%[1]s.widened_id_seq', 2000000000);
CREATE SEQUENCE %[1]s.capped MAXVALUE 1000;
CREATE TABLE %[1]s.capped_use (id int DEFAULT nextval('%[1]s.capped'), code text DEFAULT 'C-' || nextval('%[1]s.capped'));
SELECT setval('%[1]s.capped', 950);
CREATE SEQUENCE %[1]s.down INCREMENT -1 MINVALUE -1000 MAXVALUE -1;
CREATE TABLE %[1]s.down_use (id int DEFAULT nextval('%[1]s.down'));
SELECT setval('%[1]s.down', -950);
CREATE SEQUENCE %[1]s.wide;
CREATE TABLE %[1]s.narrow (id int DEFAULT nextval('%[1]s.wide'));
SELECT setval('%[1]s.wide', 2000000000);
CREATE DOMAIN %[1]s.small_id AS int;
CREATE DOMAIN %[1]s.smaller_id AS %[1]s.small_id CHECK (VALUE > 0);
CREATE SEQUENCE %[1]s.domained;
CREATE TABLE %[1]s.domained_use (id %[1]s.smaller_id DEFAULT nextval('%[1]s.domained'));
SELECT setval('%[1]s.domained', 2000000000);
CREATE SEQUENCE %[1]s.from_min AS int MINVALUE -2147483648 START -2147483648;
CREATE TABLE %[1]s.from_min_use (id int DEFAULT nextval('%[1]s.from_min'));
SELECT setval('%[1]s.from_min', 1900000000);
CREATE SEQUENCE %[1]s.edge START 2147483647;
CREATE TABLE %[1]s.edge_use (id int DEFAULT nextval('%[1]s.edge'));
SELECT nextval('%[1]s.edge');
CREATE SEQUENCE %[1]s.outside START 3000000000;
CREATE TABLE %[1]s.outside_use (id int DEFAULT nextval('%[1]s.outside'));
SELECT nextval('%[1]s.outside');
CREATE SEQUENCE %[1]s.alone MAXVALUE 100;
SELECT setval('%[1]s.alone', 99);
CREATE SEQUENCE %[1]s.looped MAXVALUE 10 CYCLE;
SELECT setval('%[1]s.looped', 9);
CREATE TABLE %[1]s.parted (id serial, k int) PARTITION BY RANGE (k);
CREATE TABLE %[1]s.parted_1 PARTITION OF %[1]s.parted FOR VALUES FROM (0) TO (10);
CREATE TABLE %[1]s.pident (id int GENERATED ALWAYS AS IDENTITY, k int) PARTITION BY RANGE (k);
CREATE TABLE %[1]s.pident_a PARTITION OF %[1]s.pident FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (k);
CREATE TABLE %[1]s.pident_a_1 PARTITION OF %[1]s.pident_a FOR VALUES FROM (0) TO (10);
CREATE TABLE %[1]s.pident_moved (k int, id int NOT NULL);
ALTER TABLE %[1]s.pident ATTACH PARTITION %[1]s.pident_moved FOR VALUES FROM (100) TO (200);
CREATE TABLE %[1]s.ibase (id int GENERATED ALWAYS AS IDENTITY);
CREATE TABLE %[1]s.ichild (id int GENERATED ALWAYS AS IDENTITY) INHERITS (%[1]s.ibase);
CREATE TABLE %[1]s.unused (id serial);
CREATE SEQUENCE %[1]s.tiny;
CREATE TABLE %[1]s.tiny_use (id smallint DEFAULT nextval('%[1]s.tiny'));
SELECT setval('%[1]s.tiny', 30000);
CREATE SEQUENCE %[1]s.sink INCREMENT -1 MINVALUE -3000000000 MAXVALUE -1;
CREATE TABLE %[1]s.sink_use (id int DEFAULT nextval('%[1]s.sink'));
SELECT setval('%[1]s.sink', -2000000000);
CREATE SEQUENCE %[1]s.spare START 2147483647;
CREATE TABLE %[1]s.spare_use (id int DEFAULT nextval('%[1]s.spare'));
CREATE SEQUENCE %[1]s.huge MINVALUE -9223372036854775808 START -9223372036854775808;
SELECT setval('%[1]s.huge', 0);
CREATE SEQUENCE %[1]s.step50 INCREMENT 50 MAXVALUE 100;
CREATE TABLE %[1]s.step50_use (id int DEFAULT nextval('%[1]s.step50'));
INSERT INTO %[1]s.step50_use DEFAULT VALUES;
INSERT INTO %[1]s.step50_use DEFAULT VALUES;
CREATE SEQUENCE %[1]s.step10 INCREMENT 10 MAXVALUE 100;
SELECT setval('%[1]s.step10', 95);
CREATE SEQUENCE %[1]s.drop7 INCREMENT -7 MINVALUE -100 MAXVALUE -1;
SELECT setval('%[1]s.drop7', -92);
CREATE SEQUENCE %[1]s.step10big INCREMENT 10;
CREATE TABLE %[1]s.step10big_use (id int DEFAULT nextval('%[1]s.step10big'));
SELECT setval('%[1]s.step10big', 2147483641);
CREATE SEQUENCE %[1]s.named;
CREATE SEQUENCE %[1]s."Odd.Name";
CREATE SEQUENCE public.%[3]s;
CREATE SEQUENCE %[1]s."it's";
CREATE SEQUENCE %[1]s.%[4]s;
CREATE SEQUENCE %[1]s.first;
CREATE SEQUENCE %[1]s.second;
CREATE SEQUENCE %[1]s.three;
CREATE SEQUENCE %[1]s.vchar;
CREATE SEQUENCE %[1]s.vchain;
CREATE TABLE %[1]s.named_use (id bigint DEFAULT nextval('%[1]s.named'::text), odd int DEFAULT nextval('%[1]s."Odd.Name"'::text), bare int DEFAULT nextval('%[3]s'::text), broken int DEFAULT nextval('"unclosed'::text),
    quoted int DEFAULT nextval('%[1]s."it''s"'::text), long int DEFAULT nextval('%[1]s.%[4]s'::text), pair bigint DEFAULT nextval('%[1]s.first'::text) + nextval('%[1]s.second'::text), lost int DEFAULT nextval('named'::text),
    three int DEFAULT nextval('postgres.%[1]s.three'::text), elsewhere int DEFAULT nextval('otherdb.%[1]s.three'::text),
    vchar int DEFAULT nextval('%[1]s.vchar'::varchar), vchain int DEFAULT nextval('%[1]s.vchain'::text::varchar));
CREATE SEQUENCE %[1]s.past10 INCREMENT 10;
CREATE TABLE %[1]s.past10_use (id int DEFAULT nextval('%[1]s.past10'));
SELECT setval('%[1]s.past10', 2147483651);
SELECT setval('%[1]s.named', 40);
SELECT setval('%[1]s."Odd.Name"', 30000);
SELECT setval('public.%[3]s', 12);
CREATE SEQUENCE %[2]s.capped;
SELECT setval('%[2]s.capped', 7)`, schema, testenv.Schema(t, "seqtwin"), schema+"_bare", strings.Repeat("l", 70)))
	defer testenv.Exec(t, setup, fmt.Sprintf("DROP SEQUENCE public.%s", schema+"_bare"))
	other := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer other.Close(context.Background())
	testenv.Exec(t, other, "CREATE TEMP TABLE seq_temp (id serial)")

	rows := sequenceRows(t, testenv.GatewayURL())
	_, lines := sequenceCheck(t, testenv.GatewayURL())
	got := map[string]map[string]any{}
	bare := map[string]any{}
	for i, row := range rows {
		if row["sequence_schema"] == "public" && row["sequence"] == schema+"_bare" {
			bare = row
		}
		if name, _ := row["sequence_schema"].(string); strings.HasPrefix(name, "pg_temp") {
			t.Errorf("a row of a sequence in another session's temporary schema, whose last value Postgres does not show: %v", row)
		}
		if i > 0 {
			previous, isPrevious := rows[i-1]["fraction_used"].(float64)
			current, isCurrent := row["fraction_used"].(float64)
			if (!isPrevious && isCurrent) || (isPrevious && isCurrent && current > previous) {
				t.Errorf("row %d (fraction_used %v) follows a row with fraction_used %v, want the most used first and null last", i, row["fraction_used"], rows[i-1]["fraction_used"])
			}
		}
		if row["sequence_schema"] != schema {
			continue
		}
		key := fmt.Sprintf("%v %v %v", row["sequence"], row["table"], row["column"])
		if _, twice := got[key]; twice {
			t.Errorf("two rows %q (sequence, table, column): %v and %v", key, got[key], row)
		}
		got[key] = row
	}
	const intMax = 2147483647
	share := func(last, start, limit float64) float64 { return (last - start) / (limit - start) }
	want := []struct {
		key                string
		start, limit, last any
		used               any
		cycle              bool
	}{
		{"ident_id_seq ident id", int64(1), int64(intMax), int64(2000000000), share(2000000000, 1, intMax), false},
		{"widened_id_seq widened id", int64(1), int64(intMax), int64(2000000000), share(2000000000, 1, intMax), false},
		{"capped capped_use id", int64(1), int64(1000), int64(950), share(950, 1, 1000), false},
		{"capped capped_use code", int64(1), int64(1000), int64(950), share(950, 1, 1000), false},
		{"down down_use id", int64(-1), int64(-1000), int64(-950), share(-950, -1, -1000), false},
		{"wide narrow id", int64(1), int64(intMax), int64(2000000000), share(2000000000, 1, intMax), false},
		{"domained domained_use id", int64(1), int64(intMax), int64(2000000000), share(2000000000, 1, intMax), false},
		{"from_min from_min_use id", int64(-2147483648), int64(intMax), int64(1900000000), share(1900000000, -2147483648, intMax), false},
		{"edge edge_use id", int64(2147483647), int64(2147483647), int64(2147483647), 1.0, false},
		{"outside outside_use id", int64(3000000000), int64(intMax), int64(3000000000), 1.0, false},
		{"alone <nil> <nil>", int64(1), int64(100), int64(99), share(99, 1, 100), false},
		{"looped <nil> <nil>", int64(1), int64(10), int64(9), share(9, 1, 10), true},
		{"parted_id_seq parted id", int64(1), int64(intMax), nil, nil, false},
		{"parted_id_seq parted_1 id", int64(1), int64(intMax), nil, nil, false},
		{"pident_id_seq pident id", int64(1), int64(intMax), nil, nil, false},
		{"pident_id_seq pident_a id", int64(1), int64(intMax), nil, nil, false},
		{"pident_id_seq pident_a_1 id", int64(1), int64(intMax), nil, nil, false},
		{"pident_id_seq pident_moved id", int64(1), int64(intMax), nil, nil, false},
		{"ibase_id_seq ibase id", int64(1), int64(intMax), nil, nil, false},
		{"ichild_id_seq ichild id", int64(1), int64(intMax), nil, nil, false},
		{"unused_id_seq unused id", int64(1), int64(intMax), nil, nil, false},
		{"tiny tiny_use id", int64(1), int64(32767), int64(30000), share(30000, 1, 32767), false},
		{"sink sink_use id", int64(-1), int64(-2147483648), int64(-2000000000), share(-2000000000, -1, -2147483648), false},
		{"spare spare_use id", int64(intMax), int64(intMax), nil, nil, false},
		{"huge <nil> <nil>", int64(math.MinInt64), int64(math.MaxInt64), int64(0), 0.5, false},
		{"step50 step50_use id", int64(1), int64(51), int64(51), 1.0, false},
		{"step10 <nil> <nil>", int64(1), int64(95), int64(95), 1.0, false},
		{"drop7 <nil> <nil>", int64(-1), int64(-99), int64(-92), share(-92, -1, -99), false},
		{"step10big step10big_use id", int64(1), int64(2147483641), int64(2147483641), 1.0, false},
		{"named named_use id", int64(1), int64(math.MaxInt64), int64(40), share(40, 1, math.MaxInt64), false},
		{"Odd.Name named_use odd", int64(1), int64(intMax), int64(30000), share(30000, 1, intMax), false},
		{"it's named_use quoted", int64(1), int64(intMax), nil, nil, false},
		{strings.Repeat("l", 63) + " named_use long", int64(1), int64(intMax), nil, nil, false},
		{"first named_use pair", int64(1), int64(math.MaxInt64), nil, nil, false},
		{"second named_use pair", int64(1), int64(math.MaxInt64), nil, nil, false},
		{"three named_use three", int64(1), int64(intMax), nil, nil, false},
		{"vchar named_use vchar", int64(1), int64(intMax), nil, nil, false},
		{"vchain named_use vchain", int64(1), int64(intMax), nil, nil, false},
		{"past10 past10_use id", int64(1), int64(2147483641), int64(2147483651), share(2147483651, 1, 2147483641), false},
	}
	if bare["table_schema"] != schema || bare["table"] != "named_use" || bare["column"] != "bare" || bare["limit_value"] != int64(intMax) {
		t.Errorf("as postgres, the row of public.%s, which named_use.bare names as text without a schema and the search path finds: %v, want the column %s.named_use.bare and limit_value %d", schema+"_bare", bare, schema, intMax)
	}
	if len(got) != len(want) {
		t.Errorf("as postgres, %d rows for the sequences of %s, want %d:\n%v", len(got), schema, len(want), got)
	}
	for _, w := range want {
		row, ok := got[w.key]
		if !ok {
			t.Errorf("as postgres, no row %q (sequence, table, column)", w.key)
			continue
		}
		if row["start_value"] != w.start || row["limit_value"] != w.limit || row["last_value"] != w.last || row["cycle"] != w.cycle || row["readable"] != true {
			t.Errorf("row %q: start_value %v, limit_value %v, last_value %v, cycle %v, readable %v; want %v, %v, %v, %v, true", w.key, row["start_value"], row["limit_value"], row["last_value"], row["cycle"], row["readable"], w.start, w.limit, w.last, w.cycle)
		}
		used, isFloat := row["fraction_used"].(float64)
		if w.used == nil {
			if row["fraction_used"] != nil {
				t.Errorf("row %q: fraction_used %v for a sequence never used, want null", w.key, row["fraction_used"])
			}
		} else if want := w.used.(float64); !isFloat || math.Abs(used-want) > 1e-12 {
			t.Errorf("row %q: fraction_used %v, want %v, the share of the values from start_value to limit_value up to last_value", w.key, row["fraction_used"], want)
		}
	}
	if verdict := lines[len(lines)-1]; !strings.HasPrefix(verdict, "verdict: warning (") {
		t.Errorf("as postgres, with sequences of %s above 90%% of their values, the check ends with %q", schema, verdict)
	}
}

func TestSequenceRowsFindATextNameWithoutSchemaAsTheSearchPathDoes(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	const role = "mcp_seqpath"
	data := testenv.Schema(t, "seqpathdata")
	testenv.Exec(t, setup, fmt.Sprintf(`DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DROP SCHEMA IF EXISTS %[1]s CASCADE;
DROP SEQUENCE IF EXISTS public.%[1]s_twin, public.%[1]s_kind;
CREATE SCHEMA %[1]s;
GRANT USAGE ON SCHEMA %[1]s TO %[1]s;
CREATE SEQUENCE %[1]s.%[1]s_twin;
CREATE SEQUENCE public.%[1]s_twin;
CREATE TABLE %[1]s.%[1]s_kind (id int);
CREATE SEQUENCE public.%[1]s_kind;
CREATE TABLE %[2]s.uses (twin bigint DEFAULT nextval('%[1]s_twin'::text), kind bigint DEFAULT nextval('%[1]s_kind'::text))`, role, data))
	t.Cleanup(func() {
		teardown := testenv.Connect(t, testenv.GatewayURL())
		defer teardown.Close(context.Background())
		testenv.Exec(t, teardown, fmt.Sprintf("DROP SCHEMA %[1]s CASCADE; DROP SEQUENCE public.%[1]s_twin, public.%[1]s_kind", role))
	})

	rows := sequenceRows(t, fmt.Sprintf("postgres://%[1]s:%[1]s@localhost:15432/postgres", role))
	got := map[string]string{}
	for _, row := range rows {
		if name, _ := row["sequence"].(string); strings.HasPrefix(name, role) {
			got[fmt.Sprintf("%v.%v", row["sequence_schema"], name)] += fmt.Sprintf("[%v.%v.%v]", row["table_schema"], row["table"], row["column"])
		}
	}
	want := map[string]string{
		role + "." + role + "_twin": fmt.Sprintf("[%s.uses.twin]", data),
		"public." + role + "_twin":  "[<nil>.<nil>.<nil>]",
		"public." + role + "_kind":  "[<nil>.<nil>.<nil>]",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("as %[1]s, whose search path is pg_catalog, %[1]s, public, the columns of the sequences named %[1]s_twin and %[1]s_kind: %v, want %v (uses.twin takes its values from the first of the two sequences named in the search path, and uses.kind from none, as INSERT finds the table %[1]s.%[1]s_kind first and fails)", role, got, want)
	}
}

func TestSequenceCheckCountsTheSequencesHiddenFromTheRole(t *testing.T) {
	const role = "mcp_colonly"
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$", role))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1 AND (rolsuper OR pg_catalog.pg_has_role(oid, 'pg_read_all_data', 'USAGE'))", role) != 0 {
		t.Fatalf("%s may read every sequence, so this test does not reach a sequence whose last value is hidden", role)
	}
	schema := testenv.Schema(t, "seqrole")
	walled := testenv.Schema(t, "seqwalled")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.shown (id serial);
SELECT setval('%[1]s.shown_id_seq', 5);
CREATE TABLE %[1]s.kept (id serial);
SELECT setval('%[1]s.kept_id_seq', 2000000000);
CREATE TABLE %[2]s.walled (id serial);
GRANT USAGE ON SCHEMA %[1]s TO %[3]s;
GRANT SELECT ON ALL TABLES IN SCHEMA %[1]s TO %[3]s;
GRANT USAGE ON SEQUENCE %[1]s.shown_id_seq TO %[3]s`, schema, walled, role))

	roleURL := fmt.Sprintf("postgres://%[1]s:%[1]s@localhost:15432/postgres", role)
	rows := sequenceRows(t, roleURL)
	_, lines := sequenceCheck(t, roleURL)
	seen := map[string]map[string]any{}
	for _, row := range rows {
		seen[fmt.Sprintf("%v.%v", row["sequence_schema"], row["sequence"])] = row
	}
	for name, want := range map[string]struct {
		readable bool
		last     any
	}{
		schema + ".shown_id_seq":  {true, int64(5)},
		schema + ".kept_id_seq":   {false, nil},
		walled + ".walled_id_seq": {false, nil},
	} {
		row, ok := seen[name]
		if !ok {
			t.Errorf("as %s, no row for %s", role, name)
			continue
		}
		if row["readable"] != want.readable || row["last_value"] != want.last {
			t.Errorf("as %s, %s: readable %v, last_value %v; want %v, %v", role, name, row["readable"], row["last_value"], want.readable, want.last)
		}
	}
	text := strings.Join(lines, "\n")
	counted := regexp.MustCompile(`sequences whose last value this role may not read: (\d+) of (\d+);`).FindStringSubmatch(text)
	if counted == nil {
		t.Fatalf("as %s, the check does not count the sequences whose last value it may not read:\n%s", role, text)
	}
	if hidden, _ := strconv.Atoi(counted[1]); hidden < 2 {
		t.Errorf("as %s, %d sequences counted as hidden, want at least kept_id_seq and walled_id_seq", role, hidden)
	}
	if verdict := lines[len(lines)-1]; !strings.HasPrefix(verdict, "verdict: unknown (") {
		t.Errorf("as %s, with kept_id_seq above 90%% of its values but hidden, the check ends with %q", role, verdict)
	}
}

func TestSequenceCheckShowsTheMostUsedRowsAndCountsThemAll(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	schema := testenv.Schema(t, "seqmany")
	var statements strings.Builder
	for i := 1; i <= 22; i++ {
		fmt.Fprintf(&statements, "CREATE SEQUENCE %[1]s.full_%[2]d MAXVALUE 100;\nSELECT setval('%[1]s.full_%[2]d', 95);\n", schema, i)
	}
	for i := 1; i <= 5; i++ {
		fmt.Fprintf(&statements, "CREATE SEQUENCE %s.idle_%d;\n", schema, i)
	}
	testenv.Exec(t, setup, statements.String())

	all := sequenceRows(t, testenv.GatewayURL())
	shown, lines := sequenceCheck(t, testenv.GatewayURL())
	if len(all) <= 20 {
		t.Fatalf("%d sequence rows in the database, so this test does not reach the 20 rows the check shows", len(all))
	}
	if len(shown) != 20 {
		t.Errorf("the check shows %d of %d rows, want the 20 most used", len(shown), len(all))
	}
	key := func(row map[string]any) string {
		return fmt.Sprintf("%v.%v %v.%v.%v", row["sequence_schema"], row["sequence"], row["table_schema"], row["table"], row["column"])
	}
	for i := 0; i < len(shown) && i < len(all); i++ {
		if key(shown[i]) != key(all[i]) {
			t.Errorf("shown row %d is %s, want %s, the row of that rank in the full list ordered most used first", i, key(shown[i]), key(all[i]))
		}
	}
	names := map[string]bool{}
	for _, row := range all {
		names[fmt.Sprintf("%v.%v", row["sequence_schema"], row["sequence"])] = true
	}
	text := strings.Join(lines, "\n")
	if want := fmt.Sprintf("rows of sequences and the columns they fill: %d for %d sequences, the 20 most used shown", len(all), len(names)); !strings.Contains(text, want) {
		t.Errorf("the check does not say %q:\n%s", want, text)
	}
	counted := regexp.MustCompile(`^verdict: warning \((\d+) sequences above 90%`).FindStringSubmatch(lines[len(lines)-1])
	if counted == nil {
		t.Fatalf("the check ends with %q, want a warning", lines[len(lines)-1])
	}
	if above, _ := strconv.Atoi(counted[1]); above < 22 {
		t.Errorf("the warning counts %d sequences above 90%%, want at least the 22 of %s, which do not all fit in the rows shown", above, schema)
	}
}

type capturedSink struct {
	lines  []string
	values []any
}

func (s *capturedSink) Line(format string, args ...any) bool {
	s.lines = append(s.lines, fmt.Sprintf(format, args...))
	return true
}

func (s *capturedSink) JSON(label string, value any) bool {
	s.values = append(s.values, value)
	return true
}

func sequenceCheck(t *testing.T, url string) ([]map[string]any, []string) {
	t.Helper()
	d, err := db.Open(db.Options{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	sink := &capturedSink{}
	_, err = d.Read(context.Background(), db.Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
		return sequences(ctx, tx, sink, Callbacks{})
	})
	if err != nil {
		t.Fatalf("the sequence check failed: %v", err)
	}
	if len(sink.values) != 1 || len(sink.lines) == 0 {
		t.Fatalf("the sequence check gave %d row lists and %d lines, want one list and a verdict", len(sink.values), len(sink.lines))
	}
	rows, ok := sink.values[0].([]map[string]any)
	if !ok {
		t.Fatalf("the sequence rows are a %T", sink.values[0])
	}
	return rows, sink.lines
}

func sequenceRows(t *testing.T, url string) []map[string]any {
	t.Helper()
	d, err := db.Open(db.Options{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var rows []map[string]any
	_, err = d.Read(context.Background(), db.Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *db.Tx) error {
		rows, err = rowsOf(ctx, tx, sequencesQuery)
		return err
	})
	if err != nil {
		t.Fatalf("the sequence query failed: %v", err)
	}
	return rows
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

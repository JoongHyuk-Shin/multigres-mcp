package sqlguard

import (
	"strings"
	"testing"

	"github.com/multigres/multigres/go/common/parser"
)

func TestCheckReadAccepts(t *testing.T) {
	accepted := []string{
		"SELECT relname, n_live_tup FROM pg_stat_user_tables ORDER BY n_live_tup DESC LIMIT 5",
		"EXPLAIN SELECT * FROM mcp_orders WHERE customer_id = 1",
		"EXPLAIN (FORMAT JSON, COSTS true) SELECT 1",
		"EXPLAIN (ANALYZE, BUFFERS) SELECT count(*) FROM pg_class",
		"SHOW max_connections",
		"SHOW ALL",
		"SELECT lower('A'), now(), count(*) FROM pg_class",
		"SELECT pg_catalog.lower('A')",
		"SELECT CURRENT_DATE, CURRENT_USER",
		"SELECT TRIM(both ' ' from ' a ')",
		"SELECT CAST('1' AS integer), '2'::int",
		"SELECT ARRAY[1, 2, 3]",
		"SELECT EXTRACT(year FROM now())",
		"SELECT SUBSTRING('abc' FROM 1 FOR 2)",
		"SELECT COALESCE(NULL, 1), NULLIF(1, 2), GREATEST(1, 2)",
		"SELECT * FROM unnest(ARRAY[1, 2])",
		"SELECT * FROM generate_series(1, 3)",
		"SELECT generate_subscripts(ARRAY[1, 2], 1)",
		"WITH recent AS (SELECT relname FROM pg_class) SELECT * FROM recent",
		"SELECT row_number() OVER (ORDER BY oid) FROM pg_class",
		"SELECT 1 UNION ALL SELECT 2",
		"SELECT * FROM mcp_orders WHERE customer_id = $1 AND amount > $2",
		"SELECT 1;",
		"SELECT now() AT TIME ZONE 'UTC'",
		"SELECT 'a_b' LIKE 'a#_b' ESCAPE '#'",
		"SELECT 'a_b' NOT LIKE 'a#_b' ESCAPE '#'",
		"SELECT 'abc' SIMILAR TO 'a%'",
		"SELECT (DATE '2026-01-01', DATE '2026-02-01') OVERLAPS (DATE '2026-01-15', DATE '2026-03-01')",
		"SELECT COLLATION FOR ('a')",
		"SELECT 'a' IS NORMALIZED",
		"SELECT * FROM t TABLESAMPLE SYSTEM (10)",
		"SELECT * FROM t TABLESAMPLE bernoulli (10)",
		"SELECT * FROM t TABLESAMPLE pg_catalog.system (10)",
		"SELECT oid(5::bigint), name('x'::text)",
	}
	for _, sql := range accepted {
		if _, err := CheckRead(sql); err != nil {
			t.Errorf("rejected %q: %v", sql, err)
		}
	}
}

func TestCheckReadRejects(t *testing.T) {
	rejected := []string{
		"ROLLBACK; DROP TABLE customers;",
		"SELECT 1; SELECT 2",
		"",
		"   ",
		"-- only a comment",
		"UPDATE t SET a = 1",
		"INSERT INTO t VALUES (1)",
		"DELETE FROM t",
		"MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
		"WITH gone AS (DELETE FROM t RETURNING *) SELECT * FROM gone",
		"WITH added AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM added",
		"SELECT * INTO copy_t FROM t",
		"SELECT * FROM t FOR UPDATE",
		"SELECT * FROM t FOR SHARE",
		"SELECT pg_terminate_backend(1)",
		"SELECT set_config('a.b', '1', false)",
		"SELECT pg_sleep(1)",
		"SELECT pg_read_file('postgresql.conf')",
		"SELECT hypopg_create_index('CREATE INDEX ON t (a)')",
		"SELECT pg_current_xact_id()",
		"SELECT setseed(0.5)",
		"SELECT ts_stat('SELECT 1')",
		"SELECT ts_rewrite('a'::tsquery, 'SELECT 1')",
		"SELECT random()",
		"SELECT random(1, 10)",
		"SELECT random_normal()",
		"SELECT crypt('a', 'b')",
		"SELECT public.lower('A')",
		"SELECT other.pg_catalog.lower('A')",
		"SELECT pg_catalog.pg_sleep(1)",
		"EXPLAIN ANALYZE DELETE FROM t",
		"EXPLAIN (ANALYZE) UPDATE t SET a = 1",
		"EXPLAIN CREATE TABLE x AS SELECT 1",
		"EXPLAIN EXECUTE p",
		"EXPLAIN DECLARE c CURSOR FOR SELECT 1",
		"EXPLAIN (FOO) SELECT 1",
		"BEGIN",
		"COMMIT",
		"ROLLBACK",
		"SAVEPOINT s",
		"SET multigres.unsafe_connection = on",
		"SET statement_timeout = 0",
		"COPY t TO PROGRAM 'id'",
		"COPY (SELECT 1) TO STDOUT",
		"CREATE EXTENSION hypopg",
		"DROP TABLE t",
		"DO $$ BEGIN END $$",
		"CALL p()",
		"VACUUM t",
		"PREPARE p AS SELECT 1",
		"SELECT * FROM t WHERE a = (SELECT pg_terminate_backend(1))",
		"SELECT * FROM t ORDER BY pg_terminate_backend(1)",
		"SELECT * FROM t, LATERAL (SELECT pg_terminate_backend(1)) x",
		"WITH x AS (SELECT pg_terminate_backend(1)) SELECT * FROM x",
		"SELECT * FROM pg_terminate_backend(1)",
		"SELECT * FROM ROWS FROM (unnest(ARRAY[1]), pg_terminate_backend(1)) WITH ORDINALITY AS x",
		"SELECT * FROM JSON_TABLE('{}'::jsonb, '$' COLUMNS (a text PATH '$.a' DEFAULT pg_terminate_backend(1)::text ON EMPTY))",
		"SELECT * FROM XMLTABLE('/a' PASSING '<a/>' COLUMNS a text PATH 'a' DEFAULT pg_terminate_backend(1))",
		"SELECT * FROM t TABLESAMPLE SYSTEM (1) REPEATABLE (pg_terminate_backend(1)::int)",
		"SELECT * FROM t TABLESAMPLE system_rows (10)",
		"SELECT * FROM t TABLESAMPLE public.system (10)",
		"SELECT * FROM t TABLESAMPLE postgres.pg_catalog.system (10)",
		`SELECT * FROM t TABLESAMPLE "SYSTEM" (10)`,
		"SELECT count(*) FILTER (WHERE pg_terminate_backend(1)) FROM t",
		"SELECT 1 UNION SELECT pg_terminate_backend(1)",
		"SELECT * FROM t GROUP BY a HAVING pg_terminate_backend(1)",
		"SELECT ARRAY[pg_terminate_backend(1)]",
		"SELECT CAST(pg_terminate_backend(1) AS text)",
		"SELECT COALESCE(pg_terminate_backend(1), true)",
		"SELECT CASE WHEN true THEN pg_terminate_backend(1) END",
		"SELECT * FROM t WHERE a IN (VALUES (pg_terminate_backend(1)))",
		"SELECT lower(pg_terminate_backend(1)::text)",
		"SELECT pg_catalog.position('a', 'b')",
	}
	for _, sql := range rejected {
		if _, err := CheckRead(sql); err == nil {
			t.Errorf("accepted %q", sql)
		}
	}
}

func TestCheckedReportsNamesTheRewriteLeavesUnqualified(t *testing.T) {
	cases := map[string]string{
		"SELECT TRIM(both ' ' from a), b AT TIME ZONE 'UTC', pg_catalog.ltrim(c), pg_catalog.abs(d), lower(e) FROM t": "btrim,lower,ltrim,timezone",
		"EXPLAIN (ANALYZE) SELECT (a, b) OVERLAPS (c, d), COLLATION FOR (e) FROM t":                                   "overlaps,pg_collation_for",
		"SELECT EXTRACT(year FROM a), SUBSTRING(b FROM 1 FOR 2), pg_catalog.upper(c) FROM t":                          "",
		`SELECT "extract"('year', a) FROM t`:                                                                          "extract",
		"SELECT overlay(a, 'x', 1), SUBSTRING(b, 1, 2) FROM t":                                                        "overlay,substring",
		"SELECT g, generate_subscripts(ARRAY[1, 2], 1) FROM generate_series(1, 3) AS g":                               "generate_series,generate_subscripts",
		"SELECT * FROM t TABLESAMPLE system (10)":                                                                     "",
	}
	for sql, want := range cases {
		checked, err := CheckRead(sql)
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		if got := strings.Join(checked.UnqualifiedFunctions(), ","); got != want {
			t.Errorf("%q: unqualified functions %q, want %q", sql, got, want)
		}
	}
}

func TestCheckedReportsFieldAndColumnNamesPostgresMayCall(t *testing.T) {
	cases := map[string]string{
		"SELECT (0).pg_terminate_backend":                               "pg_terminate_backend",
		"SELECT f.pg_terminate_backend FROM generate_series(0, 0) AS f": "pg_terminate_backend",
		"SELECT (ARRAY[0])[1].pg_terminate_backend":                     "pg_terminate_backend",
		"SELECT ((0).abs).pg_terminate_backend":                         "abs,pg_terminate_backend",
		"SELECT (c).relnamespace.pg_terminate_backend FROM pg_class c":  "pg_terminate_backend,relnamespace",
		"SELECT c.oid, (c).relname FROM pg_class c":                     "oid,relname",
		"SELECT postgres.pg_catalog.pg_class.relname FROM pg_class":     "relname",
		"SELECT relname, c.* FROM pg_class c":                           "",
	}
	for sql, want := range cases {
		checked, err := CheckRead(sql)
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		if got := strings.Join(checked.FieldNames(), ","); got != want {
			t.Errorf("%q: field names %q, want %q", sql, got, want)
		}
	}
}

func TestPrefixAdviceComesFromTheStatement(t *testing.T) {
	cases := []struct {
		sql, name string
		fixed     bool
	}{
		{"SELECT abs(a) FROM t", "abs", true},
		{`SELECT "extract"('year', a) FROM t`, "extract", true},
		{"SELECT btrim(a) FROM t", "btrim", false},
		{"SELECT SUBSTRING(a, 1, 2) FROM t", "substring", false},
	}
	for _, c := range cases {
		checked, err := CheckRead(c.sql)
		if err != nil {
			t.Fatalf("%q: %v", c.sql, err)
		}
		if got := checked.IsFixedByPrefix(c.name); got != c.fixed {
			t.Errorf("%q: writing %s with the pg_catalog. prefix makes it pass: %v, want %v", c.sql, c.name, got, c.fixed)
		}
	}
}

func TestRejectedFunctionNameIsNamedWithoutItsArguments(t *testing.T) {
	elements := make([]string, 12000)
	for i := range elements {
		elements[i] = "0"
	}
	_, err := CheckRead("SELECT postgres.pg_catalog.array_length(ARRAY[" + strings.Join(elements, ", ") + "], 1)")
	if err == nil || err.Error() != "function name postgres.pg_catalog.array_length is not allowed" {
		t.Fatalf("got %v", err)
	}
}

func TestCheckedReportsUnqualifiedFunctionsAndPlaceholders(t *testing.T) {
	checked, err := CheckRead("SELECT lower(a), pg_catalog.upper(b), abs($1) FROM t WHERE c = $2")
	if err != nil {
		t.Fatal(err)
	}
	names := strings.Join(checked.UnqualifiedFunctions(), ",")
	if names != "abs,lower" {
		t.Fatalf("unqualified functions %q", names)
	}
	if checked.Placeholders() != 2 {
		t.Fatalf("placeholders %d", checked.Placeholders())
	}
	if !checked.IsSelect() {
		t.Fatal("expected select")
	}
	show, err := CheckRead("SHOW work_mem")
	if err != nil {
		t.Fatal(err)
	}
	if show.IsSelect() || show.Placeholders() != 0 {
		t.Fatalf("show reported select=%v placeholders=%d", show.IsSelect(), show.Placeholders())
	}
}

func TestGenericPlanTextComesFromTree(t *testing.T) {
	checked, err := CheckRead("SELECT /* marker */ 1")
	if err != nil {
		t.Fatal(err)
	}
	text, _, err := checked.GenericPlanText(false)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text, "marker") {
		t.Fatalf("model text leaked into generic plan text: %q", text)
	}
	if !strings.HasPrefix(text, "EXPLAIN (GENERIC_PLAN) ") {
		t.Fatalf("prefix missing: %q", text)
	}
	statements, err := parser.ParseSQL(text)
	if err != nil || len(statements) != 1 {
		t.Fatalf("generic plan text is not one statement: %q %v", text, err)
	}
}

func TestGenericPlanRoundTripKeepsMeaning(t *testing.T) {
	inputs := []string{
		"SELECT COUNT(*) FROM mcp_orders WHERE customer_id = $1 AND amount > $2",
		"SELECT o.id FROM mcp_orders AS o INNER JOIN mcp_customers AS c ON o.customer_id = c.id WHERE c.name LIKE $1",
		"SELECT name FROM mcp_customers WHERE name LIKE $1 || '%' ORDER BY name LIMIT $2",
		"SELECT customer_id, sum(amount) FROM mcp_orders GROUP BY customer_id HAVING sum(amount) > $1",
		"SELECT * FROM mcp_orders WHERE id IN (SELECT order_id FROM mcp_items WHERE qty > $1)",
		"WITH recent AS (SELECT * FROM mcp_orders WHERE created_at > now() - $1::interval) SELECT count(*) FROM recent",
		"SELECT CURRENT_DATE, TRIM(both ' ' from name), CAST(id AS text), ARRAY[1, 2] FROM mcp_customers WHERE id = $1",
		"SELECT EXTRACT(year FROM created_at) FROM mcp_orders WHERE id = $1",
	}
	for _, sql := range inputs {
		checked, err := CheckRead(sql)
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		text, _, err := checked.GenericPlanText(true)
		if err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		inner := strings.TrimPrefix(text, "EXPLAIN (GENERIC_PLAN, FORMAT JSON) ")
		again, err := CheckRead(inner)
		if err != nil {
			t.Fatalf("round trip of %q failed the guard: %q %v", sql, inner, err)
		}
		if again.Placeholders() != checked.Placeholders() {
			t.Fatalf("placeholder count changed for %q: %q", sql, inner)
		}
		if again.tree.SqlString() != checked.tree.SqlString() {
			t.Fatalf("round trip changed meaning of %q:\n%s\n%s", sql, checked.tree.SqlString(), again.tree.SqlString())
		}
	}
}

func TestStatementsThatCrashTheParserAreRefusedWithTheFormItReads(t *testing.T) {
	cases := []struct {
		name, crashes, reads string
		onlyRewritten        bool
	}{
		{name: "COLLATE before IS NOT NULL", crashes: `SELECT name COLLATE "C" IS NOT NULL FROM t`, reads: `SELECT (name COLLATE "C") IS NOT NULL FROM t`},
		{name: "COLLATE before IS TRUE", crashes: `SELECT 1 FROM t WHERE name COLLATE "C" IS TRUE`, reads: `SELECT 1 FROM t WHERE (name COLLATE "C") IS TRUE`},
		{name: "COLLATE as a named argument", crashes: `SELECT lower(x => name COLLATE "C") FROM t`, reads: `SELECT lower(x => (name COLLATE "C")) FROM t`},
		{name: "IS JSON as a join condition", crashes: "SELECT 1 FROM t JOIN u ON t.doc IS JSON", reads: "SELECT 1 FROM t JOIN u ON (t.doc IS JSON)"},
		{name: "IS JSON before IS NULL", crashes: "SELECT doc IS JSON IS NULL FROM t", reads: "SELECT (doc IS JSON) IS NULL FROM t"},
		{name: "IS NOT JSON before IS NULL", crashes: "SELECT doc IS NOT JSON IS NULL FROM t", reads: "SELECT (doc IS NOT JSON) IS NULL FROM t", onlyRewritten: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, readErr := CheckRead(c.crashes)
			assertParserCrash(t, "CheckRead", readErr)
			if _, writeErr := CheckWrite(c.crashes); !c.onlyRewritten {
				assertParserCrash(t, "CheckWrite", writeErr)
			} else if writeErr != nil {
				t.Errorf("CheckWrite rejected %q: %v", c.crashes, writeErr)
			}
			if _, err := CheckRead(c.reads); err != nil {
				t.Errorf("CheckRead rejected %q: %v", c.reads, err)
			}
			if _, err := CheckWrite(c.reads); err != nil {
				t.Errorf("CheckWrite rejected %q: %v", c.reads, err)
			}
		})
	}
}

func assertParserCrash(t *testing.T, check string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s accepted the statement", check)
		return
	}
	for _, part := range []string{"PostgreSQL itself may accept", "If it has a COLLATE or IS JSON expression without parentheses", `(name COLLATE "C") IS NULL`, "ExpressionType"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("%s does not say %q: %v", check, part, err)
		}
	}
}

func TestStatementsNestedTooDeepAreRefusedAndLongOnesAreNot(t *testing.T) {
	const levelsAroundTheChain = 5
	atLimit := "SELECT 1" + strings.Repeat("+1", maxTreeLevels-levelsAroundTheChain)
	if _, err := CheckWrite(atLimit); err != nil {
		t.Errorf("CheckWrite rejected a tree of %d levels: %v", maxTreeLevels, err)
	}
	long := "INSERT INTO t VALUES (1)" + strings.Repeat(",(1)", 2*maxTreeLevels)
	if _, err := CheckWrite(long); err != nil {
		t.Errorf("CheckWrite rejected a long list of rows: %v", err)
	}
	deep := map[string]string{
		"operators":  atLimit + "+1",
		"OR":         "SELECT 1 FROM t WHERE a = 0" + strings.Repeat(" OR a = 1", maxTreeLevels/2),
		"subqueries": strings.Repeat("(SELECT ", maxTreeLevels) + "1" + strings.Repeat(")", maxTreeLevels),
	}
	for name, sql := range deep {
		_, readErr := CheckRead(sql)
		_, writeErr := CheckWrite(sql)
		for check, err := range map[string]error{"CheckRead": readErr, "CheckWrite": writeErr} {
			if err == nil || !strings.Contains(err.Error(), "nested more than 100000 levels deep") || !strings.Contains(err.Error(), "write a long chain of OR as IN or = ANY") {
				t.Errorf("%s of too many %s: %v", check, name, err)
			}
		}
	}
}

func TestVerifyOneReadStatementRejectsSmuggledStatements(t *testing.T) {
	if _, err := verifyOneReadStatement("SELECT 1; SELECT 2"); err == nil {
		t.Error("accepted two statements")
	}
	if _, err := verifyOneReadStatement("SELECT 1"); err != nil {
		t.Fatal(err)
	}
}

func TestCheckWrite(t *testing.T) {
	accepted := []string{
		"INSERT INTO t VALUES (1)",
		"UPDATE t SET a = 1",
		"DELETE FROM t WHERE a = 1",
		"CREATE TABLE t2 (a int)",
		"CREATE INDEX ON t (a)",
		"SET LOCAL work_mem = '64MB'",
		"SELECT set_config('work_mem', '64MB', true)",
		"SELECT pg_catalog.set_config('work_mem', '64MB', true)",
		"SELECT pg_terminate_backend(1)",
		"DECLARE c CURSOR FOR SELECT 1",
		"ANALYZE t",
		"SELECT pg_create_logical_replication_slot('s', 'pgoutput')",
		"SELECT pg_create_physical_replication_slot('s', false, false)",
		"SELECT pg_catalog.pg_create_logical_replication_slot('s', 'pgoutput', temporary => false)",
		"INSERT INTO t SELECT a FROM t TABLESAMPLE system_rows (10)",
		"UPDATE t SET a = s.a FROM s WHERE t.b = (s.c).d",
		"UPDATE t SET a = s.setseed_at FROM s",
	}
	for _, sql := range accepted {
		checked, err := CheckWrite(sql)
		if err != nil {
			t.Errorf("rejected %q: %v", sql, err)
			continue
		}
		if checked.Text() != sql {
			t.Errorf("text changed: %q", checked.Text())
		}
	}
	rejected := []string{
		"",
		"INSERT INTO t VALUES (1); DROP TABLE t",
		"BEGIN",
		"COMMIT",
		"ROLLBACK",
		"SAVEPOINT s",
		"SET work_mem = '64MB'",
		"SET SESSION work_mem = '64MB'",
		"RESET work_mem",
		"RESET ALL",
		"SET LOCAL multigres.unsafe_connection = on",
		"SET multigres.unsafe_connection = on",
		"SELECT hypopg_create_index('CREATE INDEX ON t (a)')",
		"SELECT public.hypopg_reset()",
		"CREATE TEMP TABLE tt (a int)",
		"CREATE TEMPORARY TABLE tt AS SELECT 1",
		"SELECT 1 INTO TEMP tt",
		"CREATE TEMP VIEW tv AS SELECT 1",
		"CREATE TEMP SEQUENCE ts",
		"PREPARE p AS SELECT 1",
		"LISTEN chan",
		"UNLISTEN *",
		"DECLARE c CURSOR WITH HOLD FOR SELECT 1",
		"LOAD 'auto_explain'",
		"DISCARD ALL",
		"DO $$BEGIN NULL; END$$",
		"SELECT set_config('work_mem', '64MB', false)",
		"SELECT pg_catalog.set_config('work_mem', '64MB', false)",
		"SELECT set_config('work_mem', '64MB', 1 = 1)",
		"SELECT set_config('work_mem', '64MB', $1)",
		"SELECT set_config('work_mem', '64MB')",
		"UPDATE t SET a = length(set_config('work_mem', '64MB', false))",
		"SELECT setseed(0.5)",
		"INSERT INTO t SELECT 1 FROM pg_catalog.setseed(0.5)",
		"INSERT INTO t SELECT a FROM JSON_TABLE('{}'::jsonb, '$' COLUMNS (a text PATH '$.a' DEFAULT set_config('work_mem', '64MB', false) ON EMPTY))",
		"INSERT INTO t SELECT a FROM XMLTABLE('/a' PASSING '<a/>' COLUMNS a text PATH 'a' DEFAULT set_config('work_mem', '64MB', false))",
		"INSERT INTO t SELECT a FROM t TABLESAMPLE SYSTEM (1) REPEATABLE (set_config('work_mem', '64MB', false)::int)",
		"INSERT INTO t SELECT 1 FROM ROWS FROM (unnest(ARRAY[1]), set_config('work_mem', '64MB', false)) WITH ORDINALITY AS x",
		"SELECT pg_create_physical_replication_slot('s', false, true)",
		"SELECT pg_create_logical_replication_slot('s', 'pgoutput', true)",
		"SELECT pg_catalog.pg_create_logical_replication_slot('s', 'pgoutput', temporary => true)",
		"SELECT pg_create_logical_replication_slot('s', 'pgoutput', temporary => 1 = 1)",
		"SELECT pg_create_physical_replication_slot('s', false, $1)",
		"SELECT postgres.pg_catalog.set_config('work_mem', '64MB', false)",
		"SELECT (0.5).setseed",
		"INSERT INTO t SELECT f.setseed FROM generate_series(0, 0) AS f",
		"SELECT ('CREATE INDEX ON t (a)'::text).hypopg_create_index",
	}
	for _, sql := range rejected {
		if _, err := CheckWrite(sql); err == nil {
			t.Errorf("accepted %q", sql)
		}
	}
}

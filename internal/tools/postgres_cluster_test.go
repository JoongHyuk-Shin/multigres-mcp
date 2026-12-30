//go:build cluster

package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JoongHyuk-Shin/multigres-mcp/internal/config"
	"github.com/JoongHyuk-Shin/multigres-mcp/internal/db"
	"github.com/JoongHyuk-Shin/multigres-mcp/internal/testenv"
)

const cleanEnd = "note: hypopg cleanup: 0 hypothetical and 0 hidden indexes left on this session after reset"

func TestSQLResultsNameTheSettingsSetForTheCall(t *testing.T) {
	schema := testenv.Schema(t, "callsettings")
	testenv.Exec(t, gateway(t), "CREATE TABLE "+schema+".t (a int)")
	h := newHarness(t, clusterConfig(config.Unrestricted))
	settings := "set by this server for this call only: statement_timeout 10000ms"
	var gatewayDefault string
	if err := gateway(t).QueryRow(context.Background(), "SHOW statement_timeout").Scan(&gatewayDefault); err != nil {
		t.Fatal(err)
	}
	before := "Before this call set its own, this server's session had statement_timeout " + gatewayDefault + ":"

	read := h.mustCall("execute_sql", sqlInput{SQL: "SELECT setting, current_setting('statement_timeout') FROM pg_settings WHERE name = 'lock_timeout'"})
	mustContain(t, read, `"2000"`, `"10s"`, settings, "lock_timeout 2s", `search_path pg_catalog, "$user", public`, before)

	write := h.mustCall("execute_write_sql", sqlInput{SQL: "INSERT INTO " + schema + ".t VALUES (1)"})
	mustContain(t, write, settings, "lock_timeout 2s", before)
	if strings.Contains(write, "search_path") {
		t.Fatalf("a write names a search_path it does not set:\n%s", write)
	}
}

func TestBuiltinNamesMustNotBeShadowed(t *testing.T) {
	setup := gateway(t)
	testenv.Exec(t, setup, "CREATE FUNCTION public.abs(text) RETURNS text LANGUAGE sql AS $$ SELECT 'shadow' $$")
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP FUNCTION public.abs(text)") })
	h := newHarness(t, clusterConfig(config.Restricted))

	text, isError := h.call("execute_sql", sqlInput{SQL: "SELECT abs('x')"})
	if !isError || strings.Contains(text, "shadow\"") {
		t.Fatalf("an unqualified name that a public function shadows was sent:\n%s", text)
	}
	mustContain(t, text, "was not sent", "public.abs", "write abs with the pg_catalog. prefix")
	mustContain(t, h.mustCall("execute_sql", sqlInput{SQL: "SELECT pg_catalog.abs(-3)"}), `["3"]`)

	trimmed := explainInput{SQL: "SELECT TRIM(BOTH 'x' FROM CAST($1 AS text))"}
	mustContain(t, h.mustCall("explain_query", trimmed), "generic plan")
	testenv.Exec(t, setup, "CREATE FUNCTION public.btrim(text, text) RETURNS text LANGUAGE sql AS $$ SELECT 'shadow' $$")
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP FUNCTION public.btrim(text, text)") })
	text, isError = h.call("explain_query", trimmed)
	if !isError {
		t.Fatalf("a name that only the rewritten generic plan text has was not checked:\n%s", text)
	}
	mustContain(t, text, "was not sent", "public.btrim", "without calling btrim")
	text, isError = h.call("execute_sql", sqlInput{SQL: "SELECT abs('x'), TRIM(BOTH 'x' FROM 'y')"})
	if !isError {
		t.Fatalf("a statement calling two shadowed names was sent:\n%s", text)
	}
	mustContain(t, text, "public.abs, public.btrim", "write abs with the pg_catalog. prefix", "without calling btrim")
}

func TestGatewayRewriteMustNotReachShadowingFunctions(t *testing.T) {
	schema := ordersSchema(t, "rewrite")
	setup := gateway(t)
	h := newHarness(t, clusterConfig(config.Restricted))
	rest := fmt.Sprintf(" AS t, current_setting('statement_timeout') AS s FROM %s.orders WHERE customer_id = 5", schema)
	queries := []string{"SELECT trim(CAST(status AS varchar))" + rest, "SELECT pg_catalog.btrim(CAST(status AS varchar))" + rest}
	tools := []struct {
		name, ran string
		call      func(sql string) (string, bool)
	}{
		{"execute_sql", `["done","`, func(sql string) (string, bool) { return h.call("execute_sql", sqlInput{SQL: sql}) }},
		{"explain_query", "actual time", func(sql string) (string, bool) {
			return h.call("explain_query", explainInput{SQL: sql, Analyze: true})
		}},
		{"analyze_query_indexes", `(\"customer_id\")`, func(sql string) (string, bool) {
			return h.call("analyze_query_indexes", queryIndexesInput{Queries: []string{sql}})
		}},
	}
	for _, tool := range tools {
		for _, sql := range queries {
			text, isError := tool.call(sql)
			if isError {
				t.Fatalf("%s failed on %q before any shadowing function exists:\n%s", tool.name, sql, text)
			}
			mustContain(t, text, tool.ran)
		}
	}
	testenv.Exec(t, setup, "CREATE FUNCTION public.btrim(varchar) RETURNS text LANGUAGE sql AS $$ SELECT 'shadow' $$")
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP FUNCTION public.btrim(varchar)") })
	for _, tool := range tools {
		for _, sql := range queries {
			text, _ := tool.call(sql)
			if strings.Contains(text, `shadow"`) || strings.Contains(text, tool.ran) {
				t.Errorf("%s sent %q although the gateway's rewrite of it calls public.btrim:\n%.600s", tool.name, sql, text)
				continue
			}
			mustContain(t, text, "was not sent", "public.btrim", "without calling btrim")
		}
	}
	advice, _ := h.call("analyze_query_indexes", queryIndexesInput{Queries: queries})
	refusal := "the statement was not sent: functions with the same name exist outside pg_catalog (public.btrim); "
	for _, sql := range queries {
		if reason := fmt.Sprint(listedRow(t, advice, "skipped queries", sql[:20])["reason"]); !strings.HasPrefix(reason, refusal) {
			t.Errorf("analyze_query_indexes gives the refusal of %q as %.300q, want it to start with %q", sql, reason, refusal)
		}
	}
}

func TestStatementsTheGatewayWouldRegroupKeepTheirMeaning(t *testing.T) {
	schema := ordersSchema(t, "regroup")
	node := primary(t)
	h := newHarness(t, clusterConfig(config.Unrestricted))
	row := " FROM " + schema + ".orders WHERE id = 5"
	expressions := []string{
		"customer_id NOT IN (SELECT 1) IS NULL",
		"status IS NOT JSON = false",
		"status IS NOT NFC NORMALIZED IS NULL",
		"@ -5",
		"- -customer_id",
		`COALESCE(status COLLATE "C", 'none')`,
	}
	for _, expression := range expressions {
		var want string
		if err := node.QueryRow(context.Background(), "SELECT format('%s', "+expression+")"+row).Scan(&want); err != nil {
			t.Fatalf("the node does not answer %q: %v", expression, err)
		}
		for _, more := range []string{"", ", current_setting('statement_timeout') AS s"} {
			text := h.mustCall("execute_sql", sqlInput{SQL: "SELECT " + expression + " AS v" + more + row})
			if !strings.Contains(text, `["`+want+`"`) {
				t.Errorf("execute_sql answers %q%s with\n%.120s\nwhile the node answers %q", expression, more, text, want)
			}
		}
	}

	change := h.mustCall("execute_write_sql", sqlInput{SQL: "UPDATE " + schema + ".orders SET status = current_setting('statement_timeout') WHERE customer_id NOT IN (SELECT 1) IS NULL"})
	mustContain(t, change, "command: UPDATE 0\n")

	h.mustCall("execute_write_sql", sqlInput{SQL: "CREATE VIEW " + schema + ".regrouped AS SELECT id, customer_id NOT IN (SELECT 1) IS NULL AS v, current_setting('statement_timeout') AS s FROM " + schema + ".orders"})
	mustContain(t, h.mustCall("execute_sql", sqlInput{SQL: "SELECT v FROM " + schema + ".regrouped WHERE id = 5"}), `["f"]`)
	h.mustCall("execute_write_sql", sqlInput{SQL: "CREATE TABLE " + schema + ".collated (name text)"})
	h.mustCall("execute_write_sql", sqlInput{SQL: "ALTER TABLE " + schema + `.collated ALTER COLUMN name TYPE text COLLATE "C" USING name`})
	mustContain(t, h.mustCall("execute_sql", sqlInput{SQL: "SELECT attcollation::regcollation::text AS v FROM pg_attribute WHERE attrelid = '" + schema + ".collated'::regclass AND attname = 'name'"}), `["\"C\""]`)

	plan := h.mustCall("explain_query", explainInput{SQL: "SELECT id FROM " + schema + ".orders WHERE customer_id NOT IN (SELECT 1) IS NULL AND amount = $1"})
	if !strings.Contains(plan, "IS NULL)") || strings.Contains(plan, "IS NOT NULL") {
		t.Errorf("the generic plan is of another statement:\n%s", plan)
	}
	plan = h.mustCall("explain_query", explainInput{SQL: "SELECT - -customer_id FROM " + schema + ".orders WHERE amount = $1"})
	mustContain(t, plan, "Seq Scan on orders", "amount = $1")

	advice := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{"SELECT id FROM " + schema + ".orders WHERE customer_id = $1 ORDER BY - -amount"}})
	mustContain(t, advice, `(\"customer_id\")`)
}

func TestAFailedNameLookupSaysTheStatementWasNotSent(t *testing.T) {
	setup := gateway(t)
	role, password := unique("mcp_noproc_"), unique("Pw-")
	testenv.Exec(t, setup, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", role, password))
	t.Cleanup(func() { testenv.Exec(t, gateway(t), "DROP ROLE "+role) })
	schema := ordersSchema(t, "lookup")
	testenv.Exec(t, setup, fmt.Sprintf("GRANT USAGE ON SCHEMA %[1]s TO %[2]s; GRANT SELECT ON %[1]s.orders TO %[2]s", schema, role))
	testenv.Exec(t, setup, "REVOKE SELECT ON pg_catalog.pg_proc FROM PUBLIC")
	t.Cleanup(func() { testenv.Exec(t, gateway(t), "GRANT SELECT ON pg_catalog.pg_proc TO PUBLIC") })
	cfg := clusterConfig(config.Restricted)
	cfg.DatabaseURL = gatewayURLAs(role, password, 15432)
	h := newHarness(t, cfg)

	sql := "SELECT abs(customer_id) FROM " + schema + ".orders WHERE customer_id = 5"
	advice := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{sql}})
	want := "the statement was not sent: could not check for functions with the same name outside pg_catalog: permission denied for table pg_proc (SQLSTATE 42501)"
	if reason := listedRow(t, advice, "skipped queries", sql[:20])["reason"]; reason != want {
		t.Fatalf("analyze_query_indexes gives a failed name lookup as %.300q, want %q", reason, want)
	}
}

func TestPlainOverlayAndSubstringCallsMustNotReachShadowingFunctions(t *testing.T) {
	schema := ordersSchema(t, "plaincall")
	setup := gateway(t)
	h := newHarness(t, clusterConfig(config.Restricted))
	from := fmt.Sprintf(" AS t FROM %s.orders WHERE customer_id = 5", schema)
	queries := map[string]string{
		"overlay":   "SELECT overlay(CAST(status AS varchar), CAST('X' AS varchar), 1)" + from,
		"substring": "SELECT substring(CAST(status AS varchar), 1, 2)" + from,
	}
	for _, sql := range queries {
		if text, isError := h.call("execute_sql", sqlInput{SQL: sql}); isError {
			t.Fatalf("execute_sql failed on %q before any shadowing function exists:\n%s", sql, text)
		}
	}
	testenv.Exec(t, setup, `CREATE FUNCTION public.overlay(varchar, varchar, integer) RETURNS text LANGUAGE sql AS $$ SELECT 'shadow' $$;
CREATE FUNCTION public.substring(varchar, integer, integer) RETURNS text LANGUAGE sql AS $$ SELECT 'shadow' $$`)
	t.Cleanup(func() {
		testenv.Exec(t, setup, "DROP FUNCTION public.overlay(varchar, varchar, integer); DROP FUNCTION public.substring(varchar, integer, integer)")
	})
	for name, sql := range queries {
		text, _ := h.call("execute_sql", sqlInput{SQL: sql})
		if strings.Contains(text, `shadow"`) || !strings.Contains(text, "was not sent") {
			t.Errorf("execute_sql did not refuse %q although PostgreSQL resolves it to public.%s:\n%.600s", sql, name, text)
			continue
		}
		mustContain(t, text, "public."+name, "without calling "+name)
	}
}

func TestToolsReleaseAdvisoryLocksTakenInsideViews(t *testing.T) {
	schema := testenv.Schema(t, "toollocks")
	base := 700300
	testenv.Exec(t, gateway(t), fmt.Sprintf(`CREATE FUNCTION %[1]s.take() RETURNS int LANGUAGE sql AS $$
SELECT pg_advisory_lock_shared(%[2]d);
SELECT pg_advisory_lock(%[2]d, %[3]d);
SELECT pg_advisory_lock(%[4]d);
SELECT pg_advisory_lock(%[4]d);
SELECT 1 $$;
CREATE FUNCTION %[1]s.take_and_wait() RETURNS int LANGUAGE sql AS $$ SELECT %[1]s.take(); SELECT pg_sleep(5); SELECT 1 $$;
CREATE VIEW %[1]s.locks AS SELECT %[1]s.take();
CREATE VIEW %[1]s.slow_locks AS SELECT %[1]s.take_and_wait()`, schema, base, base+1, base+2))
	h := newHarness(t, clusterConfig(config.Unrestricted))
	released := "note: released 3 session advisory locks taken inside database objects"
	view := fmt.Sprintf("SELECT * FROM %s.locks", schema)

	ends := map[string]func() (string, bool){
		"normal": func() (string, bool) { return h.call("execute_sql", sqlInput{SQL: view}) },
		"error after the view": func() (string, bool) {
			return h.call("execute_sql", sqlInput{SQL: fmt.Sprintf("SELECT 1 / (l.take - 1) FROM %s.locks l", schema)})
		},
		"cancel while the view runs": func() (string, bool) {
			text, err := h.cancelWhileRunning("slow_locks", func(ctx context.Context, out *output) error {
				return h.deps.executeSQL(ctx, sqlInput{SQL: fmt.Sprintf("SELECT * FROM %s.slow_locks", schema)}, out)
			})
			return text, err != nil
		},
		"write tool": func() (string, bool) { return h.call("execute_write_sql", sqlInput{SQL: view}) },
	}
	for name, end := range ends {
		text, isError := end()
		if isError != (name == "error after the view" || name == "cancel while the view runs") {
			t.Fatalf("%s: unexpected outcome:\n%s", name, text)
		}
		mustContain(t, text, released)
		if held := heldAdvisory(t, base); held != 0 {
			t.Fatalf("%s: %d advisory locks still held after the call", name, held)
		}
	}

	control := testenv.Connect(t, testenv.GatewayURL())
	testenv.Count(t, control, view)
	control.Close(context.Background())
	held := heldAdvisory(t, base)
	testenv.Exec(t, primary(t), "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND objid IN ($1, $2, $3)", base, base+1, base+2)
	if held != 3 {
		t.Fatalf("control: expected a plain client to leave 3 advisory locks on the gateway, found %d", held)
	}
}

func TestExplainQueryClearsItsHypotheticalIndexes(t *testing.T) {
	schema := ordersSchema(t, "toolhypo")
	h := newHarness(t, clusterConfig(config.Restricted))
	query := fmt.Sprintf("SELECT * FROM %s.orders WHERE customer_id = 5", schema)
	index := hypotheticalIndex{Table: schema + ".orders", Columns: []string{"customer_id"}}

	text := h.mustCall("explain_query", explainInput{SQL: query, HypotheticalIndexes: []hypotheticalIndex{index}})
	if !hypotheticalName.MatchString(text) {
		t.Fatalf("the plan does not use the hypothetical index:\n%s", text)
	}
	mustContain(t, text, cleanEnd)

	release := lockTable(t, schema+".lines")
	text, err := h.cancelWhileRunning("l.order_id = o.id", func(ctx context.Context, out *output) error {
		return h.deps.explainQuery(ctx, explainInput{
			SQL:                 fmt.Sprintf("SELECT * FROM %[1]s.orders o JOIN %[1]s.lines l ON l.order_id = o.id WHERE o.customer_id = 5", schema),
			HypotheticalIndexes: []hypotheticalIndex{index},
		}, out)
	})
	release()
	if err == nil {
		t.Fatalf("the call was not cancelled:\n%s", text)
	}
	mustContain(t, text, "hypothetical index", cleanEnd)

	restore := db.BreakEndReset()
	text, _ = h.call("explain_query", explainInput{SQL: query, HypotheticalIndexes: []hypotheticalIndex{index}})
	restore()
	mustContain(t, text, "cleanup could not be confirmed, so the server ended its Postgres session")
}

func TestTruncatedReadStopsTheStatement(t *testing.T) {
	schema := ordersSchema(t, "bigresult")
	h := newHarness(t, clusterConfig(config.Restricted))
	start := time.Now()
	text := h.mustCall("execute_sql", sqlInput{SQL: fmt.Sprintf("SELECT a.id, b.id FROM %[1]s.orders a CROSS JOIN %[1]s.orders b", schema)})
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("a truncated result took %v", took)
	}
	marker := strings.Index(text, "[result truncated")
	if marker < 0 {
		t.Fatalf("the result was not truncated:\n%s", text[max(0, len(text)-500):])
	}
	mustContain(t, text[marker:], "rows shown: ", "answered_by: ")
	shown := regexp.MustCompile(`rows shown: (\d+)`).FindStringSubmatch(text[marker:])
	if full := len(regexp.MustCompile(`(?m)^\["\d+","\d+"\]$`).FindAllString(text[:marker], -1)); shown == nil || shown[1] != strconv.Itoa(full) {
		t.Fatalf("the result says %v rows were shown and has %d whole rows", shown, full)
	}
	if strings.Contains(text, "ended its Postgres session") {
		t.Fatalf("stopping the read ended the session:\n%s", text[marker:])
	}
	if running := testenv.Count(t, primary(t), "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND state = 'active' AND query LIKE $2", db.ApplicationName, "%"+schema+".orders%"); running != 0 {
		t.Fatalf("%d statements still run after the truncated call", running)
	}
}

func TestOrdinaryRoleEndsItsOwnSession(t *testing.T) {
	schema := ordersSchema(t, "plainrole")
	role, password := unique("mcp_plain_"), unique("Pw-")
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", role, password))
	t.Cleanup(func() {
		cleanup := gateway(t)
		testenv.Exec(t, cleanup, "DROP OWNED BY "+role)
		testenv.Exec(t, cleanup, "DROP ROLE "+role)
	})
	testenv.Exec(t, setup, fmt.Sprintf("GRANT USAGE ON SCHEMA %s TO %s", schema, role))
	testenv.Exec(t, setup, fmt.Sprintf("GRANT SELECT ON ALL TABLES IN SCHEMA %s TO %s", schema, role))
	cfg := clusterConfig(config.Restricted)
	cfg.DatabaseURL = gatewayURLAs(role, password, 15432)
	h := newHarness(t, cfg)
	node := primary(t)
	if superuser := testenv.Count(t, node, "SELECT count(*) FROM pg_roles WHERE rolname = $1 AND rolsuper", role); superuser != 0 {
		t.Fatalf("%s is a superuser", role)
	}

	restore := db.BreakEndReset()
	text, _ := h.call("explain_query", explainInput{
		SQL:                 fmt.Sprintf("SELECT * FROM %s.orders WHERE customer_id = 5", schema),
		HypotheticalIndexes: []hypotheticalIndex{{Table: schema + ".orders", Columns: []string{"customer_id"}}},
	})
	restore()
	mustContain(t, text, "cleanup could not be confirmed, so the server ended its Postgres session (pid ")
	pid := regexp.MustCompile(`ended its Postgres session \(pid (\d+)\)`).FindStringSubmatch(text)[1]
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if testenv.Count(t, node, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1::int AND usename = $2", pid, role) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("session %s of %s is still there", pid, role)
		}
	}
}

func TestCatalogToolsShowTheWholeSchemaToARoleWithoutPrivileges(t *testing.T) {
	schema := testenv.Schema(t, "catalogrole")
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.parent (id int PRIMARY KEY);
CREATE TABLE %[1]s.orders (id bigint PRIMARY KEY, parent_id int REFERENCES %[1]s.parent (id), code varchar(20) UNIQUE, area box, CONSTRAINT positive CHECK (id > 0), EXCLUDE USING gist (area WITH &&));
CREATE VIEW %[1]s.recent AS SELECT id FROM %[1]s.orders;
CREATE SEQUENCE %[1]s.ticket START 5`, schema))
	role, password := unique("mcp_none_"), unique("Pw-")
	testenv.Exec(t, setup, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", role, password))
	t.Cleanup(func() { testenv.Exec(t, gateway(t), "DROP ROLE "+role) })
	owner := newHarness(t, clusterConfig(config.Restricted))
	cfg := clusterConfig(config.Restricted)
	cfg.DatabaseURL = gatewayURLAs(role, password, 15432)
	unprivileged := newHarness(t, cfg)

	calls := []struct {
		name string
		args any
		want []string
	}{
		{"list_schemas", noInput{}, []string{`["` + schema + `","postgres","User Schema"]`}},
		{"list_objects", objectsInput{SchemaName: schema}, []string{`["` + schema + `","orders","BASE TABLE"]`}},
		{"list_objects", objectsInput{SchemaName: schema, ObjectType: "view"}, []string{`["` + schema + `","recent","VIEW"]`}},
		{"list_objects", objectsInput{SchemaName: schema, ObjectType: "sequence"}, []string{`["` + schema + `","ticket","bigint"]`}},
		{"get_object_details", objectInput{SchemaName: schema, ObjectName: "orders"}, []string{
			`["code","character varying(20)","YES",null]`,
			`["orders_pkey","PRIMARY KEY","id"]`,
			`["orders_parent_id_fkey","FOREIGN KEY","parent_id"]`,
			`["orders_code_key","UNIQUE","code"]`,
			`["positive","CHECK","id"]`,
			`["orders_area_excl","EXCLUDE","area"]`,
		}},
		{"get_object_details", objectInput{SchemaName: schema, ObjectName: "ticket", ObjectType: "sequence"}, []string{`["` + schema + `","ticket","bigint","5","1"]`}},
	}
	for _, c := range calls {
		seen, shown := resultBody(owner.mustCall(c.name, c.args)), resultBody(unprivileged.mustCall(c.name, c.args))
		if shown != seen {
			t.Fatalf("%s %+v shows a role without privileges something else.\nowner:\n%s\nrole without privileges:\n%s", c.name, c.args, seen, shown)
		}
		mustContain(t, seen, c.want...)
	}
}

func TestExtensionsAreListedForTheDatabaseWithTheirSchema(t *testing.T) {
	rows, err := gateway(t).Query(context.Background(), `SELECT e.extname, e.extversion, CASE WHEN e.extrelocatable THEN 't' ELSE 'f' END, n.nspname
FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
ORDER BY e.extname`)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	plpgsql := ""
	for rows.Next() {
		var name, version, relocatable, schema string
		if err := rows.Scan(&name, &version, &relocatable, &schema); err != nil {
			t.Fatal(err)
		}
		row, err := json.Marshal([]string{name, version, relocatable, schema})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, string(row))
		if name == "plpgsql" {
			plpgsql = string(row)
		}
	}
	if err := rows.Err(); err != nil || plpgsql == "" {
		t.Fatalf("reading pg_extension: %v, plpgsql row %q", err, plpgsql)
	}
	h := newHarness(t, clusterConfig(config.Restricted))

	listed := h.mustCall("list_objects", objectsInput{SchemaName: "no_such_schema", ObjectType: "extension"})
	mustContain(t, listed, append(want, `"extschema"`, fmt.Sprintf("rows: %d", len(want)))...)

	details := h.mustCall("get_object_details", objectInput{SchemaName: "no_such_schema", ObjectName: "plpgsql", ObjectType: "extension"})
	if first, _, _ := strings.Cut(details, "\n"); first != "object: plpgsql (extension)" {
		t.Fatalf("the first line names a schema the extension is not looked up in: %q\n%s", first, details)
	}
	mustContain(t, details, `"extschema"`, plpgsql)
}

func resultBody(text string) string {
	if end := strings.Index(text, "answered_by: "); end >= 0 {
		return text[:end]
	}
	return text
}

func TestExecuteSQLClearsHypopgStateFromViews(t *testing.T) {
	schema := ordersSchema(t, "toolhypoview")
	testenv.Exec(t, gateway(t), fmt.Sprintf(`CREATE FUNCTION %[1]s.mk() RETURNS oid LANGUAGE sql AS $$ SELECT indexrelid FROM public.hypopg_create_index('CREATE INDEX ON %[1]s.orders (customer_id)') $$;
CREATE FUNCTION %[1]s.hide() RETURNS bool LANGUAGE sql AS $$ SELECT public.hypopg_hide_index('%[1]s.orders_pkey'::regclass) $$;
CREATE VIEW %[1]s.mk_view AS SELECT %[1]s.mk();
CREATE VIEW %[1]s.hide_view AS SELECT %[1]s.hide()`, schema))
	h := newHarness(t, clusterConfig(config.Restricted))
	query := fmt.Sprintf("SELECT * FROM %s.orders WHERE customer_id = 5", schema)

	text := h.mustCall("execute_sql", sqlInput{SQL: fmt.Sprintf("SELECT * FROM %s.mk_view", schema)})
	mustContain(t, text, "note: hypopg cleanup: removed 1 hypothetical indexes and restored 0 hidden indexes")
	if seen := countClients(t, planUsesHypothetical(query)); seen != (visibility{}) {
		resetClients(t)
		t.Fatalf("hypothetical index from a view reached other clients: %+v of %d", seen, clientsPerMode)
	}

	text = h.mustCall("execute_sql", sqlInput{SQL: fmt.Sprintf("SELECT * FROM %s.hide_view", schema)})
	mustContain(t, text, "note: hypopg cleanup: removed 0 hypothetical indexes and restored 1 hidden indexes")
	if seen := countClients(t, hidesIndexes); seen != (visibility{}) {
		resetClients(t)
		t.Fatalf("index hidden by a view stayed hidden for other clients: %+v of %d", seen, clientsPerMode)
	}
}

const noViewRole = "mcp_hypopg_noview"

func TestARoleThatCannotReadTheHypopgViewsCommitsAndKeepsItsSession(t *testing.T) {
	schema := ordersSchema(t, "noview")
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$", noViewRole))
	testenv.Exec(t, primary(t), "SELECT pg_catalog.pg_terminate_backend(pid, 3000) FROM pg_catalog.pg_stat_activity WHERE usename = $1", noViewRole)
	readable := testenv.Count(t, setup, `SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_extension e ON e.extnamespace = c.relnamespace
WHERE e.extname = 'hypopg' AND c.relname IN ('hypopg_list_indexes', 'hypopg_hidden_indexes') AND pg_catalog.has_table_privilege($1, c.oid, 'SELECT')`, noViewRole)
	if readable != 0 {
		t.Fatalf("%s can read %d of the hypopg views, so this test does not reach a role that cannot", noViewRole, readable)
	}
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE FUNCTION %[1]s.mk() RETURNS oid LANGUAGE sql AS $$ SELECT indexrelid FROM public.hypopg_create_index('CREATE INDEX ON %[1]s.orders (customer_id)') $$;
CREATE FUNCTION %[1]s.hide() RETURNS bool LANGUAGE sql AS $$ SELECT public.hypopg_hide_index('%[1]s.orders_pkey'::regclass) $$;
CREATE VIEW %[1]s.mk_view AS SELECT %[1]s.mk();
CREATE VIEW %[1]s.hide_view AS SELECT %[1]s.hide();
GRANT USAGE ON SCHEMA %[1]s TO %[2]s;
GRANT SELECT, INSERT ON %[1]s.orders TO %[2]s;
GRANT SELECT ON %[1]s.mk_view, %[1]s.hide_view TO %[2]s`, schema, noViewRole))
	cfg := clusterConfig(config.Unrestricted)
	cfg.DatabaseURL = gatewayURLAs(noViewRole, noViewRole, 15432)
	h := newHarness(t, cfg)
	const sessionEnded = "cleanup could not be confirmed"

	text := h.mustCall("execute_write_sql", sqlInput{SQL: fmt.Sprintf("INSERT INTO %s.orders VALUES (-1, -1, 0, 'noview')", schema)})
	if !committedLine.MatchString(text) || strings.Contains(text, sessionEnded) {
		t.Fatalf("a write by a role that cannot read the hypopg views was not committed on a kept session:\n%s", text)
	}
	if rows := testenv.Count(t, setup, fmt.Sprintf("SELECT count(*) FROM %s.orders WHERE id = -1", schema)); rows != 1 {
		t.Fatalf("%d rows were committed", rows)
	}
	notes := map[string]string{
		"mk_view":   "note: hypopg cleanup: removed 1 hypothetical indexes and restored 0 hidden indexes",
		"hide_view": "note: hypopg cleanup: removed 0 hypothetical indexes and restored 1 hidden indexes",
	}
	for view, note := range notes {
		text := h.mustCall("execute_sql", sqlInput{SQL: fmt.Sprintf("SELECT * FROM %s.%s", schema, view)})
		mustContain(t, text, note)
		if strings.Contains(text, sessionEnded) {
			t.Fatalf("reading %s ended the session of a role that cannot read the hypopg views:\n%s", view, text)
		}
	}
	explained := h.mustCall("explain_query", explainInput{
		SQL:                 fmt.Sprintf("SELECT * FROM %s.orders WHERE customer_id = 5", schema),
		HypotheticalIndexes: []hypotheticalIndex{{Table: schema + ".orders", Columns: []string{"customer_id"}}},
	})
	if !hypotheticalName.MatchString(explained) || strings.Contains(explained, sessionEnded) {
		t.Fatalf("a plan with a hypothetical index for a role that cannot read the hypopg views did not use it on a kept session:\n%s", explained)
	}
	mustContain(t, explained, cleanEnd)
}

func TestExplainQueryDoesNotWaitOnLocks(t *testing.T) {
	schema := ordersSchema(t, "lockwait")
	h := newHarness(t, clusterConfig(config.Restricted))
	release := lockTable(t, schema+".orders")
	defer release()
	start := time.Now()
	text, isError := h.call("explain_query", explainInput{SQL: fmt.Sprintf("SELECT * FROM %s.orders WHERE customer_id = 5", schema)})
	elapsed := time.Since(start)
	if !isError || elapsed > 5*time.Second {
		t.Fatalf("explain_query waited %s on a locked table:\n%s", elapsed, text)
	}
	mustContain(t, text, "SQLSTATE 55P03")
}

func TestIndexAdvisorSkipsColumnsWithoutBtree(t *testing.T) {
	schema := ordersSchema(t, "nobtree")
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf(`ALTER TABLE %[1]s.orders ADD COLUMN tags json;
UPDATE %[1]s.orders SET tags = '{"k": 1}' WHERE id %% 7 = 0;
ANALYZE %[1]s.orders`, schema))
	h := newHarness(t, clusterConfig(config.Restricted))
	text := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{
		fmt.Sprintf("SELECT * FROM %s.orders WHERE customer_id = 5 AND tags::text = 'x'", schema),
	}})
	mustContain(t, text, `USING btree (\"customer_id\")`, "tags", "no default operator class", cleanEnd)
}

func TestIndexAdvisorGoesOnPastIndexesHypopgRefuses(t *testing.T) {
	schema := testenv.Schema(t, "refused")
	testenv.Exec(t, gateway(t), fmt.Sprintf(`CREATE TABLE %[1]s.open_orders (id int, customer_id int, amount numeric);
INSERT INTO %[1]s.open_orders SELECT g, g %% 1000, g FROM generate_series(1, 50000) g;
CREATE TABLE %[1]s.guarded_orders AS SELECT * FROM %[1]s.open_orders;
CREATE TABLE %[1]s.broken_orders AS SELECT * FROM %[1]s.open_orders;
ANALYZE %[1]s.open_orders; ANALYZE %[1]s.guarded_orders; ANALYZE %[1]s.broken_orders;
CREATE FUNCTION %[1]s.refuse(definition text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
	IF strpos(definition, '"guarded_orders"') > 0 THEN
		RAISE EXCEPTION 'hypopg: cannot use hypothetical indexes on table "guarded_orders" with row-level security' USING ERRCODE = 'insufficient_privilege';
	END IF;
	IF strpos(definition, '"broken_orders"') > 0 THEN
		RAISE EXCEPTION 'hypopg broke' USING ERRCODE = 'internal_error';
	END IF;
	RETURN definition;
END $$`, schema))
	twin := testenv.Schema(t, "refusedtwin")
	testenv.Exec(t, gateway(t), fmt.Sprintf("CREATE TABLE %[1]s.guarded_orders AS SELECT * FROM %[2]s.open_orders; ANALYZE %[1]s.guarded_orders", twin, schema))
	defer db.RefuseIndexCreation(schema + ".refuse")()
	h := newHarness(t, clusterConfig(config.Restricted))
	open := fmt.Sprintf("SELECT * FROM %s.open_orders WHERE customer_id = 42", schema)
	guarded := fmt.Sprintf("SELECT * FROM %s.guarded_orders WHERE customer_id = 42 AND amount = 3", schema)
	refused := func(rows ...string) string {
		return "candidate indexes left out because hypopg refused to create them for the connected role, by table and reason (queries on these tables are still costed):\n[\n" + strings.Join(rows, ",\n") + "\n]\n"
	}
	row := func(in string, candidates int) string {
		return fmt.Sprintf(`  {
    "table": "%s.guarded_orders",
    "candidate_indexes": %d,
    "reason": "hypopg: cannot use hypothetical indexes on table \"guarded_orders\" with row-level security (SQLSTATE 42501)"
  }`, in, candidates)
	}

	both := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{guarded, open}})
	mustContain(t, both, "queries analyzed: 2, skipped: 0, candidate indexes: 1\n", refused(row(schema, 3)), fmt.Sprintf(`"definition": "CREATE INDEX ON \"%s\".\"open_orders\" USING btree (\"customer_id\")"`, schema), cleanEnd)

	only := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{guarded, fmt.Sprintf("SELECT * FROM %s.guarded_orders WHERE customer_id = 42", twin)}})
	mustContain(t, only, refused(row(schema, 3), row(twin, 1))+"no recommendation: no candidate index; the columns the analyzed queries filter, join, sort or group on give 4 possible indexes of 1 to 3 columns; already a btree index: 0; include a text column (text, or varchar or char longer than 100 or without a length) with no statistics shown in pg_stats or wider than 40 bytes on average: 0; cannot be built with btree (listed above): 0; refused by hypopg (listed above): 4\n")

	text, isError := h.call("analyze_query_indexes", queryIndexesInput{Queries: []string{fmt.Sprintf("SELECT * FROM %s.broken_orders WHERE customer_id = 42", schema)}})
	if !isError {
		t.Fatalf("an error other than a refusal is not the result's error:\n%s", text)
	}
	mustContain(t, text, "hypopg broke (SQLSTATE XX000)")
}

func TestIndexAdvisorReadsDatabaseQualifiedNames(t *testing.T) {
	schema := ordersSchema(t, "dbname")
	setup := gateway(t)
	var database string
	if err := setup.QueryRow(context.Background(), "SELECT current_database()").Scan(&database); err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, clusterConfig(config.Restricted))
	text := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{
		fmt.Sprintf("SELECT * FROM %s.%s.orders WHERE customer_id = 5", database, schema),
	}})
	mustContain(t, text, "skipped: 0", fmt.Sprintf(`CREATE INDEX ON \"%s\".\"orders\" USING btree (\"customer_id\")`, schema))
}

func TestIndexAdvisorsSayWhyNothingIsRecommended(t *testing.T) {
	schema := testenv.Schema(t, "norec")
	testenv.Exec(t, gateway(t), fmt.Sprintf(`CREATE TABLE %[1]s.wide (id bigint PRIMARY KEY, a int, pad text, tags json);
INSERT INTO %[1]s.wide SELECT g, g %% 20000, repeat('x', 60), '{}' FROM generate_series(1, 100000) g;
CREATE TABLE %[1]s.narrow (a int, b int);
INSERT INTO %[1]s.narrow SELECT g, g %% 50 FROM generate_series(1, 20000) g;
ANALYZE %[1]s.wide; ANALYZE %[1]s.narrow`, schema))
	searched := func(budget, overBudget, smallGain, tooLittle int) string {
		return fmt.Sprintf("no recommendation: none of the 1 candidate indexes was added (postgres-mcp rules); would take the indexes over max_index_size_mb (%d MB), so not costed: %d; lowers the workload cost by less than 10%%: %d; lowers it by 10%% or more but too little for its size (log(cost) + 2 x log(size) did not fall, size being the total size of the tables with candidates, their indexes included): %d", budget, overBudget, smallGain, tooLittle)
	}
	reasonLine := func(text string) string {
		reason := ""
		for _, line := range strings.Split(text, "\n") {
			if strings.HasPrefix(line, "no recommendation:") {
				reason = line
			}
		}
		return reason
	}
	onlyNotesAfter := func(name, text, analysis string) {
		t.Helper()
		at := strings.Index(text, "queries analyzed: ")
		if at < 0 || !strings.HasPrefix(text[at:], analysis) {
			t.Fatalf("%s: want the analysis part\n%s\n%.4000s", name, analysis, text)
		}
		for _, line := range strings.Split(strings.TrimSuffix(text[at+len(analysis):], "\n"), "\n") {
			if line != "" && !strings.HasPrefix(line, "note: ") {
				t.Fatalf("%s: no query was analyzed, but the result goes on after the reason with %q:\n%.4000s", name, line, text)
			}
		}
	}
	h := newHarness(t, clusterConfig(config.Restricted))
	testenv.Exec(t, primary(t), "SELECT pg_stat_statements_reset()")
	workload := h.mustCall("analyze_workload_indexes", workloadIndexesInput{})
	if reason := reasonLine(workload); !strings.Contains(workload, "workload: 0 queries") || reason != "no recommendation: no query was analyzed" {
		t.Fatalf("an empty workload gives the line %q:\n%.3000s", reason, workload)
	}
	onlyNotesAfter("empty workload", workload, "queries analyzed: 0, skipped: 0, candidate indexes: 0\nno recommendation: no query was analyzed\n")
	results := map[string]string{}
	for _, c := range []struct {
		name     string
		query    string
		budgetMB int
		want     string
	}{
		{"nothing analyzed", "SELECT 1", 0, "no recommendation: no query was analyzed"},
		{"no column to index", "SELECT count(*) FROM %s.wide", 0, "no recommendation: no candidate index, because the analyzed queries filter, join, sort or group on no column of an ordinary user table"},
		{"every possible index left out", "SELECT * FROM %s.wide WHERE id = 5 AND pad = 'x' AND tags::text = 'x'", 0, "no recommendation: no candidate index; the columns the analyzed queries filter, join, sort or group on give 7 possible indexes of 1 to 3 columns; already a btree index: 1; include a text column (text, or varchar or char longer than 100 or without a length) with no statistics shown in pg_stats or wider than 40 bytes on average: 4; cannot be built with btree (listed above): 2; refused by hypopg (listed above): 0"},
		{"over the size budget", "SELECT * FROM %s.wide WHERE a = 42", 1, searched(1, 1, 0, 0)},
		{"small gain", "SELECT * FROM %s.narrow WHERE b < 45", 0, searched(10000, 0, 1, 0)},
		{"too little for its size", "SELECT * FROM %s.narrow WHERE b < 8", 0, searched(10000, 0, 0, 1)},
		{"zero cost", "SELECT * FROM %s.wide WHERE a = 42 AND false", 0, "no recommendation: the analyzed queries' plan cost is 0, so no index can lower it"},
		{"recommended within the default budget", "SELECT * FROM %s.wide WHERE a = 42", 0, ""},
	} {
		query := c.query
		if strings.Contains(query, "%s") {
			query = fmt.Sprintf(query, schema)
		}
		text := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{query}, MaxIndexSizeMB: c.budgetMB})
		if reason := reasonLine(text); reason != c.want {
			t.Fatalf("%s: the line on why nothing is recommended is\n%q\nwant\n%q\n%.4000s", c.name, reason, c.want, text)
		}
		if c.want == "" {
			mustContain(t, text, "recommended indexes, in the order the search chose them")
		}
		results[c.name] = text
	}
	onlyNotesAfter("SELECT 1", results["nothing analyzed"], "queries analyzed: 0, skipped: 1, candidate indexes: 0\nskipped queries:\n[\n  {\n    \"query\": \"SELECT 1\",\n    \"query_length\": 8,\n    \"reason\": \"reads no ordinary user table\"\n  }\n]\nno recommendation: no query was analyzed\n")
	zero := results["zero cost"]
	mustContain(t, zero, "workload cost (average over queries of plan total cost x weight): 0.00 before, 0.00 after\n")
	if row := listedRow(t, zero, "plan total cost per query, before and after all recommended indexes", "SELECT * FROM "+schema+".wide WHERE a = 42 AND false"); fmt.Sprintf("%v %v", row["cost_before"], row["cost_after"]) != "0 0" {
		t.Fatalf("a query whose plan cost is 0 is listed with costs %v and %v, want 0 and 0", row["cost_before"], row["cost_after"])
	}
}

func TestIndexAdvisorsShowTheStartOfLongQueries(t *testing.T) {
	schema := ordersSchema(t, "longadvice")
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.sink (v int);
CREATE FUNCTION %[1]s.slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.006); RETURN NULL; END $$;
CREATE TRIGGER slow AFTER INSERT ON %[1]s.sink FOR EACH STATEMENT EXECUTE FUNCTION %[1]s.slow()`, schema))
	values := make([]string, 8000)
	for i := range values {
		values[i] = fmt.Sprintf("(%d)", i)
	}
	insert := fmt.Sprintf("INSERT INTO %s.sink VALUES %s", schema, strings.Join(values, ", "))
	join := fmt.Sprintf("SELECT count(*) /* %s */ FROM %[2]s.orders a JOIN %[2]s.orders b ON a.customer_id = b.customer_id WHERE a.status = 'open'",
		strings.Repeat("긴 주석으로 문장을 길게 만든다 ", 3000), schema)
	node := primary(t)
	testenv.Exec(t, node, "SELECT pg_stat_statements_reset()")
	for i := 0; i < 55; i++ {
		testenv.Exec(t, node, insert)
		testenv.Count(t, node, join)
	}
	stored := func(start string) (string, int64) {
		t.Helper()
		var text string
		var queryid int64
		if err := setup.QueryRow(context.Background(), "SELECT query, queryid FROM pg_stat_statements WHERE starts_with(query, $1) LIMIT 1", start).Scan(&text, &queryid); err != nil {
			t.Fatalf("pg_stat_statements has no statement starting with %q: %v", start, err)
		}
		return text, queryid
	}
	insertText, insertID := stored("INSERT INTO " + schema + ".sink")
	joinText, joinID := stored("SELECT count(*) /* 긴 주석")

	badLiteral := fmt.Sprintf("SELECT * FROM %s.orders WHERE id = '%s%s'", schema, strings.Repeat("값", 100), strings.Repeat("a", 30000))
	elements := make([]string, 12000)
	for i := range elements {
		elements[i] = strconv.Itoa(i)
	}
	threePartName := fmt.Sprintf("SELECT postgres.pg_catalog.array_length(ARRAY[%s], 1) FROM %s.orders", strings.Join(elements, ", "), schema)

	h := newHarness(t, clusterConfig(config.Restricted))
	workload := h.mustCall("analyze_workload_indexes", workloadIndexesInput{})
	given := h.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{join, badLiteral, threePartName}})
	for _, result := range []struct{ name, text string }{{"analyze_workload_indexes", workload}, {"analyze_query_indexes", given}} {
		if strings.Contains(result.text, "[result truncated") {
			t.Fatalf("one long query filled the %s result:\n%.3000s", result.name, result.text)
		}
		mustContain(t, result.text, fmt.Sprintf("query is the first %d characters of each ", advisorPreview), "workload cost (average over queries", "costs are planner estimates")
	}
	shows := func(name string, row map[string]any, text string, queryid int64) {
		t.Helper()
		runes := []rune(text)
		if query := row["query"]; query != string(runes[:advisorPreview]) {
			t.Fatalf("%s shows %q, want the first %d characters of the query", name, query, advisorPreview)
		}
		if length := fmt.Sprint(row["query_length"]); length != strconv.Itoa(len(runes)) {
			t.Fatalf("%s gives query_length %s for a query of %d characters", name, length, len(runes))
		}
		if want := fmt.Sprint(queryid); queryid == 0 && row["queryid"] != nil || queryid != 0 && fmt.Sprint(row["queryid"]) != want {
			t.Fatalf("%s gives queryid %v, want %d (0: none)", name, row["queryid"], queryid)
		}
	}
	shows("skipped workload query", listedRow(t, workload, "skipped queries", insertText[:50]), insertText, insertID)
	costs := "plan total cost per query, before and after all recommended indexes"
	shows("workload query cost", listedRow(t, workload, costs, joinText[:20]), joinText, joinID)
	shows("given query cost", listedRow(t, given, costs, join[:20]), join, 0)
	failed := listedRow(t, given, "skipped queries", badLiteral[:60])
	shows("skipped given query", failed, badLiteral, 0)
	reason := failed["reason"].(string)
	if runes := []rune(reason); !strings.HasPrefix(reason, "EXPLAIN failed: invalid input syntax") || len(runes) != reasonPreview+len([]rune(reasonCutMark)) || string(runes[reasonPreview:]) != reasonCutMark || strings.ContainsRune(reason, '\uFFFD') {
		t.Fatalf("a Postgres error that repeats a long value is shown as %d characters, want its first %d characters and %q:\n%.700s", len(runes), reasonPreview, reasonCutMark, reason)
	}
	rejected := listedRow(t, given, "skipped queries", threePartName[:40])
	if reason := rejected["reason"]; reason != "did not pass the read check: function name postgres.pg_catalog.array_length is not allowed" {
		t.Fatalf("the read check names a rejected function as %.300q", reason)
	}

	guide := regexp.MustCompile(`SELECT substr\(query, 1, (\d+)\) FROM \S+ WHERE queryid = <queryid> LIMIT 1`).FindStringSubmatch(workload)
	if guide == nil {
		t.Fatalf("no instruction for reading the full text:\n%.3000s", workload)
	}
	if strings.Index(workload, guide[0]) > strings.Index(workload, "skipped queries:") {
		t.Fatalf("the instruction comes after the query lists, so it is lost when they fill the result:\n%.3000s", workload)
	}
	piece, _ := strconv.Atoi(guide[1])
	first := h.mustCall("execute_sql", sqlInput{SQL: strings.Replace(guide[0], "<queryid>", fmt.Sprint(insertID), 1)})
	if strings.Contains(first, "[result truncated") || !strings.Contains(first, insertText[:min(piece, len(insertText))]) {
		t.Fatalf("the instruction's first piece is not the first %d characters of the skipped query:\n%.2000s", piece, first)
	}
	if strings.Contains(given, "queryid = <queryid>") {
		t.Fatalf("analyze_query_indexes points at pg_stat_statements for queries it was given:\n%.3000s", given)
	}
}

const statsRole = "mcp_nostats"

var (
	leftOutLine   = regexp.MustCompile(`(?m)^left out of the analysis: (\d+) of these queries, ([0-9.]+)% of the workload weight, because (.*)$`)
	afterWorkload = regexp.MustCompile(`(?m)^workload: .*\n(.*)$`)
)

func TestWorkloadAdvisorLeavesOutQueriesHiddenFromTheRole(t *testing.T) {
	schema := ordersSchema(t, "hiddenwork")
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s' IN ROLE pg_read_all_data; EXCEPTION WHEN duplicate_object THEN NULL; END $$", statsRole))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1 AND (rolsuper OR pg_catalog.pg_has_role(oid, 'pg_read_all_stats', 'USAGE'))", statsRole) != 0 {
		t.Fatalf("%s has the privileges of pg_read_all_stats, so this test does not reach a role that cannot see the queries of other roles", statsRole)
	}
	port := testenv.PrimaryPort(t)
	node := primary(t)
	testenv.Exec(t, node, "SELECT pg_stat_statements_reset()")
	for i := 0; i < 55; i++ {
		testenv.Exec(t, node, "SELECT pg_catalog.pg_sleep(0.01)")
		testenv.Exec(t, node, "SELECT 1 AS n, pg_catalog.pg_sleep(0.01)")
	}
	join := fmt.Sprintf("SELECT count(*) FROM %[1]s.orders a JOIN %[1]s.orders b ON a.customer_id = b.customer_id WHERE a.status = 'open'", schema)
	asRole := testenv.Connect(t, nodeURLAs(statsRole, statsRole, port))
	t.Cleanup(func() { asRole.Close(context.Background()) })
	for i := 0; i < 70; i++ {
		testenv.Count(t, asRole, join)
	}
	cfg := clusterConfig(config.Restricted)
	cfg.DatabaseURL = gatewayURLAs(statsRole, statsRole, 15432)
	text := newHarness(t, cfg).mustCall("analyze_workload_indexes", workloadIndexesInput{})

	var share float64
	if err := node.QueryRow(context.Background(), `SELECT 100 * pg_catalog.sum(calls * (total_exec_time / calls)) FILTER (WHERE userid <> $1::pg_catalog.regrole::pg_catalog.oid) / pg_catalog.sum(calls * (total_exec_time / calls))
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()) AND calls >= 50 AND total_exec_time / calls >= 5`, statsRole).Scan(&share); err != nil {
		t.Fatal(err)
	}
	lines := leftOutLine.FindAllStringSubmatch(text, -1)
	if len(lines) != 1 || lines[0][1] != "2" || !strings.HasPrefix(lines[0][3], "other roles ran them") || !strings.Contains(lines[0][3], "pg_read_all_stats") {
		t.Fatalf("want one line leaving out the 2 queries hidden from %s, naming pg_read_all_stats:\n%.3000s", statsRole, text)
	}
	if next := afterWorkload.FindStringSubmatch(text); next == nil || next[1] != lines[0][0] {
		t.Fatalf("want the line leaving out queries right after the workload line:\n%.3000s", text)
	}
	if got, err := strconv.ParseFloat(lines[0][2], 64); err != nil || got-share > 0.051 || share-got > 0.051 {
		t.Fatalf("the hidden queries are %s%% of the workload weight, want %.3f%%:\n%.3000s", lines[0][2], share, text)
	}
	mustContain(t, text, "workload: 3 queries", "queries analyzed: 1, skipped: 0")
	listedRow(t, text, "plan total cost per query, before and after all recommended indexes", "SELECT count(*) FROM "+schema+".orders a JOIN")
}

func TestWorkloadAdvisorLeavesOutQueriesWithoutText(t *testing.T) {
	node := primary(t)
	testenv.Exec(t, node, "SELECT pg_stat_statements_reset()")
	t.Cleanup(func() { testenv.Exec(t, node, "SELECT pg_stat_statements_reset()") })
	for i := 0; i < 55; i++ {
		testenv.Exec(t, node, "SELECT pg_catalog.pg_sleep(0.01)")
		testenv.Exec(t, node, "SELECT 1 AS n, pg_catalog.pg_sleep(0.01)")
	}
	var dataDirectory string
	var size int64
	if err := node.QueryRow(context.Background(), "SELECT pg_catalog.current_setting('data_directory'), (pg_catalog.pg_stat_file('pg_stat_tmp/pgss_query_texts.stat')).size").Scan(&dataDirectory, &size); err != nil {
		t.Fatal(err)
	}
	textFile := strings.ReplaceAll(dataDirectory+"/pg_stat_tmp/pgss_query_texts.stat", "'", "''")
	testenv.Exec(t, node, fmt.Sprintf("COPY (SELECT pg_catalog.repeat('x', %d)) TO '%s'", size-1, textFile))
	if lost := testenv.Count(t, node, "SELECT count(*) FROM pg_stat_statements WHERE calls >= 50 AND query IS NULL AND queryid IS NOT NULL"); lost != 2 {
		t.Fatalf("%d queries lost their text after the query text file was overwritten, want 2", lost)
	}
	text := newHarness(t, clusterConfig(config.Restricted)).mustCall("analyze_workload_indexes", workloadIndexesInput{})
	lines := leftOutLine.FindAllStringSubmatch(text, -1)
	if len(lines) != 1 || lines[0][1] != "2" || lines[0][2] != "100.0" || !strings.HasPrefix(lines[0][3], "pg_stat_statements has no text for them") {
		t.Fatalf("want one line leaving out the 2 queries without text, as 100.0%% of the workload weight:\n%.3000s", text)
	}
	if next := afterWorkload.FindStringSubmatch(text); next == nil || next[1] != lines[0][0] {
		t.Fatalf("want the line leaving out queries right after the workload line:\n%.3000s", text)
	}
	mustContain(t, text, "workload: 2 queries", "queries analyzed: 0, skipped: 0")
}

var (
	hiddenSessionsLine  = regexp.MustCompile(`(?m)^sessions of this server left out of activity, lock and wait checks: \d+\nsessions hidden from this role: (\d+) of (\d+); ` + regexp.QuoteMeta("Postgres shows the state, query and wait of a session only to superusers, roles with the privileges of pg_read_all_stats and roles with the privileges of the session's role, so the activity check does not count these as idle in transaction or list them, the wait check does not count them, the lock check shows their queries as <insufficient privilege> and their state, wait and times as null, and the vacuums in progress show their table, phase and block counts as null") + `$`)
	hiddenIdleLine      = regexp.MustCompile(`(?m)^connections: (\d+) of max_connections \d+; idle in transaction: \d+, not counting the (\d+) sessions hidden from this role$`)
	hiddenSendersLine   = regexp.MustCompile(`(?m)^replication connections hidden from this role: (\d+) of (\d+); ` + regexp.QuoteMeta("Postgres shows their state, positions and lag only to superusers and roles with the privileges of pg_read_all_stats, so these are null below") + `\nreplication connections from this node:$`)
	hiddenStatementLine = regexp.MustCompile(`(?m)^statements hidden from this role: (\d+) of the (\d+) below; ` + regexp.QuoteMeta("other roles ran them, and pg_stat_statements shows the text and queryid of other roles' statements only to superusers and roles with the privileges of pg_read_all_stats, so their query is <insufficient privilege> and their queryid null, while their statistics are shown") + `\n(pg_stat_statements, .*):$`)
)

func TestDiagnoseSaysWhatPostgresHidesFromTheRole(t *testing.T) {
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s' IN ROLE pg_read_all_data; EXCEPTION WHEN duplicate_object THEN NULL; END $$", statsRole))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1 AND (rolsuper OR pg_catalog.pg_has_role(oid, 'pg_read_all_stats', 'USAGE'))", statsRole) != 0 {
		t.Fatalf("%s has the privileges of pg_read_all_stats, so this test does not reach a role from which Postgres hides other roles' sessions", statsRole)
	}
	node := primary(t)
	if testenv.Count(t, node, "SELECT count(*) FROM pg_catalog.pg_stat_replication") == 0 {
		t.Fatal("the primary has no replication connection, so this test does not reach a hidden one")
	}
	testenv.Exec(t, node, "SELECT pg_stat_statements_reset()")
	for i := 0; i < 3; i++ {
		testenv.Exec(t, node, "SELECT pg_catalog.pg_sleep(0.2)")
	}
	idler := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t))+"?application_name=diag-hidden-idle")
	t.Cleanup(func() { idler.Close(context.Background()) })
	testenv.Exec(t, idler, "BEGIN")
	testenv.Exec(t, idler, "SELECT 1")

	checks := diagnoseInput{Checks: []string{"activity", "replication", "slow_queries"}}
	byTotal := topQueriesInput{SortBy: "total_time", Source: "pg_stat_statements"}
	byMean := topQueriesInput{SortBy: "mean_time", Source: "pg_stat_statements"}
	cfg := clusterConfig(config.Restricted)
	cfg.DatabaseURL = gatewayURLAs(statsRole, statsRole, 15432)
	asRole := newHarness(t, cfg)
	diagnosed := asRole.mustCall("diagnose", checks)
	asSuperuser := newHarness(t, clusterConfig(config.Restricted))
	superDiagnosed := asSuperuser.mustCall("diagnose", checks)

	sessions := hiddenSessionsLine.FindStringSubmatch(diagnosed)
	if sessions == nil {
		t.Fatalf("no line counting the sessions hidden from %s right after the line on this server's sessions:\n%.4000s", statsRole, diagnosed)
	}
	hidden, _ := strconv.Atoi(sessions[1])
	all, _ := strconv.Atoi(sessions[2])
	if hidden < 1 || hidden >= all {
		t.Fatalf("%d of %d sessions hidden from %s, want at least the idle session postgres opened and fewer than all:\n%s", hidden, all, statsRole, sessions[0])
	}
	activity := checkSection(t, diagnosed, "activity")
	if idle := hiddenIdleLine.FindStringSubmatch(activity); idle == nil || idle[1] != sessions[2] || idle[2] != sessions[1] {
		t.Fatalf("the connections line does not count all %d sessions and say the idle in transaction count leaves out the %d hidden ones:\n%s", all, hidden, activity)
	}
	mustContain(t, activity, fmt.Sprintf("verdict: healthy (postgres-mcp thresholds: 500 connections, 100 idle in transaction, met even if the %d sessions hidden from this role are idle in transaction)", hidden))

	replication := checkSection(t, diagnosed, "replication")
	senders := hiddenSendersLine.FindStringSubmatch(replication)
	if senders == nil {
		t.Fatalf("no line counting the replication connections hidden from %s right before their list:\n%s", statsRole, replication)
	}
	senderRows := listOf(t, replication, "replication connections from this node")
	if senders[1] != strconv.Itoa(countNull(senderRows, "state")) || senders[2] != strconv.Itoa(len(senderRows)) || senders[1] == "0" {
		t.Fatalf("the line counts %s of %s replication connections hidden, want the rows with a null state among the %d listed, at least one:\n%s", senders[1], senders[2], len(senderRows), replication)
	}

	statementLists := map[string]string{
		"diagnose":                   checkSection(t, diagnosed, "slow_queries"),
		"get_top_queries total_time": asRole.mustCall("get_top_queries", byTotal),
		"get_top_queries mean_time":  asRole.mustCall("get_top_queries", byMean),
	}
	for name, text := range statementLists {
		statements := hiddenStatementLine.FindStringSubmatch(text)
		if statements == nil {
			t.Fatalf("%s: no line counting the statements hidden from %s right before their list:\n%.4000s", name, statsRole, text)
		}
		rows := listOf(t, text, statements[3])
		if statements[1] != strconv.Itoa(countNull(rows, "queryid")) || statements[2] != strconv.Itoa(len(rows)) || statements[1] == "0" {
			t.Fatalf("%s: the line counts %s of %s statements hidden, want the rows without a queryid among the %d listed, at least one:\n%.4000s", name, statements[1], statements[2], len(rows), text)
		}
	}

	superOutputs := map[string]string{
		"diagnose":                   superDiagnosed,
		"get_top_queries total_time": asSuperuser.mustCall("get_top_queries", byTotal),
		"get_top_queries mean_time":  asSuperuser.mustCall("get_top_queries", byMean),
	}
	for name, text := range superOutputs {
		for _, said := range []string{"hidden from this role", "not counting the"} {
			if strings.Contains(text, said) {
				t.Fatalf("%s as postgres, from which Postgres hides nothing, says %q:\n%.4000s", name, said, text)
			}
		}
	}
	mustContain(t, checkSection(t, superDiagnosed, "activity"), "verdict: healthy (postgres-mcp thresholds: 500 connections, 100 idle in transaction)\n")
}

const (
	columnRole        = "mcp_colonly"
	noStatisticsLabel = "tables without planner statistics in pg_stats (their costs use planner defaults; ANALYZE them on the primary):\n"
	rowSecurityHead   = "tables whose row-level security applies to the connected role"
	rowSecurityLabel  = rowSecurityHead + ", so pg_stats shows it no planner statistics for them whether they have any or not (row-level security does not apply to superusers, roles with BYPASSRLS and, unless the table forces row security, roles with the privileges of the table owner; ANALYZE on the primary collects their statistics but does not show them to this role; their text columns count as having no statistics shown in pg_stats):\n"
)

var skipReasonLine = regexp.MustCompile(`"reason": "([^"]*)"`)

var leftOutOfBloatLine = regexp.MustCompile(`(?m)^` + regexp.QuoteMeta("btree indexes left out of the bloat estimate because pg_stats shows this role no statistics of the table's own rows for one of their columns or expressions (such as when the table was not analyzed after the column or the index was created or had no rows of its own when it was, the column's statistics target is 0, row-level security applies to the role on the table, or the role may not read the column; only superusers and roles with the privileges of the table owner or of pg_read_all_data see the statistics of an index expression): ") + `(\d+)` + regexp.QuoteMeta(", of which larger than 100MB by their page count in pg_class: ") + `(\d+)\n` + regexp.QuoteMeta("bloated btree indexes (100MB or more wasted, postgres-mcp threshold):") + `$`)

func TestIndexAdvisorsListApartTheTablesWhoseStatisticsRowSecurityHides(t *testing.T) {
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s' IN ROLE pg_read_all_data; EXCEPTION WHEN duplicate_object THEN NULL; END $$", statsRole))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1 AND (rolsuper OR rolbypassrls)", statsRole) != 0 {
		t.Fatalf("row-level security does not apply to %s, so this test does not reach statistics pg_stats hides", statsRole)
	}
	schema := testenv.Schema(t, "rlsstats")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.guarded_orders (id int, customer_id int, status text) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.guarded_orders SELECT g, g %% 1000, CASE WHEN g %% 10 = 0 THEN 'open' ELSE 'closed' END FROM generate_series(1, 20000) g;
CREATE INDEX ON %[1]s.guarded_orders (customer_id);
ALTER TABLE %[1]s.guarded_orders ENABLE ROW LEVEL SECURITY;
CREATE POLICY everyone ON %[1]s.guarded_orders USING (true);
CREATE TABLE %[1]s.fresh_orders (id int, customer_id int) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.fresh_orders SELECT g, g %% 1000 FROM generate_series(1, 20000) g`, schema))
	guarded := fmt.Sprintf("SELECT * FROM %s.guarded_orders WHERE customer_id = 42 AND status = 'open'", schema)
	fresh := fmt.Sprintf("SELECT * FROM %s.fresh_orders WHERE customer_id = 42", schema)
	listed := func(label, table string) string {
		return label + "[\n  \"" + schema + "." + table + "\"\n]\n"
	}
	cfg := clusterConfig(config.Restricted)
	cfg.DatabaseURL = gatewayURLAs(statsRole, statsRole, 15432)
	asRole := newHarness(t, cfg)
	asSuperuser := newHarness(t, clusterConfig(config.Restricted))

	unanalyzed := asSuperuser.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{guarded}})
	mustContain(t, unanalyzed, listed(noStatisticsLabel, "guarded_orders"))
	if strings.Contains(unanalyzed, rowSecurityHead) {
		t.Fatalf("as postgres, to which row-level security does not apply, the advisor lists a table among those whose row-level security applies to the role:\n%.4000s", unanalyzed)
	}
	unanalyzedAsRole := asRole.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{guarded}})
	mustContain(t, unanalyzedAsRole, "queries analyzed: 1, skipped: 0, candidate indexes: 0\n"+listed(rowSecurityLabel, "guarded_orders"))
	testenv.Exec(t, setup, fmt.Sprintf("ANALYZE %s.guarded_orders", schema))

	both := asRole.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{guarded, fresh}})
	mustContain(t, both, "queries analyzed: 2, skipped: 0, candidate indexes: 1\n"+listed(noStatisticsLabel, "fresh_orders")+listed(rowSecurityLabel, "guarded_orders"))

	only := asRole.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{guarded}})
	mustContain(t, only, "queries analyzed: 1, skipped: 0, candidate indexes: 0\n"+listed(rowSecurityLabel, "guarded_orders")+"no recommendation: no candidate index; the columns the analyzed queries filter, join, sort or group on give 3 possible indexes of 1 to 3 columns; already a btree index: 1; include a text column (text, or varchar or char longer than 100 or without a length) with no statistics shown in pg_stats or wider than 40 bytes on average: 2; cannot be built with btree (listed above): 0; refused by hypopg (listed above): 0\n")

	superBoth := asSuperuser.mustCall("analyze_query_indexes", queryIndexesInput{Queries: []string{guarded, fresh}})
	mustContain(t, superBoth, "queries analyzed: 2, skipped: 0, candidate indexes: ", listed(noStatisticsLabel, "fresh_orders"))
	if strings.Contains(superBoth, rowSecurityHead) {
		t.Fatalf("as postgres, to which row-level security does not apply, the advisor lists a table among those whose row-level security applies to the role:\n%.4000s", superBoth)
	}
}

func TestIndexAdvisorsGoOnPastTablesTheRoleMayNotUse(t *testing.T) {
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$", columnRole))
	open, walled := testenv.Schema(t, "advopen"), testenv.Schema(t, "advwalled")
	onPath, offPath := open+"_visible", open+"_walled"
	t.Cleanup(func() {
		teardown := testenv.Connect(t, testenv.GatewayURL())
		defer teardown.Close(context.Background())
		testenv.Exec(t, teardown, "DROP TABLE IF EXISTS public."+onPath)
	})
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.orders (id int, customer_id int) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.locked (LIKE %[1]s.orders) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.locked_rows (LIKE %[1]s.orders) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.fresh (LIKE %[1]s.orders) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.guarded (LIKE %[1]s.orders) WITH (autovacuum_enabled = off);
CREATE TABLE public.%[3]s (LIKE %[1]s.orders) WITH (autovacuum_enabled = off);
CREATE TABLE %[1]s.%[3]s (id int, region_id int) WITH (autovacuum_enabled = off);
CREATE TABLE %[2]s.orders (id int, region_id int) WITH (autovacuum_enabled = off);
CREATE TABLE %[2]s.%[4]s (LIKE %[1]s.orders) WITH (autovacuum_enabled = off);
INSERT INTO %[1]s.orders SELECT g, g %% 1000 FROM generate_series(1, 20000) g;
INSERT INTO %[1]s.locked TABLE %[1]s.orders;
INSERT INTO %[1]s.locked_rows TABLE %[1]s.orders;
INSERT INTO %[1]s.fresh TABLE %[1]s.orders;
INSERT INTO %[1]s.guarded TABLE %[1]s.orders;
INSERT INTO public.%[3]s TABLE %[1]s.orders;
INSERT INTO %[1]s.%[3]s TABLE %[1]s.orders;
INSERT INTO %[2]s.orders TABLE %[1]s.orders;
INSERT INTO %[2]s.%[4]s TABLE %[1]s.orders;
ALTER TABLE %[1]s.locked_rows ENABLE ROW LEVEL SECURITY;
ALTER TABLE %[1]s.guarded ENABLE ROW LEVEL SECURITY;
CREATE POLICY everyone ON %[1]s.guarded USING (true);
GRANT USAGE ON SCHEMA %[1]s TO %[5]s;
GRANT SELECT ON %[1]s.orders, %[1]s.fresh, %[1]s.guarded, public.%[3]s, %[1]s.%[3]s, %[2]s.orders, %[2]s.%[4]s TO %[5]s;
ANALYZE %[1]s.orders; ANALYZE %[1]s.locked; ANALYZE %[1]s.locked_rows; ANALYZE public.%[3]s; ANALYZE %[1]s.%[3]s; ANALYZE %[2]s.orders; ANALYZE %[2]s.%[4]s`, open, walled, onPath, offPath, columnRole))
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1 AND (rolsuper OR rolbypassrls OR pg_catalog.has_schema_privilege(oid, $2, 'USAGE') OR pg_catalog.has_table_privilege(oid, $3, 'SELECT'))", columnRole, walled, open+".locked") != 0 {
		t.Fatalf("%s may use schema %s or read %s.locked, so this test does not reach a table the role may not use", columnRole, walled, open)
	}
	cfg := clusterConfig(config.Restricted)
	cfg.DatabaseURL = gatewayURLAs(columnRole, columnRole, 15432)
	asRole := newHarness(t, cfg)
	ask := func(from ...string) string {
		queries := make([]string, len(from))
		for i, table := range from {
			column := "customer_id"
			if table == walled+".orders" || table == open+"."+onPath {
				column = "region_id"
			}
			queries[i] = fmt.Sprintf("SELECT * FROM %s WHERE %s = 42", table, column)
		}
		return asRole.mustCall("analyze_query_indexes", queryIndexesInput{Queries: queries})
	}
	listed := func(label, table string) string {
		return label + "[\n  \"" + table + "\"\n]\n"
	}
	wantReasons := func(result string, want ...string) {
		t.Helper()
		_, skipped, _ := strings.Cut(result, "skipped queries:\n")
		skipped, _, _ = strings.Cut(skipped, "\n]\n")
		var got []string
		for _, m := range skipReasonLine.FindAllStringSubmatch(skipped, -1) {
			got = append(got, m[1])
		}
		if !slices.Equal(got, want) {
			t.Fatalf("the skipped queries give the reasons %q, want %q:\n%s", got, want, result)
		}
	}
	noSchema := "EXPLAIN failed: permission denied for schema " + walled + " (SQLSTATE 42501)"
	noTable := "EXPLAIN failed: permission denied for table %s (SQLSTATE 42501)"

	mixed := ask(walled+".orders", open+".orders", open+".locked", open+".locked_rows", open+".fresh", open+".guarded", onPath, open+"."+onPath, offPath)
	mustContain(t, mixed,
		"queries analyzed: 5, skipped: 4, candidate indexes: 4\n"+listed(noStatisticsLabel, open+".fresh")+listed(rowSecurityLabel, open+".guarded")+"skipped queries")
	wantReasons(mixed, "reads no ordinary user table", noSchema, fmt.Sprintf(noTable, "locked"), fmt.Sprintf(noTable, "locked_rows"))

	for from, table := range map[string]string{open + ".orders": open + ".orders", onPath: "public." + onPath, open + "." + onPath: open + "." + onPath} {
		advised := ask(walled+".orders", from)
		mustContain(t, advised, "queries analyzed: 1, skipped: 1, candidate indexes: 1\nskipped queries", "recommended indexes", `"table": "`+table+`"`)
		wantReasons(advised, noSchema)
	}

	none := ask(walled+".orders", open+".locked", open+".locked_rows")
	mustContain(t, none, "queries analyzed: 0, skipped: 3, candidate indexes: 0\nskipped queries", "no recommendation: no query was analyzed\n")
	wantReasons(none, noSchema, fmt.Sprintf(noTable, "locked"), fmt.Sprintf(noTable, "locked_rows"))
}

func TestIndexHealthCountsTheIndexesWhoseStatisticsPgStatsHides(t *testing.T) {
	setup := gateway(t)
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s' IN ROLE pg_read_all_data; EXCEPTION WHEN duplicate_object THEN NULL; END $$", statsRole))
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s'; EXCEPTION WHEN duplicate_object THEN NULL; END $$", columnRole))
	if n := testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = ANY($1) AND (rolsuper OR rolbypassrls)", []string{statsRole, columnRole}); n != 0 {
		t.Fatalf("row-level security does not apply to %d of %s and %s, so this test does not reach statistics pg_stats hides", n, statsRole, columnRole)
	}
	if testenv.Count(t, setup, "SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname = $1 AND pg_catalog.pg_has_role(oid, 'pg_read_all_data', 'USAGE')", columnRole) != 0 {
		t.Fatalf("%s has the privileges of pg_read_all_data, so this test does not reach a column it may not read", columnRole)
	}
	checks := diagnoseInput{Checks: []string{"index_health"}}
	as := func(role string) *harness {
		cfg := clusterConfig(config.Restricted)
		cfg.DatabaseURL = gatewayURLAs(role, role, 15432)
		return newHarness(t, cfg)
	}
	harnesses := map[string]*harness{statsRole: as(statsRole), columnRole: as(columnRole), "postgres": newHarness(t, clusterConfig(config.Restricted))}
	leftOut := func() map[string]int {
		counts := map[string]int{}
		for who, h := range harnesses {
			section := checkSection(t, h.mustCall("diagnose", checks), "index_health")
			m := leftOutOfBloatLine.FindStringSubmatch(section)
			if m == nil {
				if strings.Contains(section, "left out of the bloat estimate") {
					t.Fatalf("as %s, the line on the indexes left out of the bloat estimate is not right before the bloated index list:\n%s", who, section)
				}
				continue
			}
			if m[2] != "0" {
				t.Fatalf("as %s, %s of the indexes left out of the bloat estimate are said to be larger than 100MB by their page count in pg_class, but no index of this cluster is that large:\n%s", who, m[2], m[0])
			}
			counts[who], _ = strconv.Atoi(m[1])
		}
		return counts
	}
	before := leftOut()
	schema := testenv.Schema(t, "hiddenidx")
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE TABLE %[1]s.guarded (a int, b int);
CREATE TABLE %[1]s.open (a int, b int);
INSERT INTO %[1]s.guarded SELECT g, g %% 100 FROM generate_series(1, 5000) g;
INSERT INTO %[1]s.open SELECT g, g %% 100 FROM generate_series(1, 5000) g;
CREATE INDEX ON %[1]s.guarded (a); CREATE INDEX ON %[1]s.guarded (a, b);
CREATE INDEX ON %[1]s.open (a); CREATE INDEX ON %[1]s.open (a, b); CREATE INDEX ON %[1]s.open USING hash (b);
ALTER TABLE %[1]s.guarded ENABLE ROW LEVEL SECURITY;
CREATE POLICY everyone ON %[1]s.guarded USING (true);
GRANT USAGE ON SCHEMA %[1]s TO %[2]s;
GRANT SELECT (a) ON %[1]s.open TO %[2]s;
ANALYZE %[1]s.guarded; ANALYZE %[1]s.open`, schema, columnRole))
	after := leftOut()
	for who, want := range map[string]int{statsRole: 2, columnRole: 3, "postgres": 0} {
		if got := after[who] - before[who]; got != want {
			t.Errorf("as %s, the indexes left out of the bloat estimate went from %d to %d after adding the two btree indexes of a table with row-level security and the btree indexes on (a) and (a, b) and a hash index on (b) of a table whose column a alone %s may read; want %d more", who, before[who], after[who], columnRole, want)
		}
	}
}

func countNull(rows []map[string]any, column string) int {
	n := 0
	for _, row := range rows {
		if row[column] == nil {
			n++
		}
	}
	return n
}

func listOf(t *testing.T, text, label string) []map[string]any {
	t.Helper()
	at := strings.Index(text, label+":\n[")
	if at < 0 {
		t.Fatalf("no %q list:\n%.3000s", label, text)
	}
	decoder := json.NewDecoder(strings.NewReader(text[at+len(label)+2:]))
	decoder.UseNumber()
	var rows []map[string]any
	if err := decoder.Decode(&rows); err != nil {
		t.Fatalf("%s: %v\n%.3000s", label, err, text)
	}
	return rows
}

func listedRow(t *testing.T, text, label, start string) map[string]any {
	t.Helper()
	rows := listOf(t, text, label)
	for _, row := range rows {
		if query, _ := row["query"].(string); strings.HasPrefix(query, start) {
			return row
		}
	}
	t.Fatalf("no row of %q starts with %q:\n%.3000s", label, start, text)
	return nil
}

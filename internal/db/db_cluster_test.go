//go:build cluster

package db

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/JoongHyuk-Shin/multigres-mcp/internal/sqlguard"
	"github.com/JoongHyuk-Shin/multigres-mcp/internal/testenv"
)

func singleSessionDB(t *testing.T, url string, readOnlyOption bool) *DB {
	t.Helper()
	pool, err := newPool(url, readOnlyOption, 1, protocolCancel)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	canceler, err := newCanceler(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(canceler.close)
	return &DB{read: pool, write: pool, canceler: canceler}
}

func gatewayDB(t *testing.T) *DB {
	t.Helper()
	d, err := Open(Options{URL: testenv.GatewayURL(), Writable: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	return d
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func drain(ctx context.Context, tx *Tx, q Query) error {
	rows, err := tx.Query(ctx, q)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

func TestReadOnlyStartupOptionSurvivesBatchRollback(t *testing.T) {
	schema := testenv.Schema(t, "layer3")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.kept (a int); CREATE TABLE %s.dropped (a int)", schema, schema))

	batch := func(readOnly bool, table string) error {
		cfg, err := connConfig(testenv.GatewayURL(), readOnly, nil)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := pgx.ConnectConfig(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(context.Background())
		if _, err := conn.Exec(context.Background(), "BEGIN READ ONLY"); err != nil {
			t.Fatal(err)
		}
		_, err = conn.PgConn().Exec(context.Background(), fmt.Sprintf("ROLLBACK; DROP TABLE %s.%s", schema, table)).ReadAll()
		return err
	}
	if err := batch(true, "kept"); sqlState(err) != "25006" {
		t.Fatalf("with the startup option the DROP should fail with 25006, got %v", err)
	}
	if err := batch(false, "dropped"); err != nil {
		t.Fatalf("control without the option should drop the table, got %v", err)
	}
	tables := testenv.Count(t, setup, "SELECT count(*) FROM pg_tables WHERE schemaname = $1", schema)
	if tables != 1 {
		t.Fatalf("expected only the kept table to remain, found %d tables", tables)
	}
}

func TestGenericPlanSenderChecksTheNamesInItsOwnText(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	t.Cleanup(func() { setup.Close(context.Background()) })
	testenv.Exec(t, setup, "CREATE FUNCTION public.btrim(text, text) RETURNS text LANGUAGE sql AS $$ SELECT 'shadow' $$")
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP FUNCTION public.btrim(text, text)") })
	checked, err := sqlguard.CheckRead("SELECT TRIM(BOTH 'x' FROM CAST($1 AS text))")
	if err != nil {
		t.Fatal(err)
	}
	_, err = gatewayDB(t).Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		_, err := tx.ExplainGeneric(ctx, checked, false)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "public.btrim") {
		t.Fatalf("the generic plan was sent without checking the names in the text it sends: %v", err)
	}
}

func TestNamesAfterADotAreCheckedAsFunctionNames(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	t.Cleanup(func() { setup.Close(context.Background()) })
	testenv.Exec(t, setup, "CREATE FUNCTION public.abs(pg_class) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$")
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP FUNCTION public.abs(pg_class)") })
	testenv.Exec(t, setup, "CREATE FUNCTION public.mcp_dot_none() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$")
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP FUNCTION public.mcp_dot_none()") })
	testenv.Exec(t, setup, "CREATE FUNCTION public.mcp_dot_pair(int, int) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$")
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP FUNCTION public.mcp_dot_pair(int, int)") })
	d := gatewayDB(t)
	refused := map[string]string{
		"SELECT (0).pg_terminate_backend":                               "pg_catalog.pg_terminate_backend",
		"SELECT f.pg_terminate_backend FROM generate_series(0, 0) AS f": "pg_catalog.pg_terminate_backend",
		"SELECT c.abs FROM pg_class c WHERE c.relname = 'pg_class'":     "public.abs",
	}
	for sql, function := range refused {
		err := checkThenRead(t, d, sql)
		if !errors.Is(err, ErrNotSent) || !strings.Contains(err.Error(), function) || !strings.Contains(err.Error(), "without the table name in front") {
			t.Errorf("%q: got %v, want it not sent, naming %s and how to read a column of that name", sql, err, function)
		}
	}
	for _, sql := range []string{
		"SELECT c.oid, c.relname, (c).relnamespace, n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relname = 'pg_class'",
		`SELECT t."PG_TERMINATE_BACKEND" FROM (SELECT 1 AS "PG_TERMINATE_BACKEND") AS t`,
		"SELECT t.mcp_dot_none, t.mcp_dot_pair FROM (SELECT 1 AS mcp_dot_none, 2 AS mcp_dot_pair) AS t",
	} {
		if err := checkThenRead(t, d, sql); err != nil {
			t.Errorf("%q: %v", sql, err)
		}
	}
}

func TestAFailedLookupOfNamesAfterADotSendsNothing(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	t.Cleanup(func() { setup.Close(context.Background()) })
	role := fmt.Sprintf("mcp_noproc_dot_%d", time.Now().UnixNano())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD 'Pw-dot-1'", role))
	t.Cleanup(func() { testenv.Exec(t, setup, "DROP ROLE "+role) })
	testenv.Exec(t, setup, "REVOKE SELECT ON pg_catalog.pg_proc FROM PUBLIC")
	t.Cleanup(func() { testenv.Exec(t, setup, "GRANT SELECT ON pg_catalog.pg_proc TO PUBLIC") })
	u, err := url.Parse(testenv.GatewayURL())
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, "Pw-dot-1")
	d, err := Open(Options{URL: u.String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	err = checkThenRead(t, d, "SELECT c.relname FROM pg_class c")
	if !errors.Is(err, ErrNotSent) || !strings.Contains(err.Error(), "could not check whether the names after a dot are function names") {
		t.Errorf("got %v, want it not sent because the lookup failed", err)
	}
}

func TestLongOrNonASCIINamesAfterADotAreSentOverUTF8(t *testing.T) {
	long := strings.Repeat("a", 60) + "\U0001D7D8"
	d := gatewayDB(t)
	for _, sql := range []string{
		`SELECT t."é" FROM (SELECT 1 AS "é") AS t`,
		fmt.Sprintf(`SELECT t."%s" FROM (SELECT 1 AS "%s") AS t`, long, long),
	} {
		if err := checkThenRead(t, d, sql); err != nil {
			t.Errorf("%q over UTF8: %v", sql, err)
		}
	}
}

func TestTheURLCannotMakePostgreSQLSplitAStatementDifferently(t *testing.T) {
	for _, c := range []struct {
		setting, value, sql string
		columns, values     []string
	}{
		{"client_encoding", "SJIS", `SELECT E'ぁ\', pg_terminate_backend(0) --'`, []string{"?column?"}, []string{`ぁ', pg_terminate_backend(0) --`}},
		{"standard_conforming_strings", "off", `SELECT 'x\' AS a, ' , pg_terminate_backend(0) --'`, []string{"a", "?column?"}, []string{`x\`, ` , pg_terminate_backend(0) --`}},
	} {
		d, err := Open(Options{URL: gatewayURLWith(t, c.setting, c.value)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(d.Close)
		columns, values, err := readChecked(t, d, c.sql)
		if err != nil || !slices.Equal(columns, c.columns) || !slices.Equal(values, c.values) {
			t.Errorf("%s=%s in the URL: %q came back as columns %q with values %q (%v), want %q with %q as the read check read it", c.setting, c.value, c.sql, columns, values, err, c.columns, c.values)
		}
	}
}

func TestASessionThatSplitsStatementsDifferentlyIsSentNothing(t *testing.T) {
	for _, c := range []struct{ setting, value string }{{"client_encoding", "SJIS"}, {"standard_conforming_strings", "off"}} {
		for source, urlWithOption := range optionSources {
			t.Run(c.setting+" from "+source, func(t *testing.T) {
				uri := urlWithOption(t, fmt.Sprintf("-c %s=%s", c.setting, c.value))
				requireGatewayKeepsOption(t, uri, c.setting, c.value)
				d, err := Open(Options{URL: uri, Writable: true})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(d.Close)
				for mode, run := range map[string]func(context.Context, Plan, func(context.Context, *Tx) error) (Report, error){"read": d.Read, "write": d.Write} {
					called := false
					_, err := run(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
						called = true
						return nil
					})
					if called || !namesAll(err, c.setting+" "+c.value, optionSourcesText, sessionEnded, nextSession) {
						t.Errorf("%s with -c %s=%s in %s: called %t, error %v; want nothing sent and an error naming the value, every place it can be set and that the session was ended", mode, c.setting, c.value, source, called, err)
					}
				}
			})
		}
	}
	d, err := Open(Options{URL: testenv.NodeURL(testenv.PrimaryPort(t)), Writable: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	plan := Plan{Timeout: 5 * time.Second}
	if _, err := d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		_, err := tx.conn.Exec(ctx, "SET client_encoding = 'SJIS'")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	called := false
	_, err = d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		called = true
		return nil
	})
	if called || err == nil || !strings.Contains(err.Error(), "client_encoding SJIS") {
		t.Errorf("after the session changed client_encoding: called %t, error %v; want nothing sent", called, err)
	}
	var encoding string
	if _, err := d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		return tx.QueryRow(ctx, "SELECT pg_catalog.current_setting('client_encoding')").Scan(&encoding)
	}); err != nil || encoding != "UTF8" {
		t.Errorf("the call after a refused session should run on a new connection in UTF8: %q, %v", encoding, err)
	}
}

const readOnlyDefaultQuery Query = "SELECT pg_catalog.current_setting('default_transaction_read_only')"

func TestURLCannotTurnOffTheReadOnlyDefault(t *testing.T) {
	plan := Plan{Timeout: 5 * time.Second}
	for _, name := range []string{"default_transaction_read_only", "Default_Transaction_Read_Only"} {
		url := gatewayURLWith(t, name, "off")
		for _, port := range testenv.NodePorts() {
			var value string
			err := ReadNode(context.Background(), url, testenv.NodeHost(), port, plan, func(ctx context.Context, tx *Tx) error {
				return tx.QueryRow(ctx, readOnlyDefaultQuery).Scan(&value)
			})
			if err != nil || value != "on" {
				t.Errorf("node %d with %s=off in the URL: default_transaction_read_only %q, error %v", port, name, value, err)
			}
		}
	}
}

func TestAReadSessionWithoutTheReadOnlyDefaultIsSentNothing(t *testing.T) {
	plan := Plan{Timeout: 5 * time.Second}
	d := singleSessionDB(t, testenv.NodeURL(testenv.PrimaryPort(t)), true)
	read := func() (bool, string, error) {
		called, value := false, ""
		_, err := d.Read(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
			called = true
			return tx.QueryRow(ctx, readOnlyDefaultQuery).Scan(&value)
		})
		return called, value, err
	}
	if called, value, err := read(); !called || value != "on" || err != nil {
		t.Fatalf("first read in a session that connected with %s: called %t, default_transaction_read_only %q, error %v", readOnlyOption, called, value, err)
	}
	if _, err := d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		_, err := tx.conn.Exec(ctx, "SET default_transaction_read_only = off")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	called := false
	if _, err := d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		called = true
		return nil
	}); err != nil || !called {
		t.Errorf("write after the session turned the default off: called %t, error %v; want it run, since the server does not set this for writes", called, err)
	}
	if called, _, err := read(); called || !isReadOnlyDefaultRefusal(err) {
		t.Errorf("read after the session turned the default off: called %t, error %v; want nothing sent and an error naming the value and where to fix it", called, err)
	}
	if called, value, err := read(); !called || value != "on" || err != nil {
		t.Errorf("the read after a refused session should run on a new connection with the default on: called %t, default_transaction_read_only %q, error %v", called, value, err)
	}
	pretendTheReadOnlyDefaultIs(t, "off")
	port := testenv.NodePorts()[0]
	called = false
	err := ReadNode(context.Background(), testenv.GatewayURL(), testenv.NodeHost(), port, plan, func(ctx context.Context, tx *Tx) error {
		called = true
		return nil
	})
	if called || !isReadOnlyDefaultRefusal(err) {
		t.Errorf("direct read of node %d in a session that reads the default as off: called %t, error %v; want nothing sent and an error naming the value and where to fix it", port, called, err)
	}
}

const refusedRole = "mcp_refused"

func TestARefusedSessionIsEndedSoTheNextCallGetsAnother(t *testing.T) {
	schema := testenv.Schema(t, "refused")
	setup := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("DO $$ BEGIN CREATE ROLE %[1]s LOGIN PASSWORD '%[1]s' IN ROLE pg_read_all_data; EXCEPTION WHEN duplicate_object THEN NULL; END $$", refusedRole))
	testenv.Exec(t, setup, "SELECT pg_catalog.pg_terminate_backend(pid, 3000) FROM pg_catalog.pg_stat_activity WHERE usename = $1", refusedRole)
	for _, setting := range []string{"standard_conforming_strings", "default_transaction_read_only"} {
		testenv.Exec(t, setup, fmt.Sprintf("CREATE FUNCTION %s.%s_off() RETURNS text LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_catalog.set_config('%s', 'off', false); RETURN 'off'; END $$", schema, setting, setting))
	}
	gateway, err := url.Parse(testenv.GatewayURL())
	if err != nil {
		t.Fatal(err)
	}
	gateway.User = url.UserPassword(refusedRole, refusedRole)
	plan := Plan{Timeout: 5 * time.Second}
	d, err := Open(Options{URL: gateway.String(), Writable: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	var polluted int
	if _, err := d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		var off string
		return tx.QueryRow(ctx, Query("SELECT "+schema+".standard_conforming_strings_off(), pg_catalog.pg_backend_pid()")).Scan(&off, &polluted)
	}); err != nil {
		t.Fatal(err)
	}
	called := false
	_, err = d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		called = true
		return nil
	})
	if called || !namesAll(err, "standard_conforming_strings off", optionSourcesText, "function or trigger", "another client", "remove these settings from those options if they have them", fmt.Sprintf("%s%d)", sessionEnded, polluted), nextSession) {
		t.Errorf("write after a write's function turned standard_conforming_strings off in session %d: called %t, error %v; want nothing sent and an error naming the value, where it can come from, that the fix applies only if those options have it, and that session %d was ended", polluted, called, err, polluted)
	}
	var conforming string
	if _, err := d.Write(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		return tx.QueryRow(ctx, "SELECT pg_catalog.current_setting('standard_conforming_strings')").Scan(&conforming)
	}); err != nil || conforming != "on" {
		t.Errorf("the write after the refused session should get another session with standard_conforming_strings on: %q, %v", conforming, err)
	}
	cfg, err := connConfig(gateway.String(), true, nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{"BEGIN", "SELECT " + schema + ".default_transaction_read_only_off()", "COMMIT"} {
		if _, err := other.Exec(context.Background(), statement); err != nil {
			t.Fatalf("another client with this server's read settings, %s: %v", statement, err)
		}
	}
	other.Close(context.Background())
	called = false
	_, err = d.Read(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		called = true
		return nil
	})
	if called || !isReadOnlyDefaultRefusal(err) {
		t.Errorf("read after another client's function turned default_transaction_read_only off on a pooled connection: called %t, error %v; want nothing sent and an error naming the value, where it can come from and that the session was ended", called, err)
	}
	var value string
	if _, err := d.Read(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		return tx.QueryRow(ctx, readOnlyDefaultQuery).Scan(&value)
	}); err != nil || value != "on" {
		t.Errorf("the read after the refused session should get another session with default_transaction_read_only on: %q, %v", value, err)
	}
	endSessionQuery = "SELECT false FROM pg_catalog.pg_stat_activity a WHERE a.pid = $1 AND a.backend_start = $2"
	t.Cleanup(func() { endSessionQuery = terminateQuery })
	pretendTheReadOnlyDefaultIs(t, "off")
	called = false
	_, err = d.Read(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		called = true
		return nil
	})
	if called || !namesAll(err, "default_transaction_read_only off", "could not end this Postgres session (pid ", "so the next call may be given it again", "did not end") || strings.Contains(err.Error(), sessionEnded) {
		t.Errorf("refused read whose session could not be ended: called %t, error %v; want the error to say that the session could not be ended and why", called, err)
	}
}

const (
	sessionEnded = "the server ended this Postgres session (pid "
	nextSession  = "so the next call starts on another one"
)

func isReadOnlyDefaultRefusal(err error) bool {
	return namesAll(err, "default_transaction_read_only off", "whose name is not written in lower case in the "+optionSourcesText, "another client", "write its name in lower case if they have it", sessionEnded, nextSession)
}

const (
	optionSourcesText = "options of DATABASE_URI, of PGOPTIONS or of the connection service named by service= in DATABASE_URI or by PGSERVICE"
	testService       = "mcp_test"
)

var optionSources = map[string]func(t *testing.T, option string) string{
	"the options of DATABASE_URI": func(t *testing.T, option string) string {
		return gatewayURLWith(t, "options", option)
	},
	"PGOPTIONS": func(t *testing.T, option string) string {
		t.Setenv("PGOPTIONS", option)
		return testenv.GatewayURL()
	},
	"the service named by service= in DATABASE_URI": func(t *testing.T, option string) string {
		writeServiceFile(t, option)
		return gatewayURLWith(t, "service", testService)
	},
	"the service named by PGSERVICE": func(t *testing.T, option string) string {
		writeServiceFile(t, option)
		t.Setenv("PGSERVICE", testService)
		return testenv.GatewayURL()
	},
}

func writeServiceFile(t *testing.T, option string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pg_service.conf")
	if err := os.WriteFile(path, []byte("["+testService+"]\noptions="+option+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PGSERVICEFILE", path)
}

func namesAll(err error, parts ...string) bool {
	if err == nil {
		return false
	}
	for _, part := range parts {
		if !strings.Contains(err.Error(), part) {
			return false
		}
	}
	return true
}

func pretendTheReadOnlyDefaultIs(t *testing.T, value string) {
	t.Helper()
	sessionTemplate = Query(strings.Replace(string(sessionQuery), "pg_catalog.current_setting('default_transaction_read_only')", "'"+value+"'", 1))
	if sessionTemplate == sessionQuery {
		t.Fatal("the session query has no default_transaction_read_only column to replace")
	}
	t.Cleanup(func() { sessionTemplate = sessionQuery })
}

func gatewayURLWith(t *testing.T, key, value string) string {
	t.Helper()
	u, err := url.Parse(testenv.GatewayURL())
	if err != nil {
		t.Fatal(err)
	}
	query := u.Query()
	query.Set(key, value)
	u.RawQuery = strings.ReplaceAll(query.Encode(), "+", "%20")
	return u.String()
}

func requireGatewayKeepsOption(t *testing.T, url, setting, value string) {
	t.Helper()
	cfg, err := connConfig(url, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var got string
	if err := conn.QueryRow(context.Background(), "SELECT pg_catalog.current_setting($1)", setting).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != value {
		t.Fatalf("the gateway no longer lets -c %s=%s in options win over the connection's own value (the session has %s); this test needs another way to reach such a session", setting, value, got)
	}
}

func readChecked(t *testing.T, d *DB, sql string) ([]string, []string, error) {
	t.Helper()
	checked, err := sqlguard.CheckRead(sql)
	if err != nil {
		t.Fatalf("%q: %v", sql, err)
	}
	var columns, values []string
	_, err = d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		if err := tx.CheckShadowing(ctx, checked); err != nil {
			return err
		}
		rows, err := tx.QueryChecked(ctx, checked)
		if err != nil {
			return err
		}
		defer rows.Close()
		for _, field := range rows.FieldDescriptions() {
			columns = append(columns, field.Name)
		}
		for rows.Next() {
			for _, raw := range rows.RawValues() {
				values = append(values, string(raw))
			}
		}
		return rows.Err()
	})
	return columns, values, err
}

func TestLongNamesAfterADotAreNotSentOverADatabaseInAnotherEncoding(t *testing.T) {
	setup := testenv.Connect(t, testenv.GatewayURL())
	t.Cleanup(func() { setup.Close(context.Background()) })
	database := fmt.Sprintf("mcp_euc_kr_%d", time.Now().UnixNano())
	if _, err := setup.Exec(context.Background(), fmt.Sprintf("CREATE DATABASE %s ENCODING 'EUC_KR' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0", database)); err != nil {
		t.Skipf("this server cannot make a database in another encoding (the Multigres gateway refuses CREATE DATABASE): %v", err)
	}
	t.Cleanup(func() { testenv.Exec(t, setup, fmt.Sprintf("DROP DATABASE %s WITH (FORCE)", database)) })
	u, err := url.Parse(testenv.GatewayURL())
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + database
	query := u.Query()
	query.Set("client_encoding", "UTF8")
	u.RawQuery = query.Encode()
	name := "a" + strings.Repeat("가", 30)
	euc := testenv.Connect(t, u.String())
	t.Cleanup(func() { euc.Close(context.Background()) })
	testenv.Exec(t, euc, fmt.Sprintf(`CREATE FUNCTION public."%s"(int) RETURNS int LANGUAGE sql AS $$ SELECT 7 $$`, name))
	d, err := Open(Options{URL: u.String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	err = checkThenRead(t, d, fmt.Sprintf(`SELECT (0)."%s" AS r`, name))
	if !errors.Is(err, ErrNotSent) || !strings.Contains(err.Error(), "server_encoding is UTF8, and here it is EUC_KR") || !strings.Contains(err.Error(), "without the table name in front") {
		t.Errorf("got %v, want it not sent, naming the server encoding and how to read a column of that name", err)
	}
}

func checkThenRead(t *testing.T, d *DB, sql string) error {
	t.Helper()
	checked, err := sqlguard.CheckRead(sql)
	if err != nil {
		t.Fatalf("%q: %v", sql, err)
	}
	_, err = d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		if err := tx.CheckShadowing(ctx, checked); err != nil {
			return err
		}
		return drain(ctx, tx, Query(sql))
	})
	return err
}

func TestExtendedProtocolRefusesTwoStatements(t *testing.T) {
	d := gatewayDB(t)
	_, err := d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		rows, err := tx.queryText(ctx, "SELECT 1; SELECT 2")
		if err != nil {
			return err
		}
		rows.Close()
		return rows.Err()
	})
	if sqlState(err) != "42601" {
		t.Fatalf("two statements in one extended-protocol message: got %v, want SQLSTATE 42601", err)
	}
}

func TestReadTransactionRejectsWritesWithoutStartupOption(t *testing.T) {
	schema := testenv.Schema(t, "layer4")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.t (a int)", schema))
	d := singleSessionDB(t, testenv.GatewayURL(), false)
	pretendTheReadOnlyDefaultIs(t, "on")
	_, err := d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		return drain(ctx, tx, Query(fmt.Sprintf("INSERT INTO %s.t VALUES (1)", schema)))
	})
	if sqlState(err) != "25006" {
		t.Fatalf("expected 25006, got %v", err)
	}
	if rows := testenv.Count(t, setup, fmt.Sprintf("SELECT count(*) FROM %s.t", schema)); rows != 0 {
		t.Fatalf("expected no rows, found %d", rows)
	}
}

func advisoryView(t *testing.T, schema string, base int) string {
	t.Helper()
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE FUNCTION %[1]s.take() RETURNS int LANGUAGE sql AS $$
SELECT pg_advisory_lock_shared(%[2]d);
SELECT pg_advisory_lock(%[2]d, %[3]d);
SELECT pg_advisory_lock(%[4]d);
SELECT pg_advisory_lock(%[4]d);
SELECT 1 $$`, schema, base, base+1, base+2))
	testenv.Exec(t, setup, fmt.Sprintf("CREATE VIEW %[1]s.locks AS SELECT %[1]s.take()", schema))
	return fmt.Sprintf("SELECT * FROM %s.locks", schema)
}

func heldAdvisory(t *testing.T, base int) int64 {
	t.Helper()
	primary := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer primary.Close(context.Background())
	return testenv.Count(t, primary, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid IN ($1, $2, $3)", base, base+1, base+2)
}

func TestAdvisoryLocksFromViewsAreReleased(t *testing.T) {
	schema := testenv.Schema(t, "advisory")
	base := 700100
	view := Query(advisoryView(t, schema, base))
	d := gatewayDB(t)
	cases := map[string]func(context.Context, *Tx, context.CancelFunc) error{
		"normal": func(ctx context.Context, tx *Tx, _ context.CancelFunc) error { return drain(ctx, tx, view) },
		"error after the view": func(ctx context.Context, tx *Tx, _ context.CancelFunc) error {
			if err := drain(ctx, tx, view); err != nil {
				return err
			}
			return drain(ctx, tx, "SELECT 1/0")
		},
		"cancel after the view": func(ctx context.Context, tx *Tx, _ context.CancelFunc) error {
			if err := drain(ctx, tx, view); err != nil {
				return err
			}
			return drain(ctx, tx, "SELECT pg_sleep(5)")
		},
		"caller gives up after the view": func(ctx context.Context, tx *Tx, cancelCaller context.CancelFunc) error {
			if err := drain(ctx, tx, view); err != nil {
				return err
			}
			time.AfterFunc(300*time.Millisecond, cancelCaller)
			return drain(ctx, tx, "SELECT pg_sleep(5)")
		},
	}
	for name, fn := range cases {
		callerCtx, cancelCaller := context.WithCancel(context.Background())
		report, err := d.Read(callerCtx, Plan{Timeout: 10 * time.Second, CallTimeout: 2 * time.Second}, func(ctx context.Context, tx *Tx) error {
			return fn(ctx, tx, cancelCaller)
		})
		cancelCaller()
		if name == "normal" && err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if report.AdvisoryReleased != 3 || report.SessionTerminated || report.MayHaveLeft {
			t.Fatalf("%s: report %+v err %v", name, report, err)
		}
		if held := heldAdvisory(t, base); held != 0 {
			t.Fatalf("%s: %d advisory locks still held", name, held)
		}
	}
	report, err := d.Write(context.Background(), Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *Tx) error { return drain(ctx, tx, view) })
	if err != nil || report.AdvisoryReleased != 3 {
		t.Fatalf("write path: report %+v err %v", report, err)
	}
	if held := heldAdvisory(t, base); held != 0 {
		t.Fatalf("write path: %d advisory locks still held", held)
	}

	control := testenv.Connect(t, testenv.GatewayURL())
	testenv.Count(t, control, string(view))
	control.Close(context.Background())
	held := heldAdvisory(t, base)
	primary := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer primary.Close(context.Background())
	testenv.Exec(t, primary, "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND objid IN ($1, $2, $3)", base, base+1, base+2)
	if held != 3 {
		t.Fatalf("control: expected the gateway to keep 3 advisory locks after disconnect, found %d", held)
	}
}

func TestTransactionAdvisoryLockIsNotTreatedAsLeak(t *testing.T) {
	schema := testenv.Schema(t, "xactlock")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE FUNCTION %[1]s.take() RETURNS int LANGUAGE sql AS $$ SELECT pg_advisory_xact_lock(700200); SELECT 1 $$", schema))
	testenv.Exec(t, setup, fmt.Sprintf("CREATE VIEW %[1]s.locks AS SELECT %[1]s.take()", schema))
	d := gatewayDB(t)
	report, err := d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		return drain(ctx, tx, Query(fmt.Sprintf("SELECT * FROM %s.locks", schema)))
	})
	if err != nil || report.SessionTerminated || report.MayHaveLeft {
		t.Fatalf("report %+v err %v", report, err)
	}
}

func hypopgCount(ctx context.Context, tx *Tx) (int64, int64, error) {
	return tx.countHypopg(ctx)
}

func TestHypopgCleanupOnOneSession(t *testing.T) {
	d := singleSessionDB(t, testenv.NodeURL(testenv.PrimaryPort(t)), true)
	schema := testenv.Schema(t, "hypo")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.t (a int, b int)", schema))
	definition := fmt.Sprintf("CREATE INDEX ON %s.t (b)", schema)
	plan := Plan{Timeout: 10 * time.Second, CallTimeout: 2 * time.Second, Hypopg: true}
	ends := map[string]func(context.Context, *Tx) error{
		"normal": func(ctx context.Context, tx *Tx) error { return nil },
		"error":  func(ctx context.Context, tx *Tx) error { return drain(ctx, tx, "SELECT 1/0") },
		"cancel": func(ctx context.Context, tx *Tx) error { return drain(ctx, tx, "SELECT pg_sleep(5)") },
	}
	for name, end := range ends {
		report, _ := d.Read(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
			if _, _, err := tx.CreateHypotheticalIndex(ctx, definition); err != nil {
				return err
			}
			return end(ctx, tx)
		})
		if report.SessionTerminated || report.MayHaveLeft || report.HypotheticalAfter != 0 {
			t.Fatalf("%s: report %+v", name, report)
		}
		var left int64
		after, _ := d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
			var err error
			left, _, err = hypopgCount(ctx, tx)
			return err
		})
		if after.BackendPID != report.BackendPID {
			t.Fatalf("%s: the check ran on another session (%d, %d)", name, report.BackendPID, after.BackendPID)
		}
		if left != 0 {
			t.Fatalf("%s: %d hypothetical indexes left on the session", name, left)
		}
	}

	endResetTemplate = "SELECT %[1]s.hypopg_reset(), 1/0"
	defer func() { endResetTemplate = hypopgResetTemplate }()
	report, _ := d.Read(context.Background(), plan, func(ctx context.Context, tx *Tx) error {
		_, _, err := tx.CreateHypotheticalIndex(ctx, definition)
		return err
	})
	if !report.SessionTerminated {
		t.Fatalf("reset failure: expected the session to be ended, report %+v", report)
	}
	primary := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer primary.Close(context.Background())
	if alive := testenv.Count(t, primary, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", report.BackendPID); alive != 0 {
		t.Fatalf("reset failure: session %d still exists", report.BackendPID)
	}
}

func TestWriteIsNotCommittedWhenCleanupFails(t *testing.T) {
	schema := testenv.Schema(t, "settle")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.t (a int)", schema))
	d := gatewayDB(t)
	endResetTemplate = "SELECT %[1]s.hypopg_reset(), 1/0"
	defer func() { endResetTemplate = hypopgResetTemplate }()
	report, err := d.Write(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		if err := drain(ctx, tx, Query(fmt.Sprintf("INSERT INTO %s.t VALUES (1)", schema))); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, Query(tx.hypopg(hypopgCreateTemplate)), fmt.Sprintf("CREATE INDEX ON %s.t (a)", schema))
		if err != nil {
			return err
		}
		rows.Close()
		return rows.Err()
	})
	if err == nil || !strings.Contains(err.Error(), "not committed") {
		t.Fatalf("a write whose cleanup failed returned %v, report %+v", err, report)
	}
	if rows := testenv.Count(t, setup, fmt.Sprintf("SELECT count(*) FROM %s.t", schema)); rows != 0 {
		t.Fatalf("%d rows were committed", rows)
	}
}

func TestWriteIsNotCommittedWhenTheHypopgCountFails(t *testing.T) {
	schema := testenv.Schema(t, "settlecount")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.t (a int)", schema))
	d := gatewayDB(t)
	countTemplate = "SELECT (SELECT pg_catalog.count(*) FROM %[1]s.hypopg()), 1/0"
	defer func() { countTemplate = hypopgCountTemplate }()
	report, err := d.Write(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		return drain(ctx, tx, Query(fmt.Sprintf("INSERT INTO %s.t VALUES (1)", schema)))
	})
	if err == nil || !strings.Contains(err.Error(), "not committed") || !report.SessionTerminated {
		t.Fatalf("a write whose hypopg count failed returned %v, report %+v; want it not committed and its session ended", err, report)
	}
	if rows := testenv.Count(t, setup, fmt.Sprintf("SELECT count(*) FROM %s.t", schema)); rows != 0 {
		t.Fatalf("%d rows were committed", rows)
	}
}

func TestWriteIsNotCommittedWhenHypopgStateRemainsAfterReset(t *testing.T) {
	schema := testenv.Schema(t, "settleleft")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.t (a int PRIMARY KEY)", schema))
	d := gatewayDB(t)
	endResetTemplate = "SELECT %[1]s.hypopg_reset()"
	defer func() { endResetTemplate = hypopgResetTemplate }()
	report, err := d.Write(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		if err := drain(ctx, tx, Query(fmt.Sprintf("INSERT INTO %s.t VALUES (1)", schema))); err != nil {
			return err
		}
		return drain(ctx, tx, Query(tx.hypopg(Query(fmt.Sprintf("SELECT %%[1]s.hypopg_hide_index('%s.t_pkey'::regclass)", schema)))))
	})
	if err == nil || !strings.Contains(err.Error(), "not committed: hypopg still reports 0 hypothetical and 1 hidden indexes after reset") || !report.SessionTerminated {
		t.Fatalf("a write that left a hidden index after reset returned %v, report %+v; want it not committed and its session ended", err, report)
	}
	if rows := testenv.Count(t, setup, fmt.Sprintf("SELECT count(*) FROM %s.t", schema)); rows != 0 {
		t.Fatalf("%d rows were committed", rows)
	}
}

func TestWriteIsNotCommittedWhenTheHypopgRecountFails(t *testing.T) {
	schema := testenv.Schema(t, "settlerecount")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.t (a int)", schema))
	d := gatewayDB(t)
	endResetTemplate = "SELECT %[1]s.hypopg_reset(), %[1]s.hypopg_unhide_all_indexes(), pg_catalog.set_config('multigres_mcp_test.reset', '1', true)"
	countTemplate = "SELECT (SELECT pg_catalog.count(*) FROM %[1]s.hypopg()), (SELECT pg_catalog.count(*) FROM %[1]s.hypopg_hidden_indexes()) / (1 - COALESCE(NULLIF(pg_catalog.current_setting('multigres_mcp_test.reset', true), ''), '0')::int)"
	defer func() { endResetTemplate, countTemplate = hypopgResetTemplate, hypopgCountTemplate }()
	report, err := d.Write(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		if err := drain(ctx, tx, Query(fmt.Sprintf("INSERT INTO %s.t VALUES (1)", schema))); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, Query(tx.hypopg(hypopgCreateTemplate)), fmt.Sprintf("CREATE INDEX ON %s.t (a)", schema))
		if err != nil {
			return err
		}
		rows.Close()
		return rows.Err()
	})
	if err == nil || !strings.Contains(err.Error(), "not committed") || !strings.Contains(err.Error(), "SQLSTATE 22012") || report.HypotheticalFound != 1 || report.HypopgRecounted || !report.SessionTerminated {
		t.Fatalf("a write whose hypopg count after reset failed returned %v, report %+v; want it not committed and its session ended", err, report)
	}
	if rows := testenv.Count(t, setup, fmt.Sprintf("SELECT count(*) FROM %s.t", schema)); rows != 0 {
		t.Fatalf("%d rows were committed", rows)
	}
}

func TestSessionIsEndedAfterCleanupUsesItsWholeDeadline(t *testing.T) {
	d := gatewayDB(t)
	endResetTemplate = "SELECT %[1]s.hypopg_reset(), pg_catalog.pg_sleep(8)"
	defer func() { endResetTemplate = hypopgResetTemplate }()
	report, _ := d.Read(context.Background(), Plan{Timeout: 20 * time.Second, Hypopg: true}, func(ctx context.Context, tx *Tx) error { return nil })
	if !report.SessionTerminated || report.MayHaveLeft {
		t.Fatalf("report %+v", report)
	}
	primary := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer primary.Close(context.Background())
	if alive := testenv.Count(t, primary, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", report.BackendPID); alive != 0 {
		t.Fatalf("session %d still exists", report.BackendPID)
	}
}

func TestHypopgStateCreatedInsideViewsIsCleared(t *testing.T) {
	d := singleSessionDB(t, testenv.NodeURL(testenv.PrimaryPort(t)), true)
	schema := testenv.Schema(t, "hypoview")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf("CREATE TABLE %s.t (a int PRIMARY KEY, b int)", schema))
	testenv.Exec(t, setup, fmt.Sprintf("CREATE FUNCTION %[1]s.mk() RETURNS oid LANGUAGE sql AS $$ SELECT indexrelid FROM public.hypopg_create_index('CREATE INDEX ON %[1]s.t (b)') $$", schema))
	testenv.Exec(t, setup, fmt.Sprintf("CREATE FUNCTION %[1]s.hide() RETURNS bool LANGUAGE sql AS $$ SELECT public.hypopg_hide_index('%[1]s.t_pkey'::regclass) $$", schema))
	testenv.Exec(t, setup, fmt.Sprintf("CREATE VIEW %[1]s.mk_view AS SELECT %[1]s.mk(); CREATE VIEW %[1]s.hide_view AS SELECT %[1]s.hide()", schema))
	cases := map[string]string{"hypothetical": "mk_view", "hidden": "hide_view"}
	for name, view := range cases {
		report, err := d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
			return drain(ctx, tx, Query(fmt.Sprintf("SELECT * FROM %s.%s", schema, view)))
		})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		found := report.HypotheticalFound
		if name == "hidden" {
			found = report.HiddenFound
		}
		if found != 1 || report.HypotheticalAfter != 0 || report.HiddenAfter != 0 || report.SessionTerminated {
			t.Fatalf("%s: report %+v", name, report)
		}
		if !strings.Contains(strings.Join(report.Notes(), "\n"), "hypopg cleanup") {
			t.Fatalf("%s: notes %v", name, report.Notes())
		}
		var left, hiddenLeft int64
		after, _ := d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
			var err error
			left, hiddenLeft, err = hypopgCount(ctx, tx)
			return err
		})
		if after.BackendPID != report.BackendPID {
			t.Fatalf("%s: the check ran on another session (%d, %d)", name, report.BackendPID, after.BackendPID)
		}
		if left != 0 || hiddenLeft != 0 {
			t.Fatalf("%s: %d hypothetical and %d hidden indexes left on the session", name, left, hiddenLeft)
		}
	}
}

func TestServerCancelNeedsTheSessionStart(t *testing.T) {
	d := gatewayDB(t)
	sleep := func(target func(session) session) (string, time.Duration) {
		start := time.Now()
		_, err := d.Read(context.Background(), Plan{Timeout: 10 * time.Second}, func(ctx context.Context, tx *Tx) error {
			go func() {
				time.Sleep(300 * time.Millisecond)
				_ = d.canceler.cancelSession(context.Background(), target(tx.session))
			}()
			return drain(ctx, tx, "SELECT pg_sleep(1.5)")
		})
		return sqlState(err), time.Since(start)
	}
	if code, took := sleep(func(s session) session { return s }); code != "57014" || took > time.Second {
		t.Fatalf("matching session: state %q after %v", code, took)
	}
	if code, took := sleep(func(s session) session { s.start = s.start.Add(-time.Second); return s }); code != "" || took < 1500*time.Millisecond {
		t.Fatalf("another start time: state %q after %v", code, took)
	}
}

func TestTerminateNeedsTheSessionStart(t *testing.T) {
	d := gatewayDB(t)
	other := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer other.Close(context.Background())
	var target session
	if err := other.QueryRow(context.Background(), "SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()").Scan(&target.pid, &target.start); err != nil {
		t.Fatal(err)
	}
	target.start = target.start.Add(-time.Second)
	_, err := d.Read(context.Background(), Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
		stranger := *tx
		stranger.session = target
		return stranger.terminateSession(ctx)
	})
	if err == nil {
		t.Fatal("a session that was not found was counted as ended")
	}
	if err := other.Ping(context.Background()); err != nil {
		t.Fatalf("a session with another start time was ended: %v", err)
	}
}

func TestStatementTimeoutAndCancelEndTheQuery(t *testing.T) {
	d := gatewayDB(t)
	primary := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer primary.Close(context.Background())
	sleeping := func() int64 {
		return testenv.Count(t, primary, "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND state = 'active' AND query LIKE '%pg_sleep%'", ApplicationName)
	}
	start := time.Now()
	_, err := d.Read(context.Background(), Plan{Timeout: 500 * time.Millisecond}, func(ctx context.Context, tx *Tx) error {
		return drain(ctx, tx, "SELECT pg_sleep(5)")
	})
	if sqlState(err) != "57014" || time.Since(start) > 2500*time.Millisecond {
		t.Fatalf("statement timeout: err %v after %v", err, time.Since(start))
	}
	if n := sleeping(); n != 0 {
		t.Fatalf("statement timeout: %d sleeping sessions remain", n)
	}

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	go func() {
		for i := 0; i < 50; i++ {
			if sleeping() > 0 {
				close(started)
				cancel()
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		close(started)
		cancel()
	}()
	start = time.Now()
	_, err = d.Read(ctx, Plan{Timeout: 30 * time.Second}, func(ctx context.Context, tx *Tx) error {
		return drain(ctx, tx, "SELECT pg_sleep(20)")
	})
	<-started
	if err == nil || time.Since(start) > 7*time.Second {
		t.Fatalf("cancel: err %v after %v", err, time.Since(start))
	}
	time.Sleep(300 * time.Millisecond)
	if n := sleeping(); n != 0 {
		t.Fatalf("cancel: %d sleeping sessions remain", n)
	}
}

func TestCancelIsSentAgainWhenTheStatementSurvivesIt(t *testing.T) {
	schema := testenv.Schema(t, "cancel")
	setup := testenv.Connect(t, testenv.GatewayURL())
	defer setup.Close(context.Background())
	testenv.Exec(t, setup, fmt.Sprintf(`CREATE FUNCTION %s.survive_one_cancel() RETURNS int LANGUAGE plpgsql AS $$
BEGIN
	BEGIN
		PERFORM pg_catalog.pg_sleep(10);
	EXCEPTION WHEN query_canceled THEN
		NULL;
	END;
	PERFORM pg_catalog.pg_sleep(10);
	RETURN 1;
END $$`, schema))
	primary := testenv.Connect(t, testenv.NodeURL(testenv.PrimaryPort(t)))
	defer primary.Close(context.Background())
	d := gatewayDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := d.Read(ctx, Plan{Timeout: 30 * time.Second}, func(ctx context.Context, tx *Tx) error {
			return drain(ctx, tx, Query(fmt.Sprintf("SELECT %s.survive_one_cancel()", schema)))
		})
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for testenv.Count(t, primary, "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event = 'PgSleep' AND query LIKE '%survive_one_cancel%'", ApplicationName) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the function never started sleeping")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	cancelled := time.Now()
	err := <-done
	if took := time.Since(cancelled); sqlState(err) != "57014" || took > 2*time.Second {
		t.Fatalf("a statement that survived the first cancel ended with %v after %v", err, took)
	}
}

func TestReadNodeConnectsToThatNode(t *testing.T) {
	primaryPort := testenv.PrimaryPort(t)
	url := gatewayURLWith(t, "Client_Encoding", "SJIS")
	for _, port := range testenv.NodePorts() {
		var recovering bool
		var encoding string
		err := ReadNode(context.Background(), url, testenv.NodeHost(), port, Plan{Timeout: 5 * time.Second}, func(ctx context.Context, tx *Tx) error {
			return tx.QueryRow(ctx, "SELECT pg_is_in_recovery(), pg_catalog.current_setting('client_encoding')").Scan(&recovering, &encoding)
		})
		if err != nil {
			t.Fatalf("port %d with Client_Encoding=SJIS in the URL: %v", port, err)
		}
		if recovering != (port != primaryPort) {
			t.Fatalf("port %d: pg_is_in_recovery() = %t, so the connection did not reach that node", port, recovering)
		}
		if encoding != "UTF8" {
			t.Fatalf("port %d: client_encoding %s", port, encoding)
		}
	}
}

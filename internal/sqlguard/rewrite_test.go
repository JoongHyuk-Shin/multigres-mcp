package sqlguard

import (
	"encoding/json"
	"go/build"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStatementsTheGatewayWouldRegroupAreSentWithParentheses(t *testing.T) {
	cases := []struct{ name, sql, sent, rewritten string }{
		{"NOT IN before IS NULL", "SELECT a NOT IN (SELECT 1) IS NULL FROM t", "SELECT (a NOT IN (SELECT 1)) IS NULL FROM t", "SELECT (NOT a IN (SELECT 1)) IS NULL FROM t"},
		{"IS NOT JSON before IS NULL", "SELECT doc IS NOT JSON IS NULL FROM t", "SELECT (doc IS NOT JSON) IS NULL FROM t", "SELECT (NOT doc IS JSON) IS NULL FROM t"},
		{"IS NOT NORMALIZED before =", "SELECT a + abs(b) || name IS NOT NFC NORMALIZED = b FROM t", "SELECT (a + abs(b) || name IS NOT NFC NORMALIZED) = b FROM t", "SELECT (NOT a + abs(b) || name is NFC normalized) = b FROM t"},
		{"one inside another", "SELECT a NOT IN (SELECT 1) IS NOT NFC NORMALIZED IS NOT NULL FROM t", "SELECT ((a NOT IN (SELECT 1)) IS NOT NFC NORMALIZED) IS NOT NULL FROM t", "SELECT (NOT (NOT a IN (SELECT 1)) is NFC normalized) IS NOT NULL FROM t"},
		{"minus signs in a row", "SELECT id FROM t ORDER BY - - -a", "SELECT id FROM t ORDER BY - (- (-a))", "SELECT id FROM t ORDER BY -(-(-a))"},
		{"an operator before a negative number", "SELECT @ -5", "SELECT @ (-5)", "SELECT @(-5)"},
		{"COLLATE in COALESCE", `SELECT COALESCE(name COLLATE "C", 'x') FROM t`, `SELECT COALESCE((name COLLATE "C"), 'x') FROM t`, `SELECT COALESCE((name COLLATE "C"), 'x') FROM t`},
		{"IS JSON in GREATEST", "SELECT GREATEST(doc IS JSON, true) FROM t", "SELECT GREATEST((doc IS JSON), true) FROM t", "SELECT GREATEST((doc IS JSON), TRUE) FROM t"},
		{"COLLATE between operators", `SELECT @ -5 COLLATE "C"`, `SELECT @ (-5 COLLATE "C")`, `SELECT @(-5 COLLATE "C")`},
		{"under EXPLAIN", "EXPLAIN (ANALYZE) SELECT - -a FROM t", "EXPLAIN (ANALYZE) SELECT - (-a) FROM t", "EXPLAIN ANALYZE SELECT -(-a) FROM t"},
		{"parts the rewriting drops", "SELECT '101'::\"bit\", - -a FROM (VALUES (1), (2) ORDER BY 1 LIMIT 1) v(a) -- end", "SELECT '101'::\"bit\", - (-a) FROM (VALUES (1), (2) ORDER BY 1 LIMIT 1) v(a) -- end", "SELECT CAST('101' AS bit), -(-a) FROM (VALUES (1), (2)) AS v(a)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			read, err := CheckRead(c.sql)
			if err != nil {
				t.Fatalf("CheckRead rejected %q: %v", c.sql, err)
			}
			write, err := CheckWrite(c.sql)
			if err != nil {
				t.Fatalf("CheckWrite rejected %q: %v", c.sql, err)
			}
			for check, statement := range map[string]Statement{"CheckRead": read, "CheckWrite": write} {
				if statement.Text() != c.sent {
					t.Errorf("%s sends %q as %q, want %q", check, c.sql, statement.Text(), c.sent)
				}
			}
			if again := rewrittenByTheGateway(t, read.Text()); again != c.rewritten {
				t.Errorf("the gateway would rewrite %q to %q, want %q", c.sent, again, c.rewritten)
			}
			if !read.IsSelect() {
				return
			}
			plan, sent, err := read.GenericPlanText(false)
			if err != nil {
				t.Fatal(err)
			}
			if plan != "EXPLAIN (GENERIC_PLAN) "+c.rewritten || sent.Text() != c.rewritten {
				t.Errorf("the generic plan of %q is asked with %q, checked as %q", c.sql, plan, sent.Text())
			}
		})
	}
}

func rewrittenByTheGateway(t *testing.T, sql string) string {
	t.Helper()
	tree, err := parseOne(sql)
	if err != nil {
		t.Fatalf("%q: %v", sql, err)
	}
	return tree.SqlString()
}

func TestStatementsSentWithParenthesesStillPassEveryCheck(t *testing.T) {
	checked, err := CheckRead("SELECT trim(name), lower(name), (row).label, - -a FROM t WHERE id = $2")
	if err != nil {
		t.Fatal(err)
	}
	names, fields := strings.Join(checked.UnqualifiedFunctions(), ","), strings.Join(checked.FieldNames(), ",")
	if names != "btrim,lower" || fields != "label" || checked.Placeholders() != 2 {
		t.Errorf("names %q, fields %q, placeholders %d", names, fields, checked.Placeholders())
	}
	if _, err := CheckRead("SELECT - -pg_backend_pid(), pg_sleep(1)"); err == nil || !strings.Contains(err.Error(), "pg_sleep is not allowed") {
		t.Errorf("CheckRead of a refused function: %v", err)
	}
	if _, err := CheckWrite("UPDATE t SET a = - -b, c = setseed(0.5)"); err == nil || !strings.Contains(err.Error(), "setseed is not allowed") {
		t.Errorf("CheckWrite of a refused function: %v", err)
	}
}

func TestWordsThatNeedNoParenthesesDoNotUseUpTheSearch(t *testing.T) {
	for _, repeated := range []string{"doc::json, ", "a IS NOT NULL, "} {
		columns := strings.Repeat(repeated, 200)
		checked, err := CheckRead("SELECT " + columns + "- -a FROM t")
		if err != nil {
			t.Errorf("with %q: %v", repeated, err)
			continue
		}
		if want := "SELECT " + columns + "- (-a) FROM t"; checked.Text() != want {
			t.Errorf("with %q CheckRead sends %q", repeated, checked.Text())
		}
	}
}

func TestStatementsWithoutAPlaceForParenthesesAreRefused(t *testing.T) {
	doesNotReadBack := "WITH RECURSIVE q AS (SELECT 1 AS a UNION ALL SELECT 2) CYCLE a SET c TO interval '1' year DEFAULT 1 USING p SELECT 1"
	tooLongToSearch := "SELECT - -a, '" + strings.Repeat("x", maxSearchedBytes) + "' FROM t"
	for _, sql := range []string{doesNotReadBack, tooLongToSearch} {
		_, readErr := CheckRead(sql)
		_, writeErr := CheckWrite(sql)
		for check, err := range map[string]error{"CheckRead": readErr, "CheckWrite": writeErr} {
			if err == nil || !strings.Contains(err.Error(), "would not keep its meaning") || !strings.Contains(err.Error(), "put that expression in parentheses") {
				t.Errorf("%s of %.80q: %v", check, sql, err)
			}
		}
	}
}

func TestParenthesesAreAddedOnlyWhereTheGatewayWouldRegroup(t *testing.T) {
	cases := map[string]string{
		`CREATE TABLE t (a text COLLATE "C", b int CHECK (b > @ -1))`:                      "",
		`ALTER TABLE t ALTER COLUMN name TYPE text COLLATE "C" USING name`:                 "",
		`CREATE ROLE "a ""quoted"" name"`:                                                  "",
		"DROP MIGRATION m WHEN (lag_bytes = @ -1)":                                         "",
		"CREATE VIEW v AS SELECT a NOT IN (SELECT 1) IS NULL AS n FROM t":                  "",
		`SELECT a, - -b FROM f() AS t(a text COLLATE "C", b int)`:                          `SELECT a, - (-b) FROM f() AS t(a text COLLATE "C", b int)`,
		"CREATE TABLE c AS SELECT - -a AS n FROM t":                                        "CREATE TABLE c AS SELECT - (-a) AS n FROM t",
		"INSERT INTO t (a) SELECT - -a FROM t":                                             "INSERT INTO t (a) SELECT - (-a) FROM t",
		"DELETE FROM t WHERE a = @ -1":                                                     "DELETE FROM t WHERE a = @ (-1)",
		"MERGE INTO t USING u ON t.a = u.a WHEN MATCHED THEN UPDATE SET a = - -u.a":        "MERGE INTO t USING u ON t.a = u.a WHEN MATCHED THEN UPDATE SET a = - (-u.a)",
		"UPDATE t SET a = 1 WHERE b NOT IN (SELECT 1) AND c IS NOT DOCUMENT":               "",
		"SELECT name json, - -a FROM t":                                                    "SELECT name json, - (-a) FROM t",
		"CREATE OPERATOR ** (LEFTARG = int, RIGHTARG = int, FUNCTION = f, COMMUTATOR = *)": "",
		"SELECT -5, - 5, a - -5, a = -5, (-5), (a + b) * c, NOT (NOT a), - (-a) FROM t":    "",
	}
	for sql, sent := range cases {
		if sent == "" {
			sent = sql
		}
		checked, err := CheckWrite(sql)
		if err != nil {
			t.Errorf("CheckWrite rejected %q: %v", sql, err)
			continue
		}
		if checked.Text() != sent {
			t.Errorf("CheckWrite sends %q as %q, want %q", sql, checked.Text(), sent)
		}
	}
}

func TestALongListOfExpressionsToFixIsSent(t *testing.T) {
	const columns = 200
	given := strings.Repeat("a NOT IN (SELECT 1) IS NULL, ", columns)
	sent := strings.Repeat("(a NOT IN (SELECT 1)) IS NULL, ", columns)
	checked, err := CheckRead("SELECT " + given + "a FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if checked.Text() != "SELECT "+sent+"a FROM t" {
		t.Errorf("CheckRead sends %.200q", checked.Text())
	}
}

func TestAPlaceThatChangesAnythingElseIsNotTaken(t *testing.T) {
	sql := "SELECT - -a FROM t"
	tree, err := parseOne(sql)
	if err != nil {
		t.Fatal(err)
	}
	operators, rest := grouping(tree)
	if form := parenthesizedForm(sql, operators, rest); form == nil || form.text != "SELECT - (-a) FROM t" {
		t.Errorf("parenthesizedForm of %q: %+v", sql, form)
	}
	if form := parenthesizedForm(sql, operators, "SELECT #1 FROM u"); form != nil {
		t.Errorf("parenthesizedForm takes %q although the rest of the statement differs", form.text)
	}
}

func TestTheParserCorpusIsSentAsGiven(t *testing.T) {
	read, written := 0, 0
	for _, sql := range parserCorpus(t) {
		checked, err := CheckRead(sql)
		if err == nil {
			read++
			assertSentAsGiven(t, "CheckRead", sql, checked)
		} else if strings.Contains(err.Error(), "would not keep its meaning") {
			t.Errorf("CheckRead of %q: %v", sql, err)
		}
		change, err := CheckWrite(sql)
		if err == nil {
			written++
			assertSentAsGiven(t, "CheckWrite", sql, change)
		} else if strings.Contains(err.Error(), "would not keep its meaning") {
			t.Errorf("CheckWrite of %q: %v", sql, err)
		}
	}
	if read < 20000 || written < 50000 {
		t.Errorf("only %d read and %d write statements of the corpus passed; it is not being read", read, written)
	}
}

func assertSentAsGiven(t *testing.T, check, sql string, statement Statement) {
	t.Helper()
	if statement.Text() != sql {
		t.Errorf("%s sends %q as %q", check, sql, statement.Text())
	}
}

func parserCorpus(t *testing.T) []string {
	t.Helper()
	parserPackage, err := build.Import("github.com/multigres/multigres/go/common/parser", ".", build.FindOnly)
	if err != nil {
		t.Fatal(err)
	}
	statements := map[string]bool{}
	err = filepath.WalkDir(filepath.Join(parserPackage.Dir, "testdata"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || filepath.Ext(path) != ".json" {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var content any
		if err := json.Unmarshal(raw, &content); err != nil {
			return err
		}
		collectStrings(content, statements)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return sortedKeys(statements)
}

func collectStrings(value any, into map[string]bool) {
	switch value := value.(type) {
	case string:
		into[value] = true
	case []any:
		for _, item := range value {
			collectStrings(item, into)
		}
	case map[string]any:
		for _, item := range value {
			collectStrings(item, into)
		}
	}
}

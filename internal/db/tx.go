package db

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JoongHyuk-Shin/multigres-mcp/internal/sqlguard"
)

type control string

const (
	lockTimeoutValue = "2s"
	searchPathValue  = `pg_catalog, "$user", public`
)

const (
	beginReadOnly control = "BEGIN TRANSACTION READ ONLY"
	beginWrite    control = "BEGIN"
	rollback      control = "ROLLBACK"
	commit        control = "COMMIT"
	searchPath    control = "SET LOCAL search_path = " + searchPathValue
	lockTimeout   control = "SET LOCAL lock_timeout = '" + lockTimeoutValue + "'"
	toolSavepoint control = "SAVEPOINT multigres_mcp_tool"
	toolRollback  control = "ROLLBACK TO SAVEPOINT multigres_mcp_tool"
	trySavepoint  control = "SAVEPOINT multigres_mcp_try"
	tryRollback   control = "ROLLBACK TO SAVEPOINT multigres_mcp_try"
	tryRelease    control = "RELEASE SAVEPOINT multigres_mcp_try"
)

type Query string

const (
	sessionQuery Query = `SELECT pg_catalog.pg_backend_pid(),
       (SELECT a.backend_start FROM pg_catalog.pg_stat_activity a WHERE a.pid = pg_catalog.pg_backend_pid()),
       (SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'hypopg'),
       CASE WHEN pg_catalog.pg_has_role('pg_read_all_settings', 'USAGE') THEN pg_catalog.current_setting('data_directory') END,
       pg_catalog.current_setting('statement_timeout'),
       pg_catalog.current_setting('client_encoding'),
       pg_catalog.current_setting('standard_conforming_strings'),
       pg_catalog.current_setting('server_encoding'),
       pg_catalog.current_setting('default_transaction_read_only')`
	advisoryCountQuery  Query = "SELECT pg_catalog.count(*) FROM pg_catalog.pg_locks WHERE locktype = 'advisory' AND pid = pg_catalog.pg_backend_pid()"
	advisoryUnlockQuery Query = "SELECT pg_catalog.pg_advisory_unlock_all()"
	terminateQuery      Query = `SELECT pg_catalog.pg_terminate_backend(a.pid, 3000)
FROM pg_catalog.pg_stat_activity a
WHERE a.pid = $1 AND a.backend_start = $2`
	temporaryQuery Query = `SELECT pg_catalog.count(*) FROM (
          SELECT relnamespace AS namespace FROM pg_catalog.pg_class
UNION ALL SELECT collnamespace FROM pg_catalog.pg_collation
UNION ALL SELECT connamespace FROM pg_catalog.pg_constraint
UNION ALL SELECT connamespace FROM pg_catalog.pg_conversion
UNION ALL SELECT defaclnamespace FROM pg_catalog.pg_default_acl
UNION ALL SELECT extnamespace FROM pg_catalog.pg_extension
UNION ALL SELECT opcnamespace FROM pg_catalog.pg_opclass
UNION ALL SELECT oprnamespace FROM pg_catalog.pg_operator
UNION ALL SELECT opfnamespace FROM pg_catalog.pg_opfamily
UNION ALL SELECT pronamespace FROM pg_catalog.pg_proc
UNION ALL SELECT stxnamespace FROM pg_catalog.pg_statistic_ext
UNION ALL SELECT cfgnamespace FROM pg_catalog.pg_ts_config
UNION ALL SELECT dictnamespace FROM pg_catalog.pg_ts_dict
UNION ALL SELECT prsnamespace FROM pg_catalog.pg_ts_parser
UNION ALL SELECT tmplnamespace FROM pg_catalog.pg_ts_template
UNION ALL SELECT typnamespace FROM pg_catalog.pg_type) objects
WHERE namespace = pg_catalog.pg_my_temp_schema() AND namespace <> 0`
	hypopgCountTemplate  Query = "SELECT (SELECT pg_catalog.count(*) FROM %[1]s.hypopg()), (SELECT pg_catalog.count(*) FROM %[1]s.hypopg_hidden_indexes())"
	hypopgResetTemplate  Query = "SELECT %[1]s.hypopg_reset(), %[1]s.hypopg_unhide_all_indexes()"
	hypopgCreateTemplate Query = "SELECT indexrelid, indexname FROM %[1]s.hypopg_create_index($1)"
	hypopgSizeTemplate   Query = "SELECT %[1]s.hypopg_relation_size($1)"
	shadowQuery          Query = `SELECT DISTINCT p.proname, n.nspname
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
WHERE p.proname = ANY($1) AND n.nspname <> 'pg_catalog'
ORDER BY 1, 2`
	fieldCallQuery Query = `SELECT DISTINCT p.proname, n.nspname
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
WHERE p.proname = ANY($1) AND p.pronargs >= 1 AND p.pronargs - p.pronargdefaults <= 1
ORDER BY 1, 2`
)

var (
	sessionTemplate  = sessionQuery
	countTemplate    = hypopgCountTemplate
	endResetTemplate = hypopgResetTemplate
	createTemplate   = hypopgCreateTemplate
	sizeTemplate     = hypopgSizeTemplate
	endSessionQuery  = terminateQuery
)

type Tx struct {
	conn           *pgx.Conn
	plan           Plan
	session        session
	hypopgSchema   string
	dataDirectory  string
	canceler       *canceler
	temporary      int64
	settings       string
	sessionTimeout string
	serverEncoding string
}

func (t *Tx) BackendPID() int32 { return t.session.pid }

func (t *Tx) Settings() string { return t.settings }

func (t *Tx) SessionTimeout() string { return t.sessionTimeout }

func (t *Tx) DataDirectory() string { return t.dataDirectory }

func (t *Tx) HasHypopg() bool { return t.hypopgSchema != "" }

func (t *Tx) Query(ctx context.Context, q Query, args ...any) (pgx.Rows, error) {
	return t.conn.Query(ctx, string(q), args...)
}

func (t *Tx) QueryRow(ctx context.Context, q Query, args ...any) pgx.Row {
	return t.conn.QueryRow(ctx, string(q), args...)
}

func (t *Tx) QueryChecked(ctx context.Context, statement sqlguard.Statement) (pgx.Rows, error) {
	return t.queryText(ctx, statement.Text())
}

func (t *Tx) queryText(ctx context.Context, text string) (pgx.Rows, error) {
	return t.conn.Query(ctx, text, pgx.QueryExecModeExec, pgx.QueryResultFormats{pgx.TextFormatCode})
}

func (t *Tx) ExplainGeneric(ctx context.Context, checked *sqlguard.Checked, json bool) ([]string, error) {
	text, sent, err := checked.GenericPlanText(json)
	if err != nil {
		return nil, err
	}
	if err := t.CheckShadowing(ctx, sent); err != nil {
		return nil, err
	}
	results, err := t.conn.PgConn().Exec(ctx, text).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, fmt.Errorf("expected one result from the generic plan, got %d", len(results))
	}
	lines := make([]string, 0, len(results[0].Rows))
	for _, row := range results[0].Rows {
		if len(row) != 1 {
			return nil, fmt.Errorf("expected one column in the generic plan, got %d", len(row))
		}
		lines = append(lines, string(row[0]))
	}
	return lines, nil
}

func (t *Tx) Try(ctx context.Context, fn func() error) error {
	if _, err := t.conn.Exec(ctx, string(trySavepoint)); err != nil {
		return err
	}
	fnErr := fn()
	cleanupCtx, cancel := detached(ctx)
	defer cancel()
	if fnErr != nil {
		for _, statement := range []control{tryRollback, tryRelease} {
			if _, err := t.conn.Exec(cleanupCtx, string(statement)); err != nil {
				return errors.Join(fnErr, err)
			}
		}
		return fnErr
	}
	_, err := t.conn.Exec(cleanupCtx, string(tryRelease))
	return err
}

func (t *Tx) CreateHypotheticalIndex(ctx context.Context, definition string) (uint32, string, error) {
	if !t.plan.Hypopg {
		return 0, "", errors.New("this transaction was not opened for hypothetical indexes")
	}
	if !t.HasHypopg() {
		return 0, "", ErrNoHypopg
	}
	var oid uint32
	var name string
	err := t.conn.QueryRow(ctx, t.hypopg(createTemplate), definition).Scan(&oid, &name)
	return oid, name, err
}

func (t *Tx) HypotheticalIndexSize(ctx context.Context, oid uint32) (int64, error) {
	if !t.plan.Hypopg || !t.HasHypopg() {
		return 0, errors.New("this transaction has no hypothetical indexes to measure")
	}
	var size int64
	err := t.conn.QueryRow(ctx, t.hypopg(sizeTemplate), oid).Scan(&size)
	return size, err
}

var ErrNotSent = errors.New("the statement was not sent")

func (t *Tx) CheckShadowing(ctx context.Context, checked *sqlguard.Checked) error {
	if err := t.checkFieldCalls(ctx, checked.FieldNames()); err != nil {
		return err
	}
	names := checked.UnqualifiedFunctions()
	if len(names) == 0 {
		return nil
	}
	shadows, err := t.functionsNamed(ctx, shadowQuery, names)
	if err != nil {
		return fmt.Errorf("%w: could not check for functions with the same name outside pg_catalog: %w", ErrNotSent, err)
	}
	if len(shadows) == 0 {
		return nil
	}
	var found, prefixed, avoided []string
	for _, shadow := range shadows {
		found = append(found, shadow.Schema+"."+shadow.Name)
		if slices.Contains(prefixed, shadow.Name) || slices.Contains(avoided, shadow.Name) {
			continue
		}
		if checked.IsFixedByPrefix(shadow.Name) {
			prefixed = append(prefixed, shadow.Name)
		} else {
			avoided = append(avoided, shadow.Name)
		}
	}
	return shadowedError(found, prefixed, avoided)
}

func (t *Tx) checkFieldCalls(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}
	if unchecked := namesReadByEncoding(names, t.serverEncoding); len(unchecked) > 0 {
		return fmt.Errorf("%w: PostgreSQL shortens and lowercases names in the database's server_encoding, so this server checks names that are not plain ASCII or are %d bytes or longer only when server_encoding is UTF8, and here it is %s (%s); to read a column with one of these names, write the column name without the table name in front", ErrNotSent, shortestTruncatedName, t.serverEncoding, strings.Join(unchecked, ", "))
	}
	functions, err := t.functionsNamed(ctx, fieldCallQuery, names)
	if err != nil {
		return fmt.Errorf("%w: could not check whether the names after a dot are function names: %w", ErrNotSent, err)
	}
	refused := refusedFieldCalls(functions)
	if len(refused) == 0 {
		return nil
	}
	return fmt.Errorf("%w: PostgreSQL reads x.name and (expression).name as a call of the function name when there is no column or field of that name, and these functions are not allowed in read-only SQL (%s); to read a column with one of these names, write the column name without the table name in front", ErrNotSent, strings.Join(refused, ", "))
}

const (
	maxIdentifierBytes    = 63
	shortestTruncatedName = maxIdentifierBytes - utf8.UTFMax + 1
)

func namesReadByEncoding(names []string, serverEncoding string) []string {
	if serverEncoding == "UTF8" {
		return nil
	}
	var unchecked []string
	for _, name := range names {
		if len(name) >= shortestTruncatedName || !isASCII(name) {
			unchecked = append(unchecked, strconv.Quote(name))
		}
	}
	return unchecked
}

func isASCII(name string) bool {
	for i := 0; i < len(name); i++ {
		if name[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func refusedFieldCalls(functions []catalogFunction) []string {
	var refused []string
	for _, function := range functions {
		if !sqlguard.AllowsFieldCall(function.Schema, function.Name) {
			refused = append(refused, function.Schema+"."+function.Name)
		}
	}
	return refused
}

type catalogFunction struct {
	Name   string
	Schema string
}

func (t *Tx) functionsNamed(ctx context.Context, query Query, names []string) ([]catalogFunction, error) {
	rows, err := t.conn.Query(ctx, string(query), names)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[catalogFunction])
}

func shadowedError(found, prefixed, avoided []string) error {
	var steps []string
	if len(prefixed) > 0 {
		steps = append(steps, fmt.Sprintf("write %s with the pg_catalog. prefix", strings.Join(prefixed, ", ")))
	}
	if len(avoided) > 0 {
		steps = append(steps, fmt.Sprintf("write the statement without calling %s, by name or through SQL syntax that the Multigres gateway rewrites into a call without the pg_catalog. prefix, such as TRIM (btrim) or AT TIME ZONE (timezone): adding the prefix does not help, because the gateway can send these calls without it", strings.Join(avoided, ", ")))
	}
	return fmt.Errorf("%w: functions with the same name exist outside pg_catalog (%s); %s", ErrNotSent, strings.Join(found, ", "), strings.Join(steps, "; "))
}

func (t *Tx) ResetHypothetical(ctx context.Context) error {
	if !t.plan.Hypopg || !t.HasHypopg() {
		return errors.New("this transaction has no hypothetical indexes to reset")
	}
	_, err := t.conn.Exec(ctx, t.hypopg(hypopgResetTemplate))
	return err
}

func (t *Tx) hypopg(template Query) string {
	return fmt.Sprintf(string(template), pgx.Identifier{t.hypopgSchema}.Sanitize())
}

var ErrNoHypopg = errors.New("the hypopg extension is not installed in this database (it is not in the Multigres docker image; install the package on every node and run CREATE EXTENSION hypopg)")

func (d *DB) run(ctx context.Context, pool *pgxpool.Pool, begin control, finish control, plan Plan, fn func(context.Context, *Tx) error) (Report, error) {
	pooled, tx, err := d.acquire(ctx, pool, begin, finish, plan)
	if err != nil {
		return Report{}, err
	}
	conn := pooled.Conn()
	report := Report{BackendPID: tx.session.pid, Hypopg: plan.Hypopg}
	callCtx, cancel := context.WithTimeout(ctx, plan.callTimeout())
	fnErr := fn(callCtx, tx)
	if fnErr == nil && finish == commit {
		fnErr = tx.checkTemporary(callCtx)
	}
	cancel()
	cleanupCtx, cancelCleanup := detached(ctx)
	defer cancelCleanup()
	if err := tx.settle(cleanupCtx, fnErr != nil || finish == rollback, &report); err != nil {
		report.CleanupError = err
		terminateErr := tx.terminate(ctx, &report)
		report.MayHaveLeft = terminateErr != nil
		report.ConnectionLost = conn.IsClosed()
		hand(pooled, false)
		return report, cleanupFailure(fnErr, err, terminateErr, finish == commit)
	}
	end := finish
	if fnErr != nil {
		end = rollback
	}
	if _, err := conn.Exec(cleanupCtx, string(end)); err != nil {
		hand(pooled, false)
		if end == commit {
			return report, fmt.Errorf("COMMIT did not return a success reply, so whether the write was committed is unknown; check the data before running it again: %w", err)
		}
		return report, errors.Join(fnErr, fmt.Errorf("ROLLBACK failed: %w", err))
	}
	hand(pooled, true)
	return report, fnErr
}

func cleanupFailure(fnErr, cleanupErr, terminateErr error, committing bool) error {
	errs := []error{fnErr}
	switch {
	case committing:
		errs = append(errs, fmt.Errorf("cleanup failed, so the transaction was not committed: %w", cleanupErr))
	case terminateErr != nil:
		errs = append(errs, fmt.Errorf("cleanup failed: %w", cleanupErr))
	}
	if terminateErr != nil {
		errs = append(errs, fmt.Errorf("the session could not be ended either: %w", terminateErr))
	}
	return errors.Join(errs...)
}

func (d *DB) acquire(ctx context.Context, pool *pgxpool.Pool, begin control, finish control, plan Plan) (*pgxpool.Conn, *Tx, error) {
	openCtx, cancel := context.WithTimeout(ctx, openTimeout)
	defer cancel()
	pooled, err := pool.Acquire(openCtx)
	if err != nil {
		return nil, nil, err
	}
	tx, err := open(openCtx, pooled.Conn(), begin, plan)
	if err == nil && finish == commit {
		err = tx.QueryRow(openCtx, temporaryQuery).Scan(&tx.temporary)
	}
	if err != nil {
		hand(pooled, false)
		return nil, nil, err
	}
	tx.canceler = d.canceler
	return pooled, tx, nil
}

func (t *Tx) checkTemporary(ctx context.Context) error {
	var now int64
	if err := t.QueryRow(ctx, temporaryQuery).Scan(&now); err != nil {
		return err
	}
	if now > t.temporary {
		return fmt.Errorf("the statement created %d objects in the session's temporary schema, which would stay on the gateway's pooled connection after this call; it was rolled back", now-t.temporary)
	}
	return nil
}

func (t *Tx) settle(ctx context.Context, rollbackTool bool, report *Report) error {
	if rollbackTool {
		if _, err := t.conn.Exec(ctx, string(toolRollback)); err != nil {
			return err
		}
	}
	return t.cleanup(ctx, report)
}

func (p Plan) callTimeout() time.Duration {
	if p.CallTimeout > 0 {
		return p.CallTimeout
	}
	return p.Timeout + clientMargin
}

func open(ctx context.Context, conn *pgx.Conn, begin control, plan Plan) (*Tx, error) {
	settings := fmt.Sprintf("statement_timeout %dms, lock_timeout %s", plan.Timeout.Milliseconds(), lockTimeoutValue)
	statements := []control{begin, searchPath, lockTimeout}
	if begin == beginWrite {
		statements = []control{begin, lockTimeout}
	} else {
		settings += ", search_path " + searchPathValue
	}
	for _, statement := range statements {
		if _, err := conn.Exec(ctx, string(statement)); err != nil {
			return nil, err
		}
	}
	tx := &Tx{conn: conn, plan: plan, settings: settings}
	var schema, dataDirectory *string
	var encoding, conforming, readOnly string
	if err := conn.QueryRow(ctx, string(sessionTemplate)).Scan(&tx.session.pid, &tx.session.start, &schema, &dataDirectory, &tx.sessionTimeout, &encoding, &conforming, &tx.serverEncoding, &readOnly); err != nil {
		return nil, err
	}
	refusal := checkStatementReading(encoding, conforming)
	if refusal == nil && begin == beginReadOnly {
		refusal = checkReadOnlyDefault(readOnly)
	}
	if refusal != nil {
		return nil, tx.endRefusedSession(ctx, refusal)
	}
	watchSession(conn, tx.session)
	if _, err := conn.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", plan.Timeout.Milliseconds())); err != nil {
		return nil, err
	}
	if schema != nil {
		tx.hypopgSchema = *schema
	}
	if dataDirectory != nil {
		tx.dataDirectory = *dataDirectory
	}
	if plan.Hypopg && tx.HasHypopg() {
		if _, err := conn.Exec(ctx, tx.hypopg(hypopgResetTemplate)); err != nil {
			return nil, err
		}
	}
	if _, err := conn.Exec(ctx, string(toolSavepoint)); err != nil {
		return nil, err
	}
	return tx, nil
}

func checkStatementReading(encoding, conforming string) error {
	if encoding == clientEncoding && conforming == conformingStrings {
		return nil
	}
	return fmt.Errorf("this session has client_encoding %s and standard_conforming_strings %s, so nothing was sent: this server checks a statement as PostgreSQL reads it with client_encoding %s and standard_conforming_strings %s and connects with those values, but a session can have others, from -c settings in the options of DATABASE_URI, of PGOPTIONS or of the connection service named by service= in DATABASE_URI or by PGSERVICE, which the Multigres gateway applies over the connection's own, from a function or trigger that changed them with set_config in an earlier write, which keeps them for the rest of the session, or, through the Multigres gateway, from a pooled server connection on which another client set them; remove these settings from those options if they have them", encoding, conforming, clientEncoding, conformingStrings)
}

func checkReadOnlyDefault(value string) error {
	if value == "on" {
		return nil
	}
	return fmt.Errorf("this session has %s %s, so nothing was sent: read-only sessions connect with %s so that a statement run after its transaction has ended is still read-only, but the Multigres gateway can give a session another value, either from a -c %s whose name is not written in lower case in the options of DATABASE_URI, of PGOPTIONS or of the connection service named by service= in DATABASE_URI or by PGSERVICE, or from a pooled server connection on which another client set it; remove that setting from those options or write its name in lower case if they have it", readOnlyDefault, value, readOnlyOption, readOnlyDefault)
}

func (t *Tx) endRefusedSession(ctx context.Context, refusal error) error {
	if err := t.terminateSession(ctx); err != nil {
		return fmt.Errorf("%w; the server could not end this Postgres session (pid %d), so the next call may be given it again: %w", refusal, t.session.pid, err)
	}
	return fmt.Errorf("%w; the server ended this Postgres session (pid %d), so the next call starts on another one", refusal, t.session.pid)
}

func (t *Tx) cleanup(ctx context.Context, report *Report) error {
	if t.HasHypopg() {
		indexes, hidden, err := t.countHypopg(ctx)
		if err != nil {
			return err
		}
		report.HypotheticalFound = indexes
		report.HiddenFound = hidden
		if t.plan.Hypopg || indexes > 0 || hidden > 0 {
			if _, err := t.conn.Exec(ctx, t.hypopg(endResetTemplate)); err != nil {
				return err
			}
			indexes, hidden, err = t.countHypopg(ctx)
			if err != nil {
				return err
			}
			report.HypotheticalAfter = indexes
			report.HiddenAfter = hidden
			report.HypopgRecounted = true
			if indexes != 0 || hidden != 0 {
				return fmt.Errorf("hypopg still reports %d hypothetical and %d hidden indexes after reset", indexes, hidden)
			}
		}
	}
	var locks int64
	if err := t.conn.QueryRow(ctx, string(advisoryCountQuery)).Scan(&locks); err != nil {
		return err
	}
	if locks == 0 {
		return nil
	}
	if _, err := t.conn.Exec(ctx, string(advisoryUnlockQuery)); err != nil {
		return err
	}
	var after int64
	if err := t.conn.QueryRow(ctx, string(advisoryCountQuery)).Scan(&after); err != nil {
		return err
	}
	report.AdvisoryReleased = int(locks - after)
	return nil
}

func (t *Tx) countHypopg(ctx context.Context) (int64, int64, error) {
	var indexes, hidden int64
	err := t.conn.QueryRow(ctx, t.hypopg(countTemplate)).Scan(&indexes, &hidden)
	return indexes, hidden, err
}

func (t *Tx) terminate(ctx context.Context, report *Report) error {
	ownCtx, cancelOwn := detached(ctx)
	defer cancelOwn()
	err := t.terminateSession(ownCtx)
	if err != nil {
		separateCtx, cancelSeparate := detached(ctx)
		defer cancelSeparate()
		if separateErr := t.canceler.terminateSession(separateCtx, t.session); separateErr != nil {
			return errors.Join(err, separateErr)
		}
	}
	report.SessionTerminated = true
	return nil
}

func (t *Tx) terminateSession(ctx context.Context) error {
	var ended bool
	return endedOrError(t.conn.QueryRow(ctx, string(endSessionQuery), t.session.pid, t.session.start).Scan(&ended), ended)
}

func endedOrError(err error, ended bool) error {
	switch {
	case isTerminated(err), err == nil && ended:
		return nil
	case errors.Is(err, pgx.ErrNoRows):
		return errors.New("the session was not found, so its end is not confirmed")
	case err == nil:
		return errors.New("the session did not end within 3 seconds of pg_terminate_backend")
	default:
		return err
	}
}

func hand(pooled *pgxpool.Conn, reusable bool) {
	unwatchSession(pooled.Conn())
	if reusable {
		pooled.Release()
		return
	}
	conn := pooled.Hijack()
	closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Close(closeCtx)
}

func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
}

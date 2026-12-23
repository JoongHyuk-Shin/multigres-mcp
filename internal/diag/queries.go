package diag

import "github.com/JoongHyuk-Shin/multigres-mcp/internal/db"

const (
	maxTotalConnections = 500
	maxIdleConnections  = 100
	hitRateThreshold    = 95.0
	maxIndexScans       = 50
	minIndexBloat       = 100 * 1024 * 1024
	sequenceThreshold   = 0.9
	maxSequenceRows     = 20
	sequencesPerRead    = 200
)

const (
	sessionCountsQuery db.Query = `SELECT pg_catalog.count(*) FILTER (WHERE application_name = $1), pg_catalog.count(*) FILTER (WHERE state IS NULL AND query = '<insufficient privilege>'), pg_catalog.count(*)
FROM pg_catalog.pg_stat_activity`
	extensionSchemaQuery db.Query = `SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = $1`

	deadRowsQuery db.Query = `SELECT schemaname, relname, n_dead_tup, n_live_tup,
       pg_catalog.round(n_dead_tup::numeric / nullif(n_live_tup + n_dead_tup, 0), 4)::float8 AS dead_fraction,
       pg_catalog.pg_total_relation_size(relid) AS total_bytes
FROM pg_catalog.pg_stat_user_tables
ORDER BY n_dead_tup DESC, relname
LIMIT 20`
	freeSpaceTemplate db.Query = `SELECT n.nspname AS schema, c.relname AS table, s.table_len, s.dead_tuple_count, s.dead_tuple_len,
       s.approx_free_space, s.approx_free_percent
FROM (SELECT c.oid FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\_toast%%'
      ORDER BY pg_catalog.pg_relation_size(c.oid) DESC LIMIT 10) big
JOIN pg_catalog.pg_class c ON c.oid = big.oid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL %[1]s.pgstattuple_approx(c.oid::regclass) s
ORDER BY s.table_len DESC`

	wraparoundQuery db.Query = `SELECT schema, "table", transactions_left, multixacts_left
FROM (SELECT n.nspname AS schema, c.relname AS "table",
             2146483648 - greatest(pg_catalog.age(c.relfrozenxid), pg_catalog.age(t.relfrozenxid)) AS transactions_left,
             2146483648 - greatest(pg_catalog.mxid_age(c.relminmxid), pg_catalog.mxid_age(t.relminmxid)) AS multixacts_left
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      LEFT JOIN pg_catalog.pg_class t ON c.reltoastrelid = t.oid
      WHERE c.relkind IN ('r', 'm')) ages
WHERE transactions_left < 10000000 OR multixacts_left < 10000000
ORDER BY least(transactions_left, multixacts_left), schema, "table"`
	freezeSettingsQuery db.Query = `SELECT pg_catalog.current_setting('vacuum_freeze_table_age')::bigint,
       pg_catalog.current_setting('autovacuum_freeze_max_age')::bigint,
       pg_catalog.current_setting('vacuum_multixact_freeze_table_age')::bigint,
       pg_catalog.current_setting('autovacuum_multixact_freeze_max_age')::bigint,
       pg_catalog.age(d.datfrozenxid)::bigint, pg_catalog.mxid_age(d.datminmxid)::bigint
FROM pg_catalog.pg_database d
WHERE d.datname = pg_catalog.current_database()`
	aggressiveListQuery db.Query = `WITH owners AS (
  SELECT c.oid, n.nspname, c.relname, c.reltoastrelid, c.reloptions
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind IN ('r', 'm') AND c.relpersistence <> 't' AND n.nspname NOT IN ('pg_catalog', 'information_schema')
), parts AS (
  SELECT o.nspname, o.relname, NULL::text AS toast, o.oid, o.reloptions AS options
  FROM owners o
  UNION ALL
  SELECT o.nspname, o.relname, t.oid::pg_catalog.regclass::text, t.oid, coalesce(t.reloptions, o.reloptions)
  FROM owners o
  JOIN pg_catalog.pg_class t ON t.oid = o.reltoastrelid
), limits AS (
  SELECT p.nspname, p.relname, p.toast, p.oid,
         pg_catalog.age(c.relfrozenxid)::bigint AS xid_age,
         pg_catalog.mxid_age(c.relminmxid)::bigint AS mxid_age,
         least(coalesce((SELECT o.option_value FROM pg_catalog.pg_options_to_table(p.options) o WHERE o.option_name = 'autovacuum_freeze_table_age')::bigint,
                        pg_catalog.current_setting('vacuum_freeze_table_age')::bigint),
               pg_catalog.trunc(pg_catalog.current_setting('autovacuum_freeze_max_age')::float8 * 0.95::float8)::bigint) AS xid_aggressive_at,
         least(coalesce((SELECT o.option_value FROM pg_catalog.pg_options_to_table(p.options) o WHERE o.option_name = 'autovacuum_multixact_freeze_table_age')::bigint,
                        pg_catalog.current_setting('vacuum_multixact_freeze_table_age')::bigint),
               pg_catalog.trunc(pg_catalog.current_setting('autovacuum_multixact_freeze_max_age')::float8 * 0.95::float8)::bigint) AS mxid_aggressive_at
  FROM parts p
  JOIN pg_catalog.pg_class c ON c.oid = p.oid
), ranked AS (
  SELECT nspname AS schema, relname AS "table", toast, oid, xid_age, xid_aggressive_at,
         xid_aggressive_at - xid_age AS transactions_until_aggressive, mxid_age, mxid_aggressive_at,
         xid_age >= xid_aggressive_at OR mxid_age >= mxid_aggressive_at AS aggressive
  FROM limits
)
SELECT schema, "table", toast, xid_age, xid_aggressive_at, transactions_until_aggressive, mxid_age, mxid_aggressive_at,
       pg_catalog.pg_relation_size(oid) AS size_bytes, aggressive AS next_autovacuum_aggressive, aggressive_total
FROM (SELECT *, pg_catalog.count(*) FILTER (WHERE aggressive) OVER () AS aggressive_total
      FROM ranked ORDER BY aggressive DESC, transactions_until_aggressive, schema, "table", toast NULLS FIRST LIMIT 10) closest
ORDER BY next_autovacuum_aggressive DESC, transactions_until_aggressive, schema, "table", toast NULLS FIRST`
	autovacuumQuery db.Query = `SELECT schemaname, relname, last_autovacuum, last_autoanalyze, autovacuum_count, autoanalyze_count, n_dead_tup
FROM pg_catalog.pg_stat_user_tables
ORDER BY last_autovacuum NULLS FIRST, relname
LIMIT 20`
	vacuumProgressQuery db.Query = `SELECT p.pid, p.relid::regclass::text AS relation, p.phase, p.heap_blks_total, p.heap_blks_scanned, p.heap_blks_vacuumed
FROM pg_catalog.pg_stat_progress_vacuum p`

	locksQuery db.Query = `SELECT w.pid AS waiting_pid, w.application_name AS waiting_application, w.wait_event_type, w.wait_event,
       (pg_catalog.now() - w.query_start)::text AS waiting_for, pg_catalog.left(w.query, 500) AS waiting_query,
       b.pid AS blocking_pid, b.application_name AS blocking_application, b.state AS blocking_state, pg_catalog.left(b.query, 500) AS blocking_query
FROM pg_catalog.pg_stat_activity w
CROSS JOIN LATERAL pg_catalog.unnest(pg_catalog.pg_blocking_pids(w.pid)) AS blocker(pid)
JOIN pg_catalog.pg_stat_activity b ON b.pid = blocker.pid
WHERE w.application_name <> $1
ORDER BY w.query_start`

	connectionsQuery db.Query = `SELECT pg_catalog.count(*), pg_catalog.count(*) FILTER (WHERE state = 'idle in transaction'), pg_catalog.count(*) FILTER (WHERE state IS NULL AND query = '<insufficient privilege>'),
       pg_catalog.current_setting('max_connections')::bigint
FROM pg_catalog.pg_stat_activity`
	sessionsQuery db.Query = `SELECT pid, application_name, state, backend_type, (pg_catalog.now() - query_start)::text AS running_for,
       (pg_catalog.now() - xact_start)::text AS transaction_for, wait_event_type, wait_event, pg_catalog.left(query, 500) AS query
FROM pg_catalog.pg_stat_activity
WHERE state IN ('active', 'idle in transaction', 'idle in transaction (aborted)') AND application_name <> $1 AND pid <> pg_catalog.pg_backend_pid()
ORDER BY coalesce(xact_start, query_start) NULLS LAST
LIMIT 30`
	waitsQuery db.Query = `SELECT wait_event_type, wait_event, pg_catalog.count(*) AS sessions
FROM pg_catalog.pg_stat_activity
WHERE state = 'active' AND wait_event IS NOT NULL AND application_name <> $1
GROUP BY 1, 2
ORDER BY 3 DESC, 1, 2`

	seqScanQuery db.Query = `SELECT schemaname, relname, seq_scan, seq_tup_read, idx_scan, n_live_tup
FROM pg_catalog.pg_stat_user_tables
WHERE seq_scan > 0
ORDER BY seq_tup_read DESC, relname
LIMIT 10`

	hitRatesQuery db.Query = `SELECT
  (SELECT blks_hit::float8 / nullif(blks_hit + blks_read, 0) FROM pg_catalog.pg_stat_database WHERE datname = pg_catalog.current_database()),
  (SELECT pg_catalog.sum(heap_blks_hit)::float8 / nullif(pg_catalog.sum(heap_blks_hit + heap_blks_read), 0) FROM pg_catalog.pg_statio_user_tables),
  (SELECT pg_catalog.sum(idx_blks_hit)::float8 / nullif(pg_catalog.sum(idx_blks_hit + idx_blks_read), 0) FROM pg_catalog.pg_statio_user_indexes)`

	invalidConstraintsQuery db.Query = `SELECT nsp.nspname AS schema, rel.relname AS table, con.conname AS name,
       fnsp.nspname AS referenced_schema, frel.relname AS referenced_table
FROM pg_catalog.pg_constraint con
JOIN pg_catalog.pg_class rel ON rel.oid = con.conrelid
LEFT JOIN pg_catalog.pg_class frel ON frel.oid = con.confrelid
LEFT JOIN pg_catalog.pg_namespace nsp ON nsp.oid = con.connamespace
LEFT JOIN pg_catalog.pg_namespace fnsp ON fnsp.oid = frel.relnamespace
WHERE NOT con.convalidated
ORDER BY 1, 2, 3`

	replicationLagQuery db.Query = `SELECT pg_catalog.pg_is_in_recovery(),
       CASE WHEN NOT pg_catalog.pg_is_in_recovery() THEN NULL
            WHEN pg_catalog.pg_last_wal_receive_lsn() = pg_catalog.pg_last_wal_replay_lsn() THEN 0
            ELSE extract(epoch FROM pg_catalog.now() - pg_catalog.pg_last_xact_replay_timestamp())::float8 END`
	slotsQuery db.Query = `SELECT slot_name, slot_type, database, active, wal_status, restart_lsn::text
FROM pg_catalog.pg_replication_slots
ORDER BY slot_name`
	walSendersQuery db.Query = `SELECT application_name, state, sync_state, sent_lsn::text, replay_lsn::text, replay_lag::text
FROM pg_catalog.pg_stat_replication
ORDER BY application_name`

	indexesQuery db.Query = `SELECT schemaname, t.relname, ix.relname,
       pg_catalog.regexp_replace(pg_catalog.pg_get_indexdef(i.indexrelid), '^[^\(]*\((.*)\)$', '\1'),
       pg_catalog.regexp_replace(pg_catalog.pg_get_indexdef(i.indexrelid), '.* USING ([^ ]*) \(.*', '\1'),
       i.indisunique, i.indisprimary, i.indisvalid, i.indexprs::text, i.indpred::text
FROM pg_catalog.pg_index i
JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
JOIN pg_catalog.pg_class ix ON ix.oid = i.indexrelid
LEFT JOIN pg_catalog.pg_stat_user_indexes ui ON ui.indexrelid = i.indexrelid
WHERE schemaname IS NOT NULL
ORDER BY 1, 2, 3`
	unusedIndexesQuery db.Query = `SELECT schemaname AS schema, relname AS table, indexrelname AS index,
       pg_catalog.pg_relation_size(i.indexrelid) AS size_bytes, idx_scan AS index_scans,
       pg_catalog.pg_get_indexdef(i.indexrelid) AS definition, indisprimary AS primary
FROM pg_catalog.pg_stat_user_indexes ui
JOIN pg_catalog.pg_index i ON ui.indexrelid = i.indexrelid
WHERE NOT indisunique AND idx_scan <= $1
ORDER BY pg_catalog.pg_relation_size(i.indexrelid) DESC, relname`
	indexBloatQuery db.Query = `WITH btree_column_statistics AS (
    SELECT i.indexrelid, s.null_frac, s.avg_width, s.attname IS NOT NULL AS shown
    FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid = ic.relam
    CROSS JOIN LATERAL pg_catalog.unnest(i.indkey::pg_catalog.int2[]) WITH ORDINALITY AS k(attnum, ord)
    JOIN pg_catalog.pg_attribute a
      ON a.attrelid = CASE WHEN k.attnum = 0 THEN i.indexrelid ELSE i.indrelid END
     AND a.attnum = CASE WHEN k.attnum = 0 THEN k.ord ELSE k.attnum END
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_catalog.pg_stats s
      ON s.schemaname = n.nspname AND s.tablename = c.relname AND s.attname = a.attname AND NOT s.inherited
    WHERE am.amname = 'btree'
),
index_item_sizes AS (
    SELECT n.nspname, ic.relname, ic.reltuples, ic.relpages, ic.relam, i.indrelid AS table_oid, i.indexrelid AS index_oid,
           pg_catalog.current_setting('block_size')::numeric AS bs,
           CASE WHEN pg_catalog.version() ~ 'mingw32' OR pg_catalog.version() ~ '64-bit' THEN 8 ELSE 4 END AS maxalign,
           24 AS pagehdr,
           CASE WHEN pg_catalog.max(coalesce(s.null_frac, 0)) = 0 THEN 2 ELSE 6 END AS index_tuple_hdr,
           pg_catalog.sum((1 - coalesce(s.null_frac, 0)) * coalesce(s.avg_width, 2048)) AS nulldatawidth
    FROM btree_column_statistics AS s
    JOIN pg_catalog.pg_index AS i ON i.indexrelid = s.indexrelid
    JOIN pg_catalog.pg_class AS ic ON ic.oid = i.indexrelid
    JOIN pg_catalog.pg_namespace AS n ON n.oid = ic.relnamespace
    GROUP BY 1, 2, 3, 4, 5, 6, 7
    HAVING pg_catalog.bool_and(s.shown)
),
index_aligned AS (
    SELECT maxalign, bs, nspname, relname AS index_name, reltuples, relpages, relam, table_oid, index_oid,
           (2 + maxalign - CASE WHEN index_tuple_hdr % maxalign = 0 THEN maxalign ELSE index_tuple_hdr % maxalign END
              + nulldatawidth + maxalign - CASE WHEN nulldatawidth::integer % maxalign = 0 THEN maxalign ELSE nulldatawidth::integer % maxalign END
           )::numeric AS nulldatahdrwidth, pagehdr
    FROM index_item_sizes AS s1
),
otta_calc AS (
    SELECT bs, nspname, table_oid, index_oid, index_name, relpages,
           coalesce(pg_catalog.ceil((reltuples * (4 + nulldatahdrwidth)) / (bs - pagehdr::float)) + CASE WHEN am.amname IN ('hash', 'btree') THEN 1 ELSE 0 END, 0) AS otta
    FROM index_aligned AS s2
    LEFT JOIN pg_catalog.pg_am am ON s2.relam = am.oid
),
raw_bloat AS (
    SELECT nspname, c.relname AS table_name, index_name,
           bs * (sub.relpages)::bigint AS totalbytes,
           CASE WHEN sub.relpages <= otta THEN 0 ELSE bs * (sub.relpages - otta)::bigint END AS wastedbytes,
           stat.indexrelid
    FROM otta_calc AS sub
    JOIN pg_catalog.pg_class AS c ON c.oid = sub.table_oid
    JOIN pg_catalog.pg_stat_user_indexes AS stat ON sub.index_oid = stat.indexrelid
)
SELECT nspname AS schema, table_name AS table, index_name AS index, wastedbytes::bigint AS bloat_bytes, totalbytes::bigint AS index_bytes,
       pg_catalog.pg_get_indexdef(rb.indexrelid) AS definition, indisprimary AS primary
FROM raw_bloat rb
JOIN pg_catalog.pg_index i ON i.indexrelid = rb.indexrelid
WHERE wastedbytes >= $1
ORDER BY wastedbytes DESC, index_name`
	bloatLeftOutQuery db.Query = `WITH btree_column_statistics AS (
    SELECT i.indexrelid, s.null_frac, s.avg_width, s.attname IS NOT NULL AS shown
    FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid = ic.relam
    CROSS JOIN LATERAL pg_catalog.unnest(i.indkey::pg_catalog.int2[]) WITH ORDINALITY AS k(attnum, ord)
    JOIN pg_catalog.pg_attribute a
      ON a.attrelid = CASE WHEN k.attnum = 0 THEN i.indexrelid ELSE i.indrelid END
     AND a.attnum = CASE WHEN k.attnum = 0 THEN k.ord ELSE k.attnum END
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_catalog.pg_stats s
      ON s.schemaname = n.nspname AND s.tablename = c.relname AND s.attname = a.attname AND NOT s.inherited
    WHERE am.amname = 'btree'
)
SELECT pg_catalog.count(*), pg_catalog.count(*) FILTER (WHERE ic.relpages::bigint * pg_catalog.current_setting('block_size')::bigint > $1)
FROM (SELECT indexrelid FROM btree_column_statistics GROUP BY indexrelid HAVING NOT pg_catalog.bool_and(shown)) AS l
JOIN pg_catalog.pg_class ic ON ic.oid = l.indexrelid
JOIN pg_catalog.pg_stat_user_indexes ui ON ui.indexrelid = l.indexrelid`

	unshownSequencesQuery db.Query = `SELECT sn.nspname, sc.relname
FROM pg_catalog.pg_sequences ps
JOIN pg_catalog.pg_namespace sn ON sn.nspname = ps.schemaname
JOIN pg_catalog.pg_class sc ON sc.relnamespace = sn.oid AND sc.relname = ps.sequencename
WHERE ps.last_value IS NULL AND pg_catalog.has_schema_privilege(sn.oid, 'USAGE')
  AND CASE sc.relkind WHEN 'S' THEN pg_catalog.has_sequence_privilege(sc.oid, 'SELECT') END
  AND (sc.relpersistence <> 'u' OR NOT pg_catalog.pg_is_in_recovery())`
	nextValueTemplate db.Query = `SELECT tableoid::bigint, last_value FROM %[1]s WHERE NOT is_called`
	sequencesQuery    db.Query = `WITH RECURSIVE identity_columns AS (
    SELECT d.objid AS seqid, d.refobjid AS relid, d.refobjsubid AS attnum
    FROM pg_catalog.pg_depend d
    WHERE d.classid = 'pg_catalog.pg_class'::regclass AND d.refclassid = 'pg_catalog.pg_class'::regclass AND d.deptype = 'i'
    UNION
    SELECT ic.seqid, pa.attrelid, pa.attnum
    FROM identity_columns ic
    JOIN pg_catalog.pg_attribute ta ON ta.attrelid = ic.relid AND ta.attnum = ic.attnum
    JOIN pg_catalog.pg_inherits i ON i.inhparent = ic.relid
    JOIN pg_catalog.pg_class p ON p.oid = i.inhrelid AND p.relispartition
    JOIN pg_catalog.pg_attribute pa ON pa.attrelid = p.oid AND pa.attname = ta.attname
), column_defaults AS (
    SELECT ad.adrelid AS relid, ad.adnum AS attnum, 'pg_catalog.pg_attrdef'::regclass AS catalog, ad.oid AS defaultid, pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) AS expression
    FROM pg_catalog.pg_attrdef ad
    UNION ALL
    SELECT a.attrelid, a.attnum, 'pg_catalog.pg_type'::regclass, ty.oid, pg_catalog.pg_get_expr(ty.typdefaultbin, 0)
    FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_type ty ON ty.oid = a.atttypid
    WHERE NOT a.atthasdef AND c.relkind IN ('r', 'p', 'f') AND ty.typdefaultbin IS NOT NULL
), text_names AS (
    SELECT cd.relid, cd.attnum, pg_catalog.replace(m.captured[1], '''''', '''') AS name
    FROM column_defaults cd
    CROSS JOIN LATERAL pg_catalog.regexp_matches(cd.expression, 'nextval\(\(+''((?:[^'']|'''')*)''(?:::(?:text|character varying)\)*)+::regclass\)', 'g') AS m(captured)
), named_columns AS (
    SELECT relid, attnum, CASE WHEN name ~ '^\s*(?:"(?:[^"]|"")+"|(?:[A-Za-z_]|[^\x01-\x7f])(?:[A-Za-z0-9_$]|[^\x01-\x7f])*)(?:\s*\.\s*(?:"(?:[^"]|"")+"|(?:[A-Za-z_]|[^\x01-\x7f])(?:[A-Za-z0-9_$]|[^\x01-\x7f])*))*\s*$'
                               THEN pg_catalog.parse_ident(name)::name[] END AS parts
    FROM text_names
), value_columns AS (
    SELECT d.refobjid AS seqid, cd.relid, cd.attnum
    FROM pg_catalog.pg_depend d
    JOIN column_defaults cd ON cd.catalog = d.classid AND cd.defaultid = d.objid
    WHERE d.refclassid = 'pg_catalog.pg_class'::regclass AND d.deptype = 'n'
    UNION
    SELECT seqid, relid, attnum FROM identity_columns
    UNION
    SELECT found.oid, n.relid, n.attnum
    FROM named_columns n
    CROSS JOIN LATERAL (
        SELECT sc.oid
        FROM pg_catalog.pg_class sc
        JOIN pg_catalog.pg_namespace sn ON sn.oid = sc.relnamespace
        LEFT JOIN pg_catalog.unnest(pg_catalog.current_schemas(true)) WITH ORDINALITY AS path(nspname, position) ON path.nspname = sn.nspname
        WHERE sc.relname = n.parts[pg_catalog.cardinality(n.parts)]
          AND CASE pg_catalog.cardinality(n.parts) WHEN 1 THEN path.position IS NOT NULL WHEN 2 THEN sn.nspname = n.parts[1] WHEN 3 THEN n.parts[1] = pg_catalog.current_database() AND sn.nspname = n.parts[2] ELSE false END
        ORDER BY path.position
        LIMIT 1
    ) found
), column_types AS (
    SELECT v.seqid, v.relid, v.attnum, a.atttypid AS typid
    FROM value_columns v
    JOIN pg_catalog.pg_attribute a ON a.attrelid = v.relid AND a.attnum = v.attnum
    UNION
    SELECT c.seqid, c.relid, c.attnum, ty.typbasetype
    FROM column_types c
    JOIN pg_catalog.pg_type ty ON ty.oid = c.typid
), sequence_columns AS (
    SELECT seqid, relid, attnum,
           pg_catalog.min(CASE typid WHEN 'pg_catalog.int2'::regtype THEN -32768 WHEN 'pg_catalog.int4'::regtype THEN -2147483648 END) AS type_min,
           pg_catalog.max(CASE typid WHEN 'pg_catalog.int2'::regtype THEN 32767 WHEN 'pg_catalog.int4'::regtype THEN 2147483647 END) AS type_max
    FROM column_types
    GROUP BY seqid, relid, attnum
), next_values AS (
    SELECT n.seqid, ($2::bigint[])[n.ord] AS next_value
    FROM pg_catalog.unnest($1::bigint[]) WITH ORDINALITY AS n(seqid, ord)
), sequence_rows AS (
    SELECT tn.nspname AS table_schema, t.relname AS table, a.attname AS column,
           pg_catalog.format_type(a.atttypid, a.atttypmod) AS column_type,
           sn.nspname AS sequence_schema, sc.relname AS sequence, s.seqstart AS start_value,
           (p.reached + l.steps * s.seqincrement)::bigint AS limit_value, s.seqcycle AS cycle,
           coalesce(ps.last_value, nv.next_value) IS NOT NULL AS readable, ps.last_value, nv.next_value,
           greatest(CASE WHEN ps.last_value IS NULL THEN pg_catalog.ceil(l.gone) ELSE pg_catalog.floor(l.gone) + 1 END, 0) AS given,
           greatest(l.steps + CASE WHEN ps.last_value IS NULL THEN 1 ELSE 0 END, 0) AS remaining
    FROM pg_catalog.pg_class sc
    JOIN pg_catalog.pg_namespace sn ON sn.oid = sc.relnamespace
    JOIN pg_catalog.pg_sequence s ON s.seqrelid = sc.oid
    LEFT JOIN pg_catalog.pg_sequences ps ON ps.schemaname = sn.nspname AND ps.sequencename = sc.relname
    LEFT JOIN next_values nv ON nv.seqid = sc.oid::bigint
    LEFT JOIN sequence_columns c ON c.seqid = sc.oid
    CROSS JOIN LATERAL (SELECT coalesce(ps.last_value, nv.next_value, s.seqstart)::numeric(40, 20) AS reached) p
    CROSS JOIN LATERAL (SELECT pg_catalog.floor((CASE WHEN s.seqincrement > 0 THEN least(s.seqmax, c.type_max) ELSE greatest(s.seqmin, c.type_min) END - p.reached) / s.seqincrement) AS steps,
                               (p.reached - s.seqstart) / s.seqincrement AS gone) l
    LEFT JOIN pg_catalog.pg_class t ON t.oid = c.relid
    LEFT JOIN pg_catalog.pg_namespace tn ON tn.oid = t.relnamespace
    LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.relid AND a.attnum = c.attnum
    WHERE sc.relkind = 'S' AND NOT pg_catalog.pg_is_other_temp_schema(sn.oid)
)
SELECT table_schema, "table", "column", column_type, sequence_schema, sequence, start_value, limit_value, cycle, readable, last_value, next_value,
       CASE WHEN readable THEN coalesce(given / nullif(given + remaining, 0), 1)::float8 END AS fraction_used
FROM sequence_rows
ORDER BY fraction_used DESC NULLS LAST, sequence_schema, sequence, table_schema, "table", "column"`

	nodeRoleQuery        db.Query = `SELECT pg_catalog.pg_is_in_recovery()`
	latestPromotionQuery db.Query = `SELECT coordinator_term, leader_id, created_at FROM multigres.rule_history WHERE event_type = 'promotion' ORDER BY coordinator_term DESC, leader_subterm DESC LIMIT 1`
	statementsResetQuery db.Query = `SELECT stats_reset FROM %[1]s.pg_stat_statements_info`
	databaseResetQuery   db.Query = `SELECT stats_reset FROM pg_catalog.pg_stat_database WHERE datname = pg_catalog.current_database()`
	restartedTablesQuery db.Query = `SELECT pg_catalog.count(*) FROM pg_catalog.pg_stat_user_tables s JOIN pg_catalog.pg_class c ON c.oid = s.relid WHERE s.n_live_tup = 0 AND c.reltuples > 0`
)

var (
	roleQuery            = nodeRoleQuery
	extensionLookupQuery = extensionSchemaQuery
	restartedQuery       = restartedTablesQuery
)

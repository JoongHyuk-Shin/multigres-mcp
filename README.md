# multigres-mcp

[![test](https://github.com/JoongHyuk-Shin/multigres-mcp/actions/workflows/test.yml/badge.svg?branch=main&event=push)](https://github.com/JoongHyuk-Shin/multigres-mcp/actions/workflows/test.yml) [![release](https://img.shields.io/github/v/release/JoongHyuk-Shin/multigres-mcp)](https://github.com/JoongHyuk-Shin/multigres-mcp/releases/latest)
[![JoongHyuk-Shin/multigres-mcp MCP server](https://glama.ai/mcp/servers/JoongHyuk-Shin/multigres-mcp/badges/score.svg)](https://glama.ai/mcp/servers/JoongHyuk-Shin/multigres-mcp)

An MCP server for [Multigres](https://github.com/multigres/multigres) clusters. It gives an MCP client two groups of tools:

- Postgres diagnostics through the Multigres gateway: schemas and objects, read-only SQL, query plans with hypothetical indexes, top queries, index advice and a health check, and in the unrestricted mode SQL that changes data or schema. Every tool of [postgres-mcp](https://github.com/crystaldba/postgres-mcp) has a counterpart here, so there is no need to run postgres-mcp as well.
- Cluster tools through multiadmin: cluster status, backups, node logs, and in the unrestricted mode switching the primary, starting or expiring backups, and turning automatic Postgres restarts on a node on or off.

The server is read-only by default. Write tools are registered only in the unrestricted mode.

It has been tested against a local Multigres Docker cluster built from commit `5fa0f2955ede` (2026-11-10, PostgreSQL 17.7 and 17.12, two cells) on Linux with Docker Engine. Other setups have not been tested.

## Install

Each [release](https://github.com/JoongHyuk-Shin/multigres-mcp/releases) has a `multigres-mcp-<version>.mcpb` file. It is an [MCP Bundle](https://github.com/modelcontextprotocol/mcpb): clients that install bundles ask for the settings under "Configuration" and run the server. It is also a zip file whose `server/` directory holds binaries for Linux and macOS on amd64 and arm64 and for Windows on amd64, which any other client can run directly.

## Build

Requires Go 1.26 or later.

```sh
git clone https://github.com/JoongHyuk-Shin/multigres-mcp
cd multigres-mcp
go build -o multigres-mcp ./cmd/multigres-mcp
```

The server talks MCP over standard input and output. `./multigres-mcp --help` prints the options.

`packaging/build-mcpb.sh` builds the release bundle into `dist/`. It also needs jq, Node.js and openssl.

## Configuration

Every option can be given as a flag or as an environment variable. A flag wins over the variable.

| Flag | Variable | Default | Meaning |
|---|---|---|---|
| `--database-url` | `DATABASE_URI` | none, required | Connection string of the Multigres gateway. |
| `--admin-url` | `MULTIGRES_ADMIN_URL` | none | multiadmin HTTP address. The cluster tools are registered only when it is set. |
| `--admin-token` | `MULTIGRES_ADMIN_TOKEN` | none | Bearer token for multiadmin started with `--enable-auth`. |
| `--node-host-map` | `MULTIGRES_NODE_HOST_MAP` | none | `reported=reachable` host pairs, comma separated, for the direct node connections of `read_node_log` and of the `node` option of `diagnose` and `get_top_queries`. multiadmin reports each node's host as the cluster sees it; this replaces a host that the server cannot reach. Ports are not changed. |
| `--access-mode` | `MULTIGRES_MCP_ACCESS_MODE` | `restricted` | `restricted` (read-only) or `unrestricted` (adds the write tools). |
| `--sql-timeout` | `MULTIGRES_MCP_SQL_TIMEOUT` | `25s` | Statement timeout for the SQL every tool sends. See "Things to know". |

Direct node connections reuse the user, password, database and TLS settings of `--database-url` and take the host and port from multiadmin. Where those TLS settings check the host name in the server's certificate, a node's certificate must name the node's host, or its replacement in `--node-host-map`. Unless that host is an IP address, the node is then sent its name even with `sslsni=0`.

In the local Docker cluster both nodes report the host `localhost`, while their Postgres ports are reachable only at the container's address. Find that address in the Multigres checkout with:

```sh
docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(docker compose ps -q multigres)"
```

and pass it as `--node-host-map localhost=<address>`.

## Adding it to an MCP client

With Claude Code, for the local Docker cluster (replace `172.18.0.2` with the address found above):

```sh
claude mcp add multigres -e DATABASE_URI=postgres://postgres:postgres@localhost:15432/postgres -- /path/to/multigres-mcp --admin-url http://localhost:15000 --node-host-map localhost=172.18.0.2
```

Other clients take the same command, arguments and environment in their server configuration, for example:

```json
{
  "mcpServers": {
    "multigres": {
      "type": "stdio",
      "command": "/path/to/multigres-mcp",
      "args": ["--admin-url", "http://localhost:15000", "--node-host-map", "localhost=172.18.0.2"],
      "env": {
        "DATABASE_URI": "postgres://postgres:postgres@localhost:15432/postgres"
      }
    }
  }
}
```

## Tools

| Tool | Mode | What it does |
|---|---|---|
| `list_schemas` | both | List the schemas. The `multigres` schema is internal to Multigres. |
| `list_objects` | both | List the tables, views or sequences of a schema, or every extension in the database. |
| `get_object_details` | both | Columns, constraints and indexes of a table or view, or details of a sequence or extension. |
| `execute_sql` | both | Run one read-only statement (`SELECT`, `EXPLAIN` of a `SELECT`, or `SHOW`). In both modes it only reads. |
| `explain_query` | both | The plan of a query, optionally with `ANALYZE` or with hypothetical indexes. A query with `$1` placeholders, as stored in query statistics, gets a generic plan. |
| `get_top_queries` | both | The slowest or most expensive queries, from `pg_stat_statements` and from the query statistics each gateway keeps, shown separately. |
| `analyze_workload_indexes` | both | Index advice for the workload in `pg_stat_statements`, by comparing planner costs with hypothetical indexes. Nothing is created. |
| `analyze_query_indexes` | both | The same for up to 10 given queries. |
| `diagnose` | both | Health checks: bloat, vacuum, locks, activity, waits, slow queries, missing indexes, cache, log, index health, sequences, replication and constraints. It starts with the statistics period of the node that answered. |
| `cluster_status` | both, needs `--admin-url` | Cells, databases, the primary and replicas of each shard with LSN and lag, gateways, orchestrators, recent primary changes, and whether the connected user is a superuser. |
| `list_backups` | both, needs `--admin-url` | Backups of a shard. |
| `verify_backups` | both, needs `--admin-url` | Run pgBackRest `verify` on a shard's backups, which checks that the backups and archived WAL in the repository are valid. It does not run a restore. |
| `get_backup_job_status` | both, needs `--admin-url` | Status of a backup job. |
| `read_node_log` | both, needs `--admin-url` | The end of a node's Postgres log, read over a direct connection to that node. |
| `execute_write_sql` | unrestricted | Run one statement that may change data or schema, committed if it succeeds. |
| `switch_primary` | unrestricted, needs `--admin-url` | Ask Multigres to switch a shard's primary, then report the old and new primary and terms. Multigres may elect the same node again; the tool says so and does not retry. |
| `create_backup` | unrestricted, needs `--admin-url` | Start a backup and return its job id. |
| `expire_backups` | unrestricted, needs `--admin-url` | Expire backups with the retention rules configured in the cluster. |
| `set_postgres_restarts` | unrestricted, needs `--admin-url` | Turn automatic Postgres restarts on a node on or off. |

That is 14 tools in the restricted mode and 19 in the unrestricted mode, or 9 and 10 without `--admin-url`. `diagnose` and `get_top_queries` take an optional `node` to read one node directly instead of through the gateway, for example the old primary after a failover.

## Safety

The restricted mode does not register any tool that can write. Writing SQL is a tool of its own, `execute_write_sql`, so a client permission given to `execute_sql` never covers a write, even after the server is restarted in the unrestricted mode.

Every statement that `execute_sql`, `explain_query` and `analyze_query_indexes` receive, and every query that `analyze_workload_indexes` reads from `pg_stat_statements`, passes these checks. They do not rely on each other: checks 1, 3 and 4 each stop a write on their own.

1. It is parsed with the Multigres parser. It must be exactly one statement, the top statement must be `SELECT`, `EXPLAIN` of a `SELECT`, or `SHOW`, and the tree must not contain data-changing statements, `SELECT INTO` or locking clauses. Functions must be on an allow list (the postgres-mcp list with functions that have side effects removed), and a schema-qualified function must be in `pg_catalog`. A `TABLESAMPLE` method is a function too, and only `system` and `bernoulli` are accepted. PostgreSQL also reads a name after a dot, as in `t.name` or `(expression).name`, as a call of the function `name` when there is no column or field of that name, so these names go to check 5. The Multigres gateway can send the statement rewritten from its parse tree instead of the text it received, so the rewritten statement must pass this check as well.
2. It is sent with the extended query protocol, which carries one statement only. The exception is a statement with `$1`-style parameters, which `explain_query` and the index tools plan with `EXPLAIN (GENERIC_PLAN)`: that `EXPLAIN` is sent as a simple query, with the statement written out again from its parse tree and checked again by check 1.
3. The read-only connection is opened with `default_transaction_read_only=on`, and a `DATABASE_URI` parameter of that name, in any letter case, is not sent on it. Each read transaction reads the setting back, and if it is off, sends nothing and ends that Postgres session so that the next call starts on another one. The Multigres gateway can turn it off with a `-c` for it whose name is not in lower case in the `options` of `DATABASE_URI`, of `PGOPTIONS` or of the connection service named by `service` in `DATABASE_URI` or by `PGSERVICE`, or on a pooled connection where another client set it.
4. It runs in `BEGIN TRANSACTION READ ONLY`, which is always rolled back.
5. `search_path` is pinned, and a statement is not sent if it or its rewritten form calls a function that PostgreSQL resolves through `search_path` and whose name also exists outside `pg_catalog`. The rewritten form calls some built-ins without the prefix, such as `btrim` for `TRIM(...)` and even for a written `pg_catalog.btrim(...)`. PostgreSQL also resolves the plain call forms `overlay(a, b, c)` and `substring(a, b, c)` through `search_path`, though the Multigres parser reads them as `pg_catalog` calls. A statement is also not sent if a name after a dot is the name of a function that can take a single argument, other than an allowed `pg_catalog` function, or, unless the database's encoding is UTF8, if a name after a dot is not plain ASCII or is 60 bytes or longer, because PostgreSQL may then shorten or lowercase it differently from the Multigres parser. To read a column with such a name, write the column name without the table name in front.
6. A statement timeout is set.

This covers the statements above and the functions they call directly. The bodies of objects already in the database (views, functions, operators, policies) are trusted and not checked. Against a production database, connect as a read-only role as well. `cluster_status` shows whether the connected user is a superuser.

The Multigres parser, used by the checks above and by `execute_write_sql`, reads a statement as PostgreSQL does with `client_encoding` UTF8 and `standard_conforming_strings` on. Every connection the server opens asks for these two in place of any parameter of the same name, in any letter case, in `DATABASE_URI`, and each transaction reads them back. If either differs, it sends nothing more and ends that Postgres session so that the next call starts on another one. A session can get other values in three ways: through the Multigres gateway, `-c` settings in the `options` of `DATABASE_URI`, of `PGOPTIONS` or of the connection service named by `service` in `DATABASE_URI` or by `PGSERVICE` take effect over the connection's own, so with such a setting there nothing is sent until it is removed; a function or trigger run by an earlier write can change them with `set_config` for the rest of the session; and through the gateway, another client can set them on a pooled connection.

Multigres hands pooled Postgres connections from one client to the next. Within the same transaction, the server removes the hypothetical indexes and session advisory locks a tool call may have left on its connection. If that cleanup fails, or a transaction finds the session settings above changed, it ends its own Postgres session rather than hand the state on. `execute_write_sql` rejects transaction control, session-level `SET` and `RESET`, `multigres.*` settings, hypopg functions and `setseed` (also when written after a dot, as in `(0.5).setseed`), and statements that leave session state behind (temporary objects, `PREPARE`, `LISTEN`, `DECLARE ... WITH HOLD`, `LOAD`, `DISCARD`, `DO`). Session settings (`set_config(..., false)`) and the random seed (`setseed`) changed inside the body of a function or trigger are not removed and can reach the next client of that connection; like the other object bodies, they are trusted.

Direct node connections run fixed queries only, never SQL from the model.

The multiadmin address (in full and as `host:port`), the admin token and the database password are removed from tool results and error messages. The removal replaces text, so a password that is a common word is masked wherever that word appears. A password equal to the user or database name is not masked, because results show those names; the server prints a warning when it starts.

## Things to know

- `--sql-timeout` defaults to 25s because the multipooler ends a transaction's connection when one statement runs past `--connpool-user-reserved-inactivity-timeout` (default 30s). To use a longer timeout, raise that pooler setting too.
- The results of `execute_sql` and `execute_write_sql` end with a line naming the settings the server set for that call only (`statement_timeout`, `lock_timeout`, and for reads `search_path`), and the `statement_timeout` its own session had before. The gateway enforces `statement_timeout` itself without setting it on the node, so the node's `pg_settings` shows 0 for it while `SHOW` through the gateway answers with the gateway's value.
- Cumulative statistics are kept per node. After a failover the new primary's statistics do not include what happened on the old primary. The tools that use statistics start with the period they cover; the `node` option of `diagnose` and `get_top_queries` reads another node.
- Index sizes in the advice are hypopg estimates and ignore btree deduplication. On a column with many repeated values the estimate can be several times the real size (on 200,000 rows with 1,000 distinct values: 4,644,864 bytes estimated, 1,384,448 bytes real).
- Starting with 1.4.6, hypopg creates hypothetical indexes on a table only for a role that may read all of it: `SELECT` on the table itself (column privileges are not enough) and no row-level security applying to the role. The index advisors give, by table and reason, the number of candidate indexes hypopg refused, and go on with the other tables. A read-only role, as recommended under Safety, gets no index advice for tables with row-level security unless it has `BYPASSRLS`.
- `pg_stats` shows a role no planner statistics for a table whose row-level security applies to it, nor for a column it may not read, whether they have any or not. The index advisors list such tables apart from the tables without statistics, as `ANALYZE` collects their statistics but does not show them to the role, and count their text columns as having no statistics shown in `pg_stats`. The index health check of `diagnose` estimates the bloat of a btree index from the statistics of each column and expression it holds, taken from the table's own rows and not those taken with its inheritance children; those of an expression are the index's own, which `pg_stats` shows only to superusers and roles with the privileges of the table owner or of `pg_read_all_data`. It leaves out of the estimate the btree indexes with a column or expression for which `pg_stats` shows the role no such statistics, such as one of a table not analyzed since the column or the index was created or without rows of its own when it was, and gives their number before the bloated list. If one of them is larger than 100MB by its page count in `pg_class`, which the estimate uses, and no postgres-mcp threshold is exceeded, the check says unknown.
- `pg_stat_statements` shows the text and `queryid` of other roles' queries only to superusers and roles with the privileges of `pg_read_all_stats`, and shows no text for the queries it already had after it discards its query texts. `analyze_workload_indexes` leaves such queries out of the analysis and gives their number and share of the workload weight. A read-only role, as recommended under Safety, gets advice only on its own queries unless it also has `pg_read_all_stats`.
- Postgres shows the state, query and wait of a session only to superusers, roles with the privileges of `pg_read_all_stats` and roles with the privileges of the session's role, and the state, positions and lag of a replication connection only to the first two. `diagnose` says how many sessions and replication connections its role cannot see, and `diagnose` and `get_top_queries` say how many listed `pg_stat_statements` rows hide their text and `queryid`. The activity check calls the connections idle in transaction healthy only if they stay within the postgres-mcp threshold even when every hidden session is idle in transaction. When the hidden sessions could take them over it, it says unknown, unless a postgres-mcp threshold is already exceeded, which is a warning as before.
- Postgres shows the last value of a sequence only to roles with `SELECT` or `USAGE` on it, as superusers and roles with the privileges of `pg_read_all_data` have, and its owner unless it revoked them. A sequence never used, or set back by `setval` with `is_called` false or by `RESTART`, has a next value instead, which takes `SELECT` on it and `USAGE` on its schema to read, and a standby shows neither for an unlogged sequence. The sequences check of `diagnose` looks at every sequence outside other sessions' temporary schemas, with each column whose default (its own or, without one in an ordinary, partitioned or foreign table, the default of its domain) refers to it (through `nextval`, or any other use such as `currval`) or calls `nextval` on its name in a string cast to `text` or to `varchar` without a length, and each identity column on it (a name without a schema is looked up in the search path the server sets in every read transaction, `pg_catalog, "$user", public`, which may differ from the one an application's INSERT uses; a name built by an expression or cast to a `varchar` with a length is not followed), and gives the share of its values used so far, counted from its start value up to its limit: the last one before `nextval` passes its maximum (its minimum if it counts down), or before the INSERT fails at the end of the range of a smallint or integer column, or a domain over one, if that comes first, counted in steps of its increment from its last value, or from its next value when it has no last one. It shows the 20 most used rows, and its warning counts every sequence over the postgres-mcp threshold of 90%. It counts the sequences for which its role is shown neither value, and says unknown instead of healthy when there are some and none it can read is over that threshold.
- The gateway truncates the query text it keeps to `--query-metrics-sql-max-bytes` (default 4096) without a marker. Plans and index advice use the full `pg_stat_statements` text or the full statement you give.
- `get_top_queries` shows the first 2,000 characters of each `pg_stat_statements` text and `diagnose` the first 500, with the full length and the `queryid`, so one very long statement cannot fill the 50,000-character result. The result says how to read a longer text with `execute_sql` in pieces of 20,000 characters. The lock check shows the first 500 characters of the waiting and blocking statements, and the activity check the first 500 characters of each listed session's statement. In gateway query statistics, `get_top_queries` and `diagnose` show the first 500 characters of the text each gateway kept, with the gateway's fingerprint to tell apart queries that start alike. The index advisors analyze the full text but list each skipped or costed query by its first 200 characters and full length, plus the `queryid` for workload queries, and show the first 500 characters of a skip reason.
- The Multigres parser crashes on a `COLLATE` or `IS JSON` expression without parentheses in some places, as in `name COLLATE "C" IS NULL`, and the gateway closes the connection it came from. The tools do not send such a statement and say so, and the index advisors skip such a query. Write it as `(name COLLATE "C") IS NULL`.
- The gateway sends some statements rewritten from their parse tree, as it does with a `SELECT`, `INSERT`, `UPDATE` or `DELETE` that reads `current_setting('statement_timeout')`, and the rewriting puts in no parentheses. So it changes what some valid statements mean: `a NOT IN (SELECT 1) IS NULL` becomes `NOT a IN (SELECT 1) IS NULL`, and `- -a` becomes `--a`, a comment. The tools add the parentheses to the statement you give, as in `(a NOT IN (SELECT 1)) IS NULL`, and the gateway keeps those. If they find no place where parentheses keep each operator on its operands, or the search reaches its limit, they do not send the statement and say so, and the index advisors skip such a query.
- The rewriting also loses parts other than operators, and the tools do not check for that. Known ones are `ORDER BY`, `LIMIT` and `OFFSET` after `VALUES (...)`, which it drops, `float(8)` to `float(24)`, which become `double precision`, and `"bit"` in double quotes, which becomes `bit(1)`. Do not use these in a statement that calls `current_setting` or `set_config` with `statement_timeout` or `idle_session_timeout`, or in a query with `$n` placeholders given to `explain_query` or an index advisor, whose plan is always asked for with the rewritten text.
- The tools do not send a statement nested more than 100,000 levels deep, and the index advisors skip such a query. Each term of an `AND` or `OR` chain counts as two levels, so a chain of more than about 50,000 terms is refused although Postgres accepts it. Write a chain of `OR` with `IN` or `= ANY`. The number of rows or list items does not count.
- `VACUUM` and `CREATE INDEX CONCURRENTLY` cannot run in a transaction, so `execute_write_sql` cannot run them.
- Calls to multiadmin time out after 30 seconds, with these exceptions: `verify_backups` after 10 minutes; the switch request of `switch_primary` and its wait for the new primary, together after the `wait_seconds` it is given (default 30); a second read of the primary when that wait could not read it, or of the backup list when `expire_backups` fails, after 10 seconds; and the lookup of the node that answered, which the Postgres tools add to their results, after 2 seconds.
- If `execute_write_sql` gets no reply to its `COMMIT`, it says it does not know whether the statement was committed. Check the data before sending it again.

## Tests

```sh
go test ./...
```

runs the unit tests. The integration and end-to-end tests have the build tag `cluster` and need a local Multigres Docker cluster with `pg_stat_statements` preloaded and `hypopg` installed. They switch the primary, drop and recreate the two extensions, and end sessions, so do not point them at a cluster you care about. They fail rather than skip when the cluster cannot be reached.

Start the cluster from a Multigres checkout:

```sh
git clone https://github.com/multigres/multigres
cd multigres
git checkout 5fa0f2955ede
MULTIGRES_PG_EXTRA_CONF="shared_preload_libraries = 'pg_stat_statements'" docker compose up -d --build
```

Wait until `docker compose ps` shows the container as healthy, then install `hypopg` and restart the container:

```sh
docker compose exec -u root multigres sh -c 'apt-get update -q && apt-get install -y -q --no-install-recommends postgresql-17-hypopg'
docker compose restart multigres
```

The restart is needed because installing `hypopg` can also upgrade the image's Postgres packages. Servers that were already running stay on the old version, and their new sessions fail to load PL/pgSQL (`undefined symbol`), which some tests use. When the container is healthy again, create both extensions:

```sh
docker compose exec -e PGPASSWORD=postgres multigres psql -h localhost -p 15432 -U postgres -d postgres -c 'CREATE EXTENSION pg_stat_statements' -c 'CREATE EXTENSION hypopg'
```

Then, in this repository, with `MULTIGRES_MCP_TEST_NODE_HOST` set to the container address from the `docker inspect` command above:

```sh
MULTIGRES_MCP_TEST_NODE_HOST=<address> go test -tags cluster -p 1 -count=1 -timeout 25m ./...
```

`-p 1` runs one package at a time, because the packages share the cluster's primary, extensions and connection pools. The tests use the gateway at `localhost:15432`, multiadmin at `localhost:15000` and the node ports 25432 and 25433 of the Docker cluster; `MULTIGRES_MCP_TEST_GATEWAY_URL` and `MULTIGRES_MCP_TEST_ADMIN_URL` change the first two. [test/facts-map.md](test/facts-map.md) maps the Multigres behaviour the design relies on to the test that checks it.

## License

Apache License 2.0, see [LICENSE](LICENSE). Parts adapted from postgres-mcp are under the MIT License, see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

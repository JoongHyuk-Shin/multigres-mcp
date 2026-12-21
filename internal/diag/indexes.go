package diag

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/JoongHyuk-Shin/multigres-mcp/internal/db"
)

type indexInfo struct {
	schema, table, name, using string
	columns                    []string
	unique, primary, valid     bool
	expressions, predicate     *string
}

func indexHealth(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	indexes, err := loadIndexes(ctx, tx)
	if err != nil {
		return err
	}
	invalid := []string{}
	for _, index := range indexes {
		if !index.valid {
			invalid = append(invalid, index.schema+"."+index.name+" on "+index.table)
		}
	}
	sink.JSON("invalid indexes", invalid)
	duplicated := duplicates(indexes)
	sink.JSON("duplicate indexes (the first is covered by the second)", duplicated)
	unused, err := show(ctx, tx, sink, "rarely used indexes (50 scans or fewer, postgres-mcp threshold)", unusedIndexesQuery, maxIndexScans)
	if err != nil {
		return err
	}
	var leftOut, large int64
	if err := tx.QueryRow(ctx, bloatLeftOutQuery, minIndexBloat).Scan(&leftOut, &large); err != nil {
		return err
	}
	if leftOut > 0 {
		sink.Line("btree indexes left out of the bloat estimate because pg_stats shows this role no statistics of the table's own rows for one of their columns or expressions (such as when the table was not analyzed after the column or the index was created or had no rows of its own when it was, the column's statistics target is 0, row-level security applies to the role on the table, or the role may not read the column; only superusers and roles with the privileges of the table owner or of pg_read_all_data see the statistics of an index expression): %d, of which larger than 100MB by their page count in pg_class: %d", leftOut, large)
	}
	bloated, err := show(ctx, tx, sink, "bloated btree indexes (100MB or more wasted, postgres-mcp threshold)", indexBloatQuery, minIndexBloat)
	if err != nil {
		return err
	}
	sink.Line("verdict: %s", indexVerdict(len(invalid) > 0 || len(duplicated) > 0 || len(unused) > 0 || len(bloated) > 0, leftOut, large))
	return nil
}

func indexVerdict(found bool, leftOut, large int64) string {
	switch {
	case found:
		return "warning (postgres-mcp thresholds)"
	case large > 0:
		return fmt.Sprintf("unknown (this check cannot rule out the postgres-mcp threshold of 100MB wasted for the %d btree indexes left out of the bloat estimate that are larger than 100MB by their page count in pg_class)", large)
	case leftOut > 0:
		return fmt.Sprintf("healthy (postgres-mcp thresholds, met even if the %d btree indexes left out of the bloat estimate were in it, as none is larger than 100MB by its page count in pg_class)", leftOut)
	default:
		return "healthy (postgres-mcp thresholds)"
	}
}

func loadIndexes(ctx context.Context, tx *db.Tx) ([]indexInfo, error) {
	rows, err := tx.Query(ctx, indexesQuery)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var indexes []indexInfo
	for rows.Next() {
		var index indexInfo
		var columns string
		if err := rows.Scan(&index.schema, &index.table, &index.name, &columns, &index.using, &index.unique, &index.primary, &index.valid, &index.expressions, &index.predicate); err != nil {
			return nil, err
		}
		for _, column := range strings.Split(strings.ReplaceAll(columns, ") WHERE (", " WHERE "), ", ") {
			index.columns = append(index.columns, strings.Trim(column, `"`))
		}
		indexes = append(indexes, index)
	}
	return indexes, rows.Err()
}

func duplicates(indexes []indexInfo) [][2]string {
	byTable := map[[2]string][]indexInfo{}
	for _, index := range indexes {
		key := [2]string{index.schema, index.table}
		byTable[key] = append(byTable[key], index)
	}
	type pair struct {
		unneeded, covering indexInfo
	}
	var found []pair
	for _, index := range indexes {
		if !index.valid || index.primary || index.unique {
			continue
		}
		for _, other := range byTable[[2]string{index.schema, index.table}] {
			if coversDuplicate(other, index) {
				found = append(found, pair{index, other})
				break
			}
		}
	}
	sort.SliceStable(found, func(i, j int) bool {
		if found[i].unneeded.table != found[j].unneeded.table {
			return found[i].unneeded.table < found[j].unneeded.table
		}
		return strings.Join(found[i].unneeded.columns, ",") < strings.Join(found[j].unneeded.columns, ",")
	})
	names := make([][2]string, len(found))
	for i, p := range found {
		names[i] = [2]string{p.unneeded.schema + "." + p.unneeded.name, p.covering.schema + "." + p.covering.name}
	}
	return names
}

func coversDuplicate(covering, index indexInfo) bool {
	if !covering.valid || covering.name == index.name || covering.using != index.using ||
		!sameText(covering.expressions, index.expressions) || !sameText(covering.predicate, index.predicate) ||
		!hasPrefix(covering.columns, index.columns) {
		return false
	}
	return !sameColumns(covering.columns, index.columns) || index.name > covering.name || covering.primary || covering.unique
}

func hasPrefix(columns, prefix []string) bool {
	if len(prefix) > len(columns) {
		return false
	}
	return sameColumns(columns[:len(prefix)], prefix)
}

func sameColumns(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sameText(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func sequences(ctx context.Context, tx *db.Tx, sink Sink, _ Callbacks) error {
	rows, err := rowsOf(ctx, tx, sequencesQuery)
	if err != nil {
		return err
	}
	above, hidden, total := sequenceCounts(rows)
	if hidden > 0 {
		sink.Line("sequences whose last value this role may not read: %d of %d; Postgres shows the last value of a sequence only to roles with SELECT or USAGE on it, as superusers and roles with the privileges of pg_read_all_data have, and its owner unless it revoked them, so their rows have readable false and a null last_value and fraction_used", hidden, total)
	}
	shown := rows
	if len(rows) > maxSequenceRows {
		shown = rows[:maxSequenceRows]
		sink.Line("rows of sequences and the columns they fill: %d for %d sequences, the %d most used shown below", len(rows), total, maxSequenceRows)
	}
	sink.JSON(fmt.Sprintf("up to %d rows, most used first, one for each sequence and each column whose own default refers to it (by nextval or any other use, such as currval) or calls nextval on its name in a string cast to text or to varchar without a length, and each identity column on it (one with no table and column for a sequence with no such column): limit_value is counted in steps of the increment from last_value, or from start_value when last_value is null, as for a sequence never used or set back by setval with is_called false or by RESTART: the last such value before nextval passes the sequence's maximum (its minimum if it counts down) or, for a smallint or integer column or a domain over one, before the INSERT fails at the end of its range, so with a last_value it is the last value the column can take from it; fraction_used is the share of the values from start_value to limit_value used up to last_value; a cycle sequence starts over instead of stopping", maxSequenceRows), shown)
	sink.Line("verdict: %s", sequenceVerdict(above, hidden))
	return nil
}

func sequenceCounts(rows []map[string]any) (above, hidden, total int) {
	seen, over := map[[2]any]bool{}, map[[2]any]bool{}
	for _, row := range rows {
		name := [2]any{row["sequence_schema"], row["sequence"]}
		if !seen[name] {
			seen[name] = true
			if readable, _ := row["readable"].(bool); !readable {
				hidden++
			}
		}
		if used, ok := row["fraction_used"].(float64); ok && used > sequenceThreshold {
			over[name] = true
		}
	}
	return len(over), hidden, len(seen)
}

func sequenceVerdict(above, hidden int) string {
	switch {
	case above > 0:
		return fmt.Sprintf("warning (%d sequences above 90%% of the values from their start to their limit, postgres-mcp threshold)", above)
	case hidden > 0:
		return fmt.Sprintf("unknown (this role may not read the last value of %d sequences, so this check cannot rule out the postgres-mcp threshold of 90%%)", hidden)
	}
	return "healthy (postgres-mcp threshold 90%)"
}

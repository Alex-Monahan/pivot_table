"""Cross-check the sort parameter of pivot_table against an independent ordering oracle.

For every combination of 0, 1 or 2 fields in the rows, columns and values parameters (both values_axis settings, with
and without row and column totals), pivot_table is called with 0, 1 and 2 sort expressions. Sort expressions refer to
row fields, value_names, and computed output columns (values, pivoted-out columns, column totals), with every direction
and NULL order, plus expressions over those columns.

The oracle evaluates each sort expression once per row of the unsorted output (in DuckDB), then orders the rows in
Python with a recursive tree sort that follows the documented semantics:
  * rows are ranked by the sort expressions, then by the row fields and value_names (ascending, NULLs first)
  * when row subtotals exist, groups of the rows parameter are ordered by the rank of their (first) subtotal row,
    and subtotal rows follow their group; grand total rows always come last
The sorted output must match the oracle's order exactly (the default tie-break makes the order unique), and must
contain exactly the rows of the unsorted output. The output without sort expressions must match the oracle's order with
only the default tie-break.

Usage (from the repository root, after `make configure debug`):
    configure/venv/bin/python test/python/verify_sort.py [path/to/pivot_table.duckdb_extension]
"""

import functools
import itertools
import sys

import duckdb

EXTENSION = sys.argv[1] if len(sys.argv) > 1 else 'build/debug/pivot_table.duckdb_extension'

TOTAL_LABELS = ('Subtotal', 'Grand Total')

# Ties, NULLs in every field, uneven groups (so that sort keys tie and the default tie-break is exercised), and a label
# that sorts after the words Subtotal and Grand Total
SORT_DATA_SQL = '''CREATE TABLE sort_data AS FROM (VALUES
    ('East', 'Anvil',  2022, 'Web',   10),
    ('East', 'Bolt',   2022, 'Store', 50),
    ('East', 'Bolt',   2023, 'Web',   50),
    ('East', 'Cog',    2023, 'Web',    5),
    ('East', NULL,     2022, 'Store',  7),
    ('West', 'Anvil',  2022, 'Web',   30),
    ('West', 'Anvil',  2023, 'Store',  2),
    ('West', 'Bolt',   2023, 'Web',    1),
    ('West', 'Cog',    NULL, 'Web',   NULL),
    ('North', 'Bolt',  2022, NULL,    40),
    ('North', 'Cog',   2023, 'Store', 40),
    (NULL,   'Anvil',  2023, 'Web',   12),
    (NULL,   'Cog',    2022, 'Store', 10),
    ('Zürich', 'Bolt', 2022, 'Web',    3)
) v(region, product, yr, channel, amt)'''


def dq(name):
    return '"' + name.replace('"', '""') + '"'


def sql_list(items):
    return '[' + ', '.join("'" + i.replace("'", "''") + "'" for i in items) + ']'


def compare(a, b, descending=False, nulls_first=False):
    # Like DuckDB, NULLs sort last in both directions unless NULLS FIRST is given
    if a is None and b is None:
        return 0
    if a is None:
        return -1 if nulls_first else 1
    if b is None:
        return 1 if nulls_first else -1
    if a == b:
        return 0
    result = -1 if a < b else 1
    return -result if descending else result


def expected_order(records, n_rows, specs):
    """records: dicts with keys idx, level, labels, value_name, keys. Returns the expected list of idx."""

    def rank_cmp(x, y):
        for (direction, nulls_first), a, b in zip(specs, x['keys'], y['keys']):
            c = compare(a, b, direction == 'desc', nulls_first)
            if c:
                return c
        for a, b in zip(x['labels'], y['labels']):
            c = compare(a, b, False, True)
            if c:
                return c
        return compare(x['value_name'], y['value_name'], False, True)

    rank_key = functools.cmp_to_key(rank_cmp)

    def order(group, depth):
        own = sorted([r for r in group if r['level'] == depth], key=rank_key)
        deeper = [r for r in group if r['level'] > depth]
        if not deeper:
            return own
        # The next level of the hierarchy that has rows (all detail rows, if there are no subtotals)
        next_level = min(r['level'] for r in deeper)
        groups = {}
        for r in deeper:
            groups.setdefault(r['labels'][:next_level], []).append(r)
        representative = {k: min((r for r in g if r['level'] == next_level), key=rank_key) for k, g in groups.items()}
        ordered_keys = sorted(groups, key=lambda k: rank_key(representative[k]))
        result = []
        for k in ordered_keys:
            result += order(groups[k], next_level)
        # Subtotal (or grand total) rows follow their group
        return result + own

    return [r['idx'] for r in order(records, 0)]


def call_sql(values, rows, columns, values_axis, subtotals, grand_totals, column_totals, sort=None):
    sql = "FROM pivot_table(['sort_data'], %s, %s, %s, [], values_axis := '%s'" % (
        sql_list(values), sql_list(rows), sql_list(columns), values_axis)
    if sort is not None:
        sql += ', sort := ' + (sort if sort == 'NULL' else sql_list(sort))
    sql += ', subtotals := %s, grand_totals := %s, column_subtotals := %s, column_grand_totals := %s)' % (
        tuple(str(flag).lower() for flag in (subtotals, grand_totals, column_totals, column_totals)))
    return sql


def sort_candidates(rows, output_columns):
    """(expression, uses_computed_column) pairs: row fields, value_names, computed columns and expressions."""
    computed = [c for c in output_columns if c not in rows and c != 'value_names']
    candidates = []
    if rows:
        candidates.append(dq(rows[0]))
        if len(rows) > 1:
            candidates.append(rows[-1])  # unquoted
        candidates.append('length(%s)' % dq(rows[-1]))
    if 'value_names' in output_columns:
        candidates.append('value_names')
    if computed:
        candidates.append(dq(computed[0]))
        if len(computed) > 1:
            candidates.append(dq(computed[-1]))
            candidates.append('%s - coalesce(%s, 0)' % (dq(computed[-1]), dq(computed[0])))
        candidates.append('%s %% 3' % dq(computed[0]))
    return candidates


DIRECTIONS = [('asc', False, ''), ('desc', False, ' desc'), ('desc', True, ' desc nulls first'),
              ('asc', True, ' asc nulls first'), ('asc', False, ' asc nulls last'), ('asc', False, '')]


def unsorted_output(con, values, rows, columns, values_axis, subtotals, grand_totals, column_totals):
    """Runs pivot_table without sort, stores the output in a temp table, and returns (rows, column names)."""
    base_sql = call_sql(values, rows, columns, values_axis, subtotals, grand_totals, column_totals)
    unsorted = con.execute(base_sql).fetchall()
    output_columns = [d[0] for d in con.description]
    con.execute('CREATE OR REPLACE TEMP TABLE unsorted_output AS ' + base_sql)
    assert con.execute('SELECT * FROM unsorted_output ORDER BY rowid').fetchall() == unsorted
    return unsorted, output_columns


def make_records(unsorted, output_columns, rows, subtotals, grand_totals, key_values):
    """The oracle's view of each output row: its level, row labels, value name and sort keys."""
    row_totals = (subtotals or grand_totals) and len(rows) > 0
    value_name_index = output_columns.index('value_names') if 'value_names' in output_columns else None
    row_indexes = [output_columns.index(r) for r in rows]
    records = []
    for idx, (row, keys) in enumerate(zip(unsorted, key_values)):
        labels = tuple(row[i] for i in row_indexes)
        level = len(rows)
        if row_totals:
            for i, label in enumerate(labels):
                if label in TOTAL_LABELS:
                    level = i
                    break
        records.append({'idx': idx, 'level': level, 'labels': labels, 'keys': keys,
                        'value_name': row[value_name_index] if value_name_index is not None else None})
    return records


def check_sort(con, values, rows, columns, values_axis, subtotals, grand_totals, column_totals, expressions, directions,
               unsorted=None, output_columns=None):
    """Checks one sort list (expressions, each with a direction from DIRECTIONS) against the oracle.
    Returns the sort list as passed to pivot_table."""
    if unsorted is None:
        unsorted, output_columns = unsorted_output(con, values, rows, columns, values_axis, subtotals, grand_totals,
                                                   column_totals)
    sort = [e + d[2] for e, d in zip(expressions, directions)]
    specs = [(d[0], d[1]) for d in directions]
    key_values = con.execute('SELECT %s FROM unsorted_output ORDER BY rowid' %
                             ', '.join('(%s) AS k%d' % (e, i) for i, e in enumerate(expressions))).fetchall()
    records = make_records(unsorted, output_columns, rows, subtotals, grand_totals, key_values)
    expected = [unsorted[i] for i in expected_order(records, len(rows), specs)]

    sorted_sql = call_sql(values, rows, columns, values_axis, subtotals, grand_totals, column_totals, sort)
    got = con.execute(sorted_sql).fetchall()
    assert sorted(map(repr, got)) == sorted(map(repr, unsorted)), ('rows changed', sorted_sql)
    if got != expected:
        print('MISMATCH:', sorted_sql)
        for g, e in zip(got, expected):
            print('  got', g, ' expected', e, '' if g == e else '  <==')
        raise SystemExit(1)
    return sort


def check(con, values, rows, columns, values_axis, subtotals, grand_totals, column_totals, counter):
    unsorted, output_columns = unsorted_output(con, values, rows, columns, values_axis, subtotals, grand_totals,
                                               column_totals)
    # The default order (without sort expressions) is the oracle's order with only the default tie-break
    records = make_records(unsorted, output_columns, rows, subtotals, grand_totals, [()] * len(unsorted))
    expected = [unsorted[i] for i in expected_order(records, len(rows), [])]
    if unsorted != expected:
        print('DEFAULT ORDER MISMATCH:', call_sql(values, rows, columns, values_axis, subtotals, grand_totals, column_totals))
        for g, e in zip(unsorted, expected):
            print('  got', g, ' expected', e, '' if g == e else '  <==')
        raise SystemExit(1)
    counter[0] += 1
    # Omitting sort, NULL and an empty list are all the default order
    for empty in [None, 'NULL', []]:
        got = con.execute(call_sql(values, rows, columns, values_axis, subtotals, grand_totals, column_totals,
                                   empty)).fetchall()
        assert got == unsorted, ('an empty sort changed the output', values, rows, columns, values_axis)
        counter[0] += 1

    candidates = sort_candidates(rows, output_columns)
    sort_lists = [[c] for c in candidates]
    sort_lists += [[a, b] for a, b in itertools.permutations(candidates, 2)]
    for case_number, expressions in enumerate(sort_lists):
        directions = [DIRECTIONS[(case_number + i) % len(DIRECTIONS)] for i in range(len(expressions))]
        check_sort(con, values, rows, columns, values_axis, subtotals, grand_totals, column_totals, expressions,
                   directions, unsorted, output_columns)
        counter[0] += 1


def main():
    con = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
    con.execute("LOAD '%s'" % EXTENSION)
    con.execute(SORT_DATA_SQL)
    row_options = [[], ['region'], ['region', 'product']]
    column_options = [[], ['yr'], ['yr', 'channel']]
    value_options = [[], ['sum(amt)'], ['sum(amt)', 'max(amt)']]
    counter = [0]
    combinations = 0
    for rows, columns, values in itertools.product(row_options, column_options, value_options):
        if not rows and not columns and not values:
            continue
        con.execute("SET VARIABLE pivot_table_column_values = pivot_table_column_values(['sort_data'], %s, [])" %
                    sql_list(columns))
        for values_axis in ['columns', 'rows']:
            for subtotals, grand_totals, column_totals in itertools.product([False, True], repeat=3):
                check(con, values, rows, columns, values_axis, subtotals, grand_totals, column_totals, counter)
                combinations += 1
    print('OK: %d sorted pivot_table calls (%d parameter combinations) match the ordering oracle' %
          (counter[0], combinations))


if __name__ == '__main__':
    main()

"""Cross-check pivot_table against plain GROUP BY queries, including row and column subtotals and grand totals.

Every cell that pivot_table returns is recomputed directly from the raw data (one GROUP BY per combination of
row level and column level), so totals of non-additive aggregates such as avg() and count(DISTINCT ...) are checked
against the raw data rather than against other cells. The names and order of the pivoted-out columns are checked
against the Excel layout (each column subtotal after the last column of its group, the grand total last).

Usage (from the repository root, after `make configure debug`):
    configure/venv/bin/python test/python/verify_totals.py [path/to/pivot_table.duckdb_extension]
"""

import itertools
import sys

import duckdb

EXTENSION = sys.argv[1] if len(sys.argv) > 1 else 'build/debug/pivot_table.duckdb_extension'


def dq(name):
    return '"' + name.replace('"', '""') + '"'


def sql_list(items):
    return '[' + ', '.join("'" + i.replace("'", "''") + "'" for i in items) + ']'


def bool_sql(b):
    return 'true' if b else 'false'


def levels(n, subtotals, grand_totals):
    # Number of leading fields kept: all of them, then subtotal levels, then 0 for the grand total
    out = [n]
    if subtotals:
        out += list(range(n - 1, 0, -1))
    if grand_totals and n > 0:
        out += [0]
    return out


def column_key_sql(columns, level):
    if level == 0:
        return "'Grand Total'"
    key = " || '_' || ".join("coalesce(%s::varchar, 'NULL')" % dq(c) for c in columns[:level])
    return key + (" || '_Total'" if level < len(columns) else '')


def expected_column_names(con, table_names, columns, filters, column_subtotals, column_grand_totals):
    # Distinct combinations in sorted order, then insert subtotal columns after the last member of each group (Excel)
    where = (' WHERE ' + ' AND '.join('(' + f + '\n)' for f in filters)) if filters else ''
    union = ' UNION ALL '.join('SELECT * FROM %s' % dq(t) for t in table_names)
    combos = con.execute(
        'SELECT DISTINCT [%s] AS k FROM (%s)%s ORDER BY k' %
        (', '.join("coalesce(%s::varchar, 'NULL')" % dq(c) for c in columns), union, where)).fetchall()
    combos = [c[0] for c in combos]
    names = []
    for i, combo in enumerate(combos):
        names.append('_'.join(combo))
        if column_subtotals:
            for k in range(len(combo) - 1, 0, -1):
                if i == len(combos) - 1 or combos[i + 1][:k] != combo[:k]:
                    names.append('_'.join(combo[:k]) + '_Total')
    if column_grand_totals:
        names.append('Grand Total')
    return names


def oracle(con, table_names, values, rows, columns, filters, values_axis, subtotals, grand_totals,
           column_subtotals, column_grand_totals):
    """Returns {(row label tuple, column name): value} computed with plain GROUP BYs."""
    union = ' UNION ALL BY NAME '.join('SELECT * FROM %s' % dq(t) for t in table_names)
    where = (' WHERE ' + ' AND '.join('(' + f + '\n)' for f in filters)) if filters else ''
    aggregates = values if values else ['count(*)']
    row_totals = (subtotals or grand_totals) and len(rows) > 0
    cells = {}
    for row_level in levels(len(rows), subtotals and len(rows) > 0, grand_totals and len(rows) > 0):
        for column_level in levels(len(columns), column_subtotals, column_grand_totals):
            kept_rows = rows[:row_level]
            select = [dq(r) for r in kept_rows] + [column_key_sql(columns, column_level) + ' AS __column']
            select += ['%s AS __v%d' % (a, i) for i, a in enumerate(aggregates)]
            group_by = ', '.join([dq(r) for r in kept_rows] + ['__column'])
            result = con.execute('SELECT %s FROM (%s)%s GROUP BY %s' % (', '.join(select), union, where, group_by)).fetchall()
            for record in result:
                row_values = list(record[:len(kept_rows)])
                if row_totals:
                    # Totals rows are labeled Subtotal / Grand Total and all row values become VARCHAR
                    label = 'Grand Total' if row_level == 0 else 'Subtotal'
                    row_values = [None if v is None else str(v) for v in row_values]
                    row_values += [label] * (len(rows) - row_level)
                column = record[len(kept_rows)]
                for i, a in enumerate(aggregates):
                    value = record[len(kept_rows) + 1 + i]
                    if values_axis == 'rows' and values:
                        cells[(tuple(row_values) + (a,), column)] = value
                    elif len(aggregates) > 1:
                        cells[(tuple(row_values), column + '_' + a)] = value
                    else:
                        cells[(tuple(row_values), column)] = value
    return cells


def close(a, b):
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return abs(float(a) - float(b)) <= 1e-9 * max(1.0, abs(float(a)), abs(float(b)))
    return a == b


def check(con, table_names, values, rows, columns, filters, values_axis='columns', subtotals=False,
          grand_totals=False, column_subtotals=False, column_grand_totals=False):
    call = 'pivot_table(%s, %s, %s, %s, %s, values_axis := %s, subtotals := %s, grand_totals := %s, ' \
           'column_subtotals := %s, column_grand_totals := %s)' % (
               sql_list(table_names), sql_list(values), sql_list(rows), sql_list(columns), sql_list(filters),
               "'" + values_axis + "'", bool_sql(subtotals), bool_sql(grand_totals), bool_sql(column_subtotals),
               bool_sql(column_grand_totals))
    con.execute('SET VARIABLE pivot_table_column_values = pivot_table_column_values(%s, %s, %s)' %
                (sql_list(table_names), sql_list(columns), sql_list(filters)))
    result = con.execute('FROM ' + call)
    names = [d[0] for d in result.description]
    records = result.fetchall()

    label_count = len(rows) + (1 if values_axis == 'rows' and values else 0)
    pivot_names = names[label_count:]
    column_names = expected_column_names(con, table_names, columns, filters, column_subtotals, column_grand_totals)
    aggregates = values if values else ['count(*)']
    if values_axis == 'columns' and len(aggregates) > 1:
        column_names = [c + '_' + a for c in column_names for a in aggregates]
    assert pivot_names == column_names, (call, pivot_names, column_names)

    expected = oracle(con, table_names, values, rows, columns, filters, values_axis, subtotals, grand_totals,
                      column_subtotals, column_grand_totals)
    seen = set()
    for record in records:
        label = tuple(record[:label_count])
        for name, value in zip(pivot_names, record[label_count:]):
            key = (label, name)
            if key in expected:
                assert close(value, expected[key]), (call, key, value, expected[key])
                seen.add(key)
            else:
                # A combination with no rows: PIVOT returns NULL (count returns 0)
                assert value is None or value == 0, (call, key, value)
    assert seen == set(expected), (call, 'cells missing from pivot_table:', sorted(set(expected) - seen)[:5])
    return len(records), len(seen)


def check_no_columns(con, table_names, values, rows, filters, values_axis='columns', subtotals=False,
                     grand_totals=False, column_subtotals=False, column_grand_totals=False):
    """Without the columns parameter, pivot_table is a GROUP BY (column totals do not apply and are ignored)."""
    call = 'pivot_table(%s, %s, %s, [], %s, values_axis := %s, subtotals := %s, grand_totals := %s, ' \
           'column_subtotals := %s, column_grand_totals := %s)' % (
               sql_list(table_names), sql_list(values), sql_list(rows), sql_list(filters), "'" + values_axis + "'",
               bool_sql(subtotals), bool_sql(grand_totals), bool_sql(column_subtotals), bool_sql(column_grand_totals))
    result = con.execute('FROM ' + call)
    names = [d[0] for d in result.description]
    records = result.fetchall()
    rows_axis = values_axis == 'rows' and len(values) > 0
    expected_names = list(rows) + (['value_names', 'values'] if rows_axis else list(values))
    assert names == expected_names, (call, names, expected_names)

    union = ' UNION ALL BY NAME '.join('SELECT * FROM %s' % dq(t) for t in table_names)
    where = (' WHERE ' + ' AND '.join('(' + f + '\n)' for f in filters)) if filters else ''
    row_totals = (subtotals or grand_totals) and len(rows) > 0
    expected = []
    for row_level in levels(len(rows), subtotals and len(rows) > 0, grand_totals and len(rows) > 0):
        kept = [dq(r) for r in rows[:row_level]]
        # count(*) keeps the grand total level an aggregate (one row) when there are no values
        select = kept + ['%s AS __v%d' % (v, i) for i, v in enumerate(values)] + ['count(*) AS __rows']
        group_by = (' GROUP BY ' + ', '.join(kept)) if kept else ''
        for record in con.execute('SELECT %s FROM (%s)%s%s' % (', '.join(select), union, where, group_by)).fetchall():
            labels = list(record[:row_level])
            if row_totals:
                labels = [None if v is None else str(v) for v in labels]
                labels += ['Grand Total' if row_level == 0 else 'Subtotal'] * (len(rows) - row_level)
            measures = list(record[row_level:row_level + len(values)])
            if rows_axis:
                expected += [tuple(labels) + (v, m) for v, m in zip(values, measures)]
            else:
                expected.append(tuple(labels) + tuple(measures))
    def key(r):
        return tuple((x is None, str(x)) for x in r)
    got = sorted(records, key=key)
    expected = sorted(expected, key=key)
    assert len(got) == len(expected), (call, len(got), len(expected))
    for g, e in zip(got, expected):
        assert all(close(a, b) for a, b in zip(g, e)), (call, g, e)
    return len(records)


def main():
    con = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
    con.execute("LOAD '%s'" % EXTENSION)
    con.execute('''
        CREATE TABLE business_metrics (product_line VARCHAR, product VARCHAR, year INTEGER, quarter VARCHAR,
                                       revenue INTEGER, cost INTEGER);
        INSERT INTO business_metrics
            SELECT 'Waterfowl watercraft', 'Duck boats', y, 'Q' || q, (y - 2022) * 400 + q * 100, 100 + q
            FROM range(2022, 2024) a(y), range(1, 5) b(q);
        INSERT INTO business_metrics
            SELECT 'Duck Duds', p, y, 'Q' || q, ((y - 2022) * 4 + q) * m, m + q
            FROM range(2022, 2024) a(y), range(1, 5) b(q), (VALUES ('Duck suits', 10), ('Duck neckties', 1)) c(p, m);
        -- Uneven groups make averages of averages differ from averages of the raw data
        INSERT INTO business_metrics VALUES ('Duck Duds', 'Duck neckties', 2022, 'Q1', 1000, 1),
                                            ('Duck Duds', 'Duck hats', 2023, 'Q3', 7, NULL);
        CREATE TABLE my_table AS SELECT x % 11 AS col1, x % 5 AS col2, x % 2 AS col3, 1 AS col4 FROM range(1, 101) t(x);
        CREATE TABLE my_table_with_nulls AS FROM my_table
            UNION ALL SELECT NULL, 0, 0, 0 UNION ALL SELECT 0, NULL, 0, 0
            UNION ALL SELECT 0, 0, NULL, 0 UNION ALL SELECT 0, 0, 0, NULL;
        CREATE TABLE cursed("Country Name" VARCHAR, "City's Name" VARCHAR, "The ""'Year'""" INT, "Approx. ""Population""" FLOAT);
        INSERT INTO cursed VALUES ('NL', 'Amsterdam', 2000, 1005), ('NL', 'Amsterdam', 2010, 1065),
            ('US', 'Seattle', 2000, 564), ('US', 'New York City', 2010, 8175), ('US', 'New York City', 2020, 8772),
            ('Across the "''world''"', ' "Funky''s town" ', 2020, -2);
    ''')

    flags = list(itertools.product([False, True], repeat=4))
    count = 0

    # The full matrix on business data, where avg() of totals differs from the avg of the cells
    for columns in [['year'], ['year', 'quarter'], ['product_line', 'year', 'quarter']]:
        for values in [[], ['avg(revenue)'], ['sum(revenue)', 'avg(revenue)', 'count(DISTINCT product)']]:
            for rows in [[], ['product_line'], ['product_line', 'product']]:
                for values_axis in ['columns', 'rows']:
                    for subtotals, grand_totals, column_subtotals, column_grand_totals in flags:
                        check(con, ['business_metrics'], values, rows, columns, [], values_axis, subtotals,
                              grand_totals, column_subtotals, column_grand_totals)
                        count += 1

    # NULLs in row and column fields, multiple tables, filters
    for columns in [['col2'], ['col2', 'col3'], ['col3', 'col2']]:
        for values in [['sum(col1)'], ['avg(col1)', 'count(col1)']]:
            for rows in [['col3'], ['col4', 'col3']]:
                for values_axis in ['columns', 'rows']:
                    for tables, filters in [(['my_table_with_nulls'], []),
                                            (['my_table', 'my_table_with_nulls'], ['col1 IS DISTINCT FROM 5'])]:
                        for subtotals, grand_totals, column_subtotals, column_grand_totals in flags:
                            check(con, tables, values, rows, columns, filters, values_axis, subtotals, grand_totals,
                                  column_subtotals, column_grand_totals)
                            count += 1

    # Quotes in names and values, and a field that is both a row and a column
    for rows in [['Country Name'], ["City's Name", 'The "\'Year\'"']]:
        for columns in [['Country Name', "City's Name"], ['The "\'Year\'"']]:
            for values_axis in ['columns', 'rows']:
                for subtotals, grand_totals, column_subtotals, column_grand_totals in flags:
                    check(con, ['cursed'], ['sum("Approx. ""Population""")', 'avg("Approx. ""Population""")'], rows,
                          columns, ['"Country Name" != \'blah\''], values_axis, subtotals, grand_totals,
                          column_subtotals, column_grand_totals)
                    count += 1

    # Without the columns parameter (a GROUP BY, with ROLLUP / GROUPING SETS for row totals)
    for values in [[], ['avg(revenue)'], ['sum(revenue)', 'avg(revenue)', 'count(DISTINCT product)']]:
        for rows in [[], ['product_line'], ['product_line', 'product'], ['product_line', 'product', 'year']]:
            if not values and not rows:
                continue
            for values_axis in ['columns', 'rows']:
                for subtotals, grand_totals, column_subtotals, column_grand_totals in flags:
                    check_no_columns(con, ['business_metrics'], values, rows, ['revenue > 1'], values_axis, subtotals,
                                     grand_totals, column_subtotals, column_grand_totals)
                    count += 1
    for rows in [['col3'], ['col4', 'col3']]:
        for subtotals, grand_totals, column_subtotals, column_grand_totals in flags:
            check_no_columns(con, ['my_table', 'my_table_with_nulls'], ['avg(col1)', 'count(DISTINCT col2)'], rows, [],
                             'columns', subtotals, grand_totals, column_subtotals, column_grand_totals)
            count += 1

    # The DuckDB 2.0 $variable syntax (not resolved by the sqllogictest runner's relation API, so it is checked here)
    con.execute("SET VARIABLE q = pivot_table_column_values(['business_metrics'], ['year'], [])")
    via_dollar = con.execute("FROM pivot_table(['business_metrics'], ['avg(revenue)'], ['product_line'], ['year'], [], "
                             "column_values := $q, column_grand_totals := true)").fetchall()
    via_getvariable = con.execute("FROM pivot_table(['business_metrics'], ['avg(revenue)'], ['product_line'], ['year'], "
                                  "[], column_values := getvariable('q'), column_grand_totals := true)").fetchall()
    assert via_dollar == via_getvariable and len(via_dollar) == 2, (via_dollar, via_getvariable)

    print('OK: %d pivot_table calls match the GROUP BY oracle' % count)


if __name__ == '__main__':
    main()

// pivot_table: a spreadsheet-style pivot table API for DuckDB, implemented entirely as SQL macros.
//
// This file contains no pivot logic. It only registers the SQL macros below through the DuckDB V2 C API
// (duckdb_v2_extension_register_macro_function), so the extension does not depend on DuckDB's C++ internals.
// C++ is used solely for raw string literals, which keep the SQL bodies readable.
//
// To add a macro, add an entry to PIVOT_TABLE_MACROS:
//   {macro type, "name", {parameters...}, R"( SQL body )"}
// A scalar macro body is a single expression. A table macro body is a single SELECT query.
// Parameters are untyped. A parameter with a default can be omitted by callers, and must come after the
// parameters without defaults.

#include "duckdb_extension_v2.h"

#include <cstring>
#include <vector>

// The API function table is defined by DUCKDB_EXTENSION_ENTRYPOINT at the bottom of this file
DUCKDB_EXTENSION_EXTERN

namespace {

enum DefaultKind { NO_DEFAULT, NULL_DEFAULT, FALSE_DEFAULT, TRUE_DEFAULT, VARCHAR_DEFAULT, EMPTY_LIST_DEFAULT };

struct MacroParameter {
	const char *name;
	DefaultKind default_kind;
	const char *varchar_default;
};

struct PivotTableMacro {
	DUCKDB_V2_MACRO_FUNCTION_TYPE type;
	const char *name;
	std::vector<MacroParameter> parameters;
	const char *body;
};

// clang-format off
const PivotTableMacro PIVOT_TABLE_MACROS[] = {
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "nq",
     {{"my_varchar", NO_DEFAULT, nullptr}},
     R"( 
        -- We do not want to allow semicolons because we do not want to allow multiple statements to be run.
        -- This combines with the query function's boundaries of 
        -- only running a single statement and only running read queries only
        -- to protect against unwanted execution
        replace(my_varchar, ';', 'No semicolons are permitted here')
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "sq",
     {{"my_varchar", NO_DEFAULT, nullptr}},
     R"( ''''||replace(my_varchar,'''', '''''')||'''' )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "dq",
     {{"my_varchar", NO_DEFAULT, nullptr}},
     R"( '"'||replace(my_varchar,'"', '""')||'"' )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "nq_list",
     {{"my_list", NO_DEFAULT, nullptr}},
     R"( list_transform(my_list, lambda i: nq(i)) )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "sq_list",
     {{"my_list", NO_DEFAULT, nullptr}},
     R"( list_transform(my_list, lambda i: sq(i)) )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "dq_list",
     {{"my_list", NO_DEFAULT, nullptr}},
     R"( list_transform(my_list, lambda i: dq(i)) )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "sql_concat",
     {{"my_list", NO_DEFAULT, nullptr}, {"separator", NO_DEFAULT, nullptr}},
     R"(
        -- Join pieces of generated SQL (with identifiers and literals already quoted by dq and sq, which keep any
        -- semicolons inside the quotes). An empty list returns NULL, so callers can coalesce away entire clauses.
        -- Raw SQL expressions from the user (filters, values, sort) are joined with nq_concat instead.
        CASE WHEN length(my_list) = 0 THEN NULL
        ELSE list_reduce(my_list, lambda x, y: x || separator || y)
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "nq_concat",
     {{"my_list", NO_DEFAULT, nullptr}, {"separator", NO_DEFAULT, nullptr}},
     R"( 
        -- We want to tolerate cases where a list is blank and use it to remove entire clauses
        -- (Ex: if there are no filters, there should be no where clause at all)
        CASE WHEN length(my_list) = 0 THEN NULL
        ELSE list_reduce(nq_list(my_list), lambda x, y: x || separator || y)
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "values_sql",
     {{"values", NO_DEFAULT, nullptr}},
     R"(
        -- The values parameter as a comma separated list of expressions (NULL if there are none).
        -- Each expression ends its line, so that a trailing -- comment cannot hide the expressions after it.
        nq_concat(list_transform(values, lambda v: v || chr(10)), ', ')
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "sq_concat",
     {{"my_list", NO_DEFAULT, nullptr}, {"separator", NO_DEFAULT, nullptr}},
     R"(
        -- An empty list returns NULL, so callers can coalesce away entire clauses
        CASE WHEN length(my_list) = 0 THEN NULL
        ELSE list_reduce(sq_list(my_list), lambda x, y: x || separator || y)
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "dq_concat",
     {{"my_list", NO_DEFAULT, nullptr}, {"separator", NO_DEFAULT, nullptr}},
     R"(
        -- An empty list returns NULL, so callers can coalesce away entire clauses
        CASE WHEN length(my_list) = 0 THEN NULL
        ELSE list_reduce(dq_list(my_list), lambda x, y: x || separator || y)
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "where_sql",
     {{"filters", NO_DEFAULT, nullptr}},
     R"(
        -- The WHERE clause for the filters parameter, or an empty string if there are no filters.
        -- Each filter is wrapped in parentheses, so that a filter with OR (Ex: 'a = 1 OR b = 2') is combined correctly
        -- with the others. The closing parenthesis goes on a new line, so that a trailing -- comment cannot hide it.
        -- NULL and blank filters are ignored (otherwise a NULL would remove the whole WHERE clause).
        coalesce('WHERE ' || nq_concat(list_transform(list_filter(filters, lambda f: trim(f) != ''),
            lambda f: '(' || f || chr(10) || ')'), ' AND '), '')
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "total_levels",
     {{"fields", NO_DEFAULT, nullptr}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- The levels of detail at which a list of fields (the rows or the columns parameter) is aggregated,
        -- as the number of leading fields kept: length(fields) is the full detail, 1 to length(fields) - 1 are
        -- subtotals (like Excel, there is no subtotal of the innermost field), and 0 is the grand total.
        CASE WHEN length(fields) = 0 THEN [0]::BIGINT[]
        ELSE [length(fields)]
            || CASE WHEN subtotals THEN range(length(fields) - 1, 0, -1) ELSE []::BIGINT[] END
            || CASE WHEN grand_totals THEN [0] ELSE []::BIGINT[] END
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "row_label_sql",
     {{"rows", NO_DEFAULT, nullptr}, {"level", NO_DEFAULT, nullptr}, {"row_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- The SELECT expressions for the row labels at a level from total_levels, named __pivot_row_1, __pivot_row_2, ...
        -- Labels are computed next to the data rather than by overwriting the row fields, so that values that use
        -- the row fields (Ex: count(DISTINCT product)) still see the raw data at the subtotal and grand total levels.
        -- When totals are in use, all labels are VARCHAR (to hold the Subtotal and Grand Total labels).
        -- Returns NULL if there are no rows.
        sql_concat(list_transform(rows, lambda r, i:
            CASE WHEN i <= level THEN dq(r) || CASE WHEN row_totals THEN '::VARCHAR' ELSE '' END
                WHEN level = 0 THEN '''Grand Total'''
                ELSE '''Subtotal'''
            END || ' AS __pivot_row_' || i
        ), ', ')
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "row_label_columns",
     {{"rows", NO_DEFAULT, nullptr}},
     R"(
        -- The names of the row label columns: ['__pivot_row_1', '__pivot_row_2', ...]
        list_transform(rows, lambda r, i: '__pivot_row_' || i)
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "row_labels_select",
     {{"rows", NO_DEFAULT, nullptr}},
     R"(
        -- The SELECT clause that renames the row label columns back to the names of the row fields
        'SELECT ' || coalesce(
            sql_concat(list_transform(rows, lambda r, i: '__pivot_row_' || i || ' AS ' || dq(r)), ', ') ||
                ', * EXCLUDE (' || sql_concat(row_label_columns(rows), ', ') || ')',
            '*'
        )
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "no_columns",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}},
     R"( 
        -- If no columns are being pivoted horizontally (columns parameter is an empty list), 
        -- use a group by operation to create the output table. 
        'FROM query_table(['||dq_concat(table_names, ', ')||']) 
        SELECT 
            -- ROWS 
            -- Select a dummy column and all columns in the rows parameter
            1 as dummy_column,
            
            -- If using subtotals or grand_totals, detect which rows are subtotals and/or grand_totals
            -- using the GROUPING function, since in these cases GROUPING SETS are in use.
            -- Then replace what would have been a NULL with the text Grand Total or Subtotal.
            '||CASE WHEN (subtotals OR grand_totals) AND length(rows) > 0 THEN 
                sql_concat(list_transform(rows, lambda r: 'case when list_aggregate(['||sql_concat(
                        list_transform(
                            rows,
                            lambda i: 'GROUPING('||dq(i)||')'),
                            ', ') ||'],
                        ''sum'') = '||length(rows)||' then ''Grand Total''
                    when GROUPING('||dq(r)||') = 1 then ''Subtotal'' 
                    else '||dq(r)||'::varchar 
                    end as '||dq(r)),
                    ', ')||', '
                ELSE coalesce(dq_concat(rows, ', ')||',', '') 
                END ||'

            -- The level of the row (the number of leading fields of the rows parameter that are not totaled), used by sort_pivot_sql
            '||CASE WHEN (subtotals OR grand_totals) AND length(rows) > 0 THEN
                length(rows) || ' - (' || sql_concat(list_transform(rows, lambda r: 'GROUPING(' || dq(r) || ')'), ' + ') || ')'
                ELSE length(rows)::VARCHAR
                END ||' AS __pivot_row_level,
            
            -- VALUES 
            -- If values_axis is columns, then just have a separate column for each value
            -- If values_axis is rows, unnest so that there is a separate row for each value
            '||CASE WHEN values_axis != 'rows' OR length(values) = 0 THEN '' 
                ELSE ' UNNEST(['||sq_concat(values, ', ')||']) AS value_names, 
                    UNNEST([' END||'
                    '||coalesce(values_sql(values), '') ||'
            '||CASE WHEN values_axis != 'rows' OR length(values) = 0 THEN '' ELSE ']) AS values ' END||'
        
        -- FILTERS 
        -- Filter the data if requested. The WHERE clause is entirely removed if filters is an empty list.
        '|| where_sql(filters) ||'
        
        -- If using subtotals, use a ROLLUP 
        -- (note this will include a grand_total, which is filtered out with a HAVING clause if grand_totals=0)
        -- If using grand totals and not subtotals, use GROUPING SETS to add just a total
        -- If no subtotals or grand totals, just GROUP BY ALL.
        GROUP BY ' || 
            CASE WHEN subtotals AND length(rows) > 0 THEN 'ROLLUP ('|| dq_concat(rows, ', ') ||') ' 
            WHEN grand_totals AND length(rows) > 0  AND NOT subtotals THEN 'GROUPING SETS ((), ('|| dq_concat(rows, ', ') ||'))'
            -- Group explicitly rather than with GROUP BY ALL, which would also try to group on the UNNEST expressions
            -- used when values_axis is rows
            ELSE 'dummy_column' || coalesce(', ' || dq_concat(rows, ', '), '') || ' '
            END ||' 
        
        -- If subtotals were requested, but not grand_totals, filter out the grand_totals row
        ' ||CASE WHEN NOT grand_totals AND subtotals AND length(rows) > 0 THEN 'HAVING 
        list_aggregate(['||sql_concat(
                        list_transform(
                            rows,
                            lambda i: 'GROUPING('||dq(i)||')'),
                            ', ') ||'],
                        ''sum'') != '||length(rows) ELSE '' END
        -- (The rows are ordered by sort_pivot_sql)
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_column_key_sql",
     {{"columns", NO_DEFAULT, nullptr}, {"level", NO_DEFAULT, nullptr}},
     R"(
        -- The SQL expression for the key of the pivoted-out column a row belongs to, at a level from total_levels.
        -- When pivoting, do not use all combinations of values in the columns parameter,
        -- only use the combinations that actually exist in the data.
        -- This is achieved by only pivoting ON one expression: the list of the values of the leading level fields of
        -- the columns parameter, as VARCHAR. The full list is a combination of values (as in pivot_table_column_values),
        -- a shorter list is a column subtotal, and the empty list is the column grand total. As the key keeps the values
        -- apart (and keeps NULLs), different columns never share a key, even if their names are equal (see pivot_in_sql).
        '[' || sql_concat(list_transform(dq_list(columns), lambda c: c || '::VARCHAR'), ', ') || '][1:' || level || ']'
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_column_keys",
     {{"column_values", NO_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- The keys of the pivoted-out columns (see pivot_column_key_sql), in display order.
        -- column_values is a sorted list of combinations of column field values (see pivot_table_column_values).
        -- Like Excel, each column subtotal follows the last combination of its group, and the grand total comes last.
        -- Ex: [['2022', 'Q1'], ['2022', 'Q2'], ['2022'], ['2023', 'Q1'], ['2023'], []]
        flatten(list_transform(column_values, lambda v, i:
            [v] ||
            CASE WHEN column_subtotals THEN
                list_transform(
                    -- Close each subtotal group (innermost first) when the next combination starts a new group
                    list_filter(range(length(v) - 1, 0, -1),
                        lambda k: i = length(column_values) OR v[1:k] IS DISTINCT FROM column_values[i + 1][1:k]),
                    lambda k: v[1:k])
            ELSE []::VARCHAR[][] END
        ))
        || CASE WHEN column_grand_totals THEN [[]::VARCHAR[]] ELSE []::VARCHAR[][] END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_in_sql",
     {{"columns", NO_DEFAULT, nullptr}, {"column_values", NO_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- The IN list of the PIVOT, which sets the pivoted-out columns and their order: each key (see pivot_column_keys)
        -- as a literal, named after its values joined with _ (NULLs are named NULL). Subtotals append _Total
        -- (Ex: 2022_Total), and the grand total is named Grand Total. If two columns get the same name
        -- (Ex: a value Total next to a subtotal), DuckDB appends _1 to the second one.
        array_to_string(list_transform(
            pivot_column_keys(column_values, column_subtotals := column_subtotals, column_grand_totals := column_grand_totals),
            lambda key:
                '[' || array_to_string(list_transform(key, lambda x: coalesce(sq(x), 'NULL')), ', ') || ']::VARCHAR[] AS ' ||
                dq(CASE WHEN length(key) = 0 THEN 'Grand Total'
                    -- (An empty name is not a valid identifier: name it '', as DuckDB does for an empty value)
                    ELSE coalesce(nullif(array_to_string(list_transform(key, lambda x: coalesce(x, 'NULL')), '_')
                        || CASE WHEN length(key) < length(columns) THEN '_Total' ELSE '' END, ''), '''''')
                    END)
        ), ', ')
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_source_sql",
     {{"table_names", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"extra_select", NO_DEFAULT, nullptr}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- The data to PIVOT. Totals are computed from the raw data, not from other cells, so that every aggregate
        -- (avg, count(DISTINCT ...), median, ...) is correct at the subtotal and grand total levels.
        -- To do so, the raw data is stacked once per combination of:
        --   * a row level (see total_levels): the row labels __pivot_row_1, __pivot_row_2, ... (see row_label_sql)
        --     keep the leading row fields and name the others Subtotal or Grand Total
        --   * a column level (see total_levels): the key of the column that each row is pivoted into, __pivot_column
        --     (see pivot_column_key_sql), is that of the column subtotal or grand total column
        -- The row level is kept as __pivot_row_level (used by sort_pivot_sql).
        -- The raw columns are left untouched, so the values parameter always aggregates the raw data.
        sql_concat(
            flatten(list_transform(
                total_levels(rows, subtotals := subtotals, grand_totals := grand_totals),
                lambda row_level: list_transform(
                    total_levels(columns, subtotals := column_subtotals, grand_totals := column_grand_totals),
                    lambda column_level:
                    'FROM query_table([' || dq_concat(table_names, ', ') || '])
                    SELECT *,
                        1 AS dummy_column' ||
                        coalesce(',
                        ' || row_label_sql(rows, row_level, row_totals := (subtotals OR grand_totals) AND length(rows) > 0), '') || ',
                        ' || pivot_column_key_sql(columns, column_level) || ' AS __pivot_column,
                        ' || row_level || ' AS __pivot_row_level' || extra_select || '

                    -- FILTERS
                    ' || where_sql(filters)
                )
            )),
            '
            UNION ALL BY NAME
            '
        )
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_group_by_sql",
     {{"rows", NO_DEFAULT, nullptr}, {"value_names", FALSE_DEFAULT, nullptr}},
     R"(
        -- The columns that identify a row of a pivot (see pivot_or_group_sql)
        sql_concat(['dummy_column'] || row_label_columns(rows) || ['__pivot_row_level']
            || CASE WHEN value_names THEN ['value_names'] ELSE [] END, ', ')
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_or_group_sql",
     {{"source_sql", NO_DEFAULT, nullptr}, {"using_sql", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"column_values", NO_DEFAULT, nullptr}, {"value_names", FALSE_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- PIVOT the data (source_sql, see pivot_source_sql) into one column per key (see pivot_in_sql), aggregated by
        -- using_sql, with one row per row labels (see row_label_sql) and level, and per value name if value_names.
        -- A PIVOT needs at least one column, so if there are no keys (Ex: the filters match no rows, so column_values
        -- is empty), the same rows are returned without any pivoted-out column. That leaves nothing to show if there
        -- are neither row fields nor value names, which is an error.
        CASE WHEN length(pivot_column_keys(column_values, column_subtotals := column_subtotals,
                column_grand_totals := column_grand_totals)) > 0 THEN
            'PIVOT (
                ' || source_sql || '
            )
            -- COLUMNS
            -- The values to pivot out must be listed explicitly, in display order (see pivot_in_sql)
            ON __pivot_column IN (' || pivot_in_sql(columns, column_values,
                    column_subtotals := column_subtotals, column_grand_totals := column_grand_totals) || ')

            -- VALUES
            ' || using_sql || '

            -- ROWS
            GROUP BY ' || pivot_group_by_sql(rows, value_names)
        WHEN length(rows) > 0 OR value_names THEN
            'SELECT ' || pivot_group_by_sql(rows, value_names) || '
            FROM (
                ' || source_sql || '
            )
            GROUP BY ALL'
        ELSE
            error('pivot_table: there are no values of the columns parameter to pivot out, because column_values ' ||
                  '(by default the pivot_table_column_values variable) is empty, and no rows parameter or values on ' ||
                  'rows to show instead. If it was computed by pivot_table_column_values, do the filters match any rows?')
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "columns_values_axis_columns",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- If columns are being pivoted outward (the columns parameter is in use), and the values_axis is columns, use a PIVOT statement.
        -- The PIVOT is wrapped in a CTE so that the row label columns can be renamed to the names of the row fields.
        'WITH raw_pivot AS (
            ' || pivot_or_group_sql(
                pivot_source_sql(table_names, rows, columns, filters, '',
                    subtotals := subtotals, grand_totals := grand_totals,
                    column_subtotals := column_subtotals, column_grand_totals := column_grand_totals),
                -- If values are passed in, use one or more values as summary metrics
                coalesce('USING ' || values_sql(values), ''),
                rows, columns, column_values,
                column_subtotals := column_subtotals, column_grand_totals := column_grand_totals) || '
        )
        ' || row_labels_select(rows) || '
        FROM raw_pivot'
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "columns_values_axis_rows",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "rows"}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- If columns are being pivoted outward (the columns parameter is in use), and the values_axis is rows,
        -- use one PIVOT statement per value and stack them using UNION ALL BY NAME.
        -- The stack of PIVOTs is wrapped in a CTE so that the row label columns can be renamed to the names of the row fields.
        'WITH raw_pivot AS ( '||
            sql_concat(
                -- For each value, use a PIVOT statement, then stack each value together with UNION ALL BY NAME
                list_transform(values, lambda i:
                    '
                    FROM (
                        ' || pivot_or_group_sql(
                            pivot_source_sql(table_names, rows, columns, filters, ', ' || sq(i) || ' AS value_names',
                                subtotals := subtotals, grand_totals := grand_totals,
                                column_subtotals := column_subtotals, column_grand_totals := column_grand_totals),
                            -- Each PIVOT will use a single value metric
                            'USING ' || nq(i),
                            rows, columns, column_values, value_names := true,
                            column_subtotals := column_subtotals, column_grand_totals := column_grand_totals) || '
                    )
                    '
                ),
                ' UNION ALL BY NAME '
            ) || '
        )
        ' || row_labels_select(rows) || '
        FROM raw_pivot'
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "sort_pivot_sql",
     {{"pivot_sql", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"sort", NO_DEFAULT, nullptr}, {"value_names", FALSE_DEFAULT, nullptr}},
     R"(
        -- Order the output of a pivot (pivot_sql), optionally by the sort parameter: a list of ORDER BY expressions, such as
        -- 'product_line desc' or '"2022_Q1" + "2022_Q2" desc nulls first'. The expressions are evaluated against the
        -- output columns of the pivot (the row fields, value_names, and the value or pivoted-out columns by their output names).
        -- Without sort expressions, this is the default order: by the row fields, then value_names (ascending, NULLs first),
        -- with subtotal rows below their group and grand total rows last. It is a plain ORDER BY: a row field's position
        -- (__pivot_row_level < i is true for the subtotal or grand total rows that total that field) comes before its value.
        -- pivot_sql is returned unchanged if there is no sort and it has a single row (no row fields and no value_names).
        --
        -- Like Excel, the order respects the row subtotals and grand totals:
        --   * every row is ranked against the other rows at its level (see total_levels) by the sort expressions,
        --     then by the row fields and value_names, which keeps ties in their default order (__pivot_rank)
        --   * groups of the rows parameter are ordered by the rank of their subtotal row (__pivot_sort_<level>;
        --     with values_axis := 'rows', the first of their subtotal rows), so groups stay together,
        --     subtotal rows stay below their group, and grand total rows stay last
        --   * without subtotals there are no groups, so the detail rows are simply sorted (above any grand total rows)
        CASE WHEN coalesce(length(sort), 0) = 0 AND length(rows) = 0 AND NOT value_names THEN pivot_sql
        WHEN coalesce(length(sort), 0) = 0 THEN
            'FROM (
                ' || pivot_sql || '
            )
            ORDER BY ' || sql_concat(
                list_transform(rows, lambda r, i: '__pivot_row_level < ' || i || ', ' || dq(r) || ' ASC NULLS FIRST')
                || CASE WHEN value_names THEN ['value_names ASC NULLS FIRST'] ELSE [] END, ', ')
        ELSE
            'WITH __pivot_output AS (
                ' || pivot_sql || '
            ), __pivot_ranked AS (
                SELECT *, row_number() OVER (
                    PARTITION BY __pivot_row_level
                    ORDER BY ' || sql_concat(
                        -- Each sort expression ends its line, so that a trailing -- comment cannot hide what follows
                        list_transform(nq_list(coalesce(sort, [])), lambda s: s || chr(10))
                        || list_transform(rows, lambda r: dq(r) || ' ASC NULLS FIRST')
                        || CASE WHEN value_names THEN ['value_names ASC NULLS FIRST'] ELSE [] END, ', ') || '
                ) AS __pivot_rank
                FROM __pivot_output
            )' ||
            CASE WHEN length(rows) = 0 THEN '
            SELECT * EXCLUDE (__pivot_rank) FROM __pivot_ranked ORDER BY __pivot_rank'
            ELSE ', __pivot_sort_keys AS (
                SELECT *, ' || sql_concat(list_transform(rows, lambda r, i:
                    'min(__pivot_rank) FILTER (WHERE __pivot_row_level = ' || i || ') OVER (PARTITION BY ' ||
                        sql_concat(dq_list(rows[1:i]), ', ') || ') AS __pivot_sort_' || i), ',
                    ') || '
                FROM __pivot_ranked
            )
            SELECT * EXCLUDE (__pivot_rank, ' || sql_concat(list_transform(rows, lambda r, i: '__pivot_sort_' || i), ', ') || ')
            FROM __pivot_sort_keys
            ORDER BY ' || sql_concat(list_transform(rows, lambda r, i:
                    '__pivot_row_level < ' || i || ', __pivot_sort_' || i), ', ') || ', __pivot_rank'
            END
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_table_column_values",
     {{"table_names", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}},
     R"(
        -- DuckDB MACROs must be a single statement, and to keep the PIVOT statement a single statement also,
        -- we need to already know the names of the columns that are being pivoted out.
        -- This function returns the combinations of values of the columns parameter that exist in the data
        -- (one list of values per combination, sorted), to be stored in a variable before calling pivot_table:
        --     SET VARIABLE pivot_table_column_values = pivot_table_column_values(['my_table'], ['year', 'quarter'], []);
        -- pivot_table reads that variable by default (or accepts the list directly with column_values := ...).
        -- Note that this is safe to call with an empty columns list, so calling code can
        -- always set the variable, even if it is not going to be used.
        (
            -- (Sorted by the column names, Ex: 2022_Q1, with NULLs named NULL. Each value is compared on its own, and a
            -- NULL follows the string NULL, so that the combinations of each subtotal group stay together.)
            SELECT coalesce(list(column_value ORDER BY list_transform(column_value, lambda x: {'name': coalesce(x, 'NULL'), 'is_null': x IS NULL})), [])
            FROM query(
                '
            FROM query_table(['||dq_concat(table_names, ', ')||'])
            SELECT DISTINCT
                -- As VARCHAR, as in pivot_column_key_sql
                ['||coalesce(sql_concat(list_transform(dq_list(columns), lambda i: i || '::VARCHAR'), ', '), '''1''')||'] AS column_value
            '|| where_sql(filters) ||'
            '
            )
        )
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "check_column_values",
     {{"columns", NO_DEFAULT, nullptr}, {"column_values", NO_DEFAULT, nullptr}},
     R"(
        -- column_values, after checking that it is known and has one value per field of the columns parameter
        CASE WHEN column_values IS NULL THEN
            -- (The list cannot be computed inline: query() does not accept subqueries, so it is computed in a prior statement)
            error('pivot_table: when the columns parameter is in use, the values to pivot out must be known in advance. ' ||
                  'First run: SET VARIABLE pivot_table_column_values = pivot_table_column_values(table_names, columns, filters); ' ||
                  'or pass a list or another variable, such as column_values := $my_values')
        WHEN list_bool_or(list_transform(column_values, lambda v: length(v) IS DISTINCT FROM length(columns))) THEN
            error('pivot_table: each entry of column_values (by default the pivot_table_column_values variable) must have ' ||
                  'one value per field of the columns parameter (' || length(columns) || '). Was it computed for other columns?')
        ELSE column_values
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "cast_column_values",
     {{"column_values", NO_DEFAULT, nullptr}},
     R"(
        -- column_values as VARCHAR[][], so that it can hold values of other types (Ex: [[2022], [2023]]).
        -- Lists nested deeper, or of structs, maps or unions, would also cast, but to strings that match no column value.
        -- (Other shapes, Ex: [2022, 2023], cannot be cast to VARCHAR[][] at all, which DuckDB reports itself.)
        CASE WHEN regexp_matches(typeof(column_values), '(\[\d*\]){3}$|^(STRUCT|MAP|UNION)\(') THEN
            error('pivot_table: column_values (by default the pivot_table_column_values variable) must be a list of ' ||
                  'lists of values, one list per combination of values of the columns parameter ' ||
                  '(Ex: [[2022, ''Q1''], [2022, ''Q2'']]), not ' || typeof(column_values))
        ELSE column_values::VARCHAR[][]
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "resolve_column_values",
     {{"columns", NO_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}},
     R"(
        -- The combinations of column values to pivot out: the column_values parameter if passed, otherwise the
        -- pivot_table_column_values variable. Only needed when the columns parameter is in use.
        -- Both are cast to VARCHAR[][] before they are combined, so that either can hold other types.
        CASE WHEN length(columns) = 0 THEN []::VARCHAR[][]
        ELSE check_column_values(columns, coalesce(cast_column_values(column_values), cast_column_values(getvariable('pivot_table_column_values'))))
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_table_sql",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"sort", EMPTY_LIST_DEFAULT, nullptr}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- Build the SQL string that pivot_table executes.
        -- If the columns parameter is populated, a PIVOT statement will be executed.
        -- If an empty columns parameter is passed, then the statement will be a group by.
        -- The values_axis describes which axis to put multiple values parameters onto.
        --    Ex: If values:=['sum(col1)', 'max(col2)'], should we have a separate column for each value or a separate row?
        -- If columns are passed in, the values axis should be handled differently, so there are 2 cases for the different values_axis parameters
        -- The result is then ordered, by the sort parameter if any (see sort_pivot_sql).
        sort_pivot_sql(
        -- (values_axis is read as VARCHAR, so that a value of another type gets the error below)
        CASE WHEN values_axis::VARCHAR IS NULL OR values_axis::VARCHAR NOT IN ('columns', 'rows') THEN
            error('pivot_table: values_axis must be ''columns'' or ''rows'', not ' || coalesce(sq(values_axis::VARCHAR), 'NULL'))
        WHEN length(columns) = 0 THEN
            no_columns(table_names, values, rows, filters, values_axis := values_axis::VARCHAR, subtotals := subtotals, grand_totals := grand_totals)
        WHEN values_axis::VARCHAR = 'columns' OR length(values) = 0 THEN
            columns_values_axis_columns(table_names, values, rows, columns, filters, values_axis := 'columns',
                subtotals := subtotals, grand_totals := grand_totals, column_values := resolve_column_values(columns, column_values),
                column_subtotals := column_subtotals, column_grand_totals := column_grand_totals)
        WHEN values_axis::VARCHAR = 'rows' THEN
            columns_values_axis_rows(table_names, values, rows, columns, filters, values_axis := 'rows',
                subtotals := subtotals, grand_totals := grand_totals, column_values := resolve_column_values(columns, column_values),
                column_subtotals := column_subtotals, column_grand_totals := column_grand_totals)
        END,
        -- (NULL and blank sort expressions are ignored)
        rows, list_filter(coalesce(sort, []), lambda s: trim(s) != ''), value_names := values_axis::VARCHAR = 'rows' AND length(values) > 0)
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_TABLE, "pivot_table",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"sort", EMPTY_LIST_DEFAULT, nullptr}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- Dynamically build up a SQL string (see pivot_table_sql) then execute it using the query function.
        -- This function only requires one of these three lists to have at least one element: rows, values, columns.
        -- The filters list is optional.
        -- sort is a list of ORDER BY expressions over the output columns (see sort_pivot_sql).
        -- subtotals and grand_totals add totals of the rows parameter (extra rows).
        -- column_subtotals and column_grand_totals add totals of the columns parameter (extra columns).
        -- column_values defaults to the pivot_table_column_values variable (see pivot_table_column_values).
        FROM query(
            pivot_table_sql(table_names, values, rows, columns, filters, values_axis := values_axis, sort := sort,
                subtotals := subtotals, grand_totals := grand_totals, column_values := column_values,
                column_subtotals := column_subtotals, column_grand_totals := column_grand_totals)
        )
        SELECT * EXCLUDE (dummy_column, __pivot_row_level)
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_TABLE, "pivot_table_show_sql",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"sort", EMPTY_LIST_DEFAULT, nullptr}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}, {"column_subtotals", FALSE_DEFAULT, nullptr}, {"column_grand_totals", FALSE_DEFAULT, nullptr}},
     R"(
        -- Show the SQL that pivot_table would have executed.
        -- Useful for debugging or understanding the inner workings of pivot_table.
        SELECT pivot_table_sql(table_names, values, rows, columns, filters, values_axis := values_axis, sort := sort,
                subtotals := subtotals, grand_totals := grand_totals, column_values := column_values,
                column_subtotals := column_subtotals, column_grand_totals := column_grand_totals) AS sql_string
    )"},
};
// clang-format on

duckdb_v2_str ToStr(const char *text) {
	duckdb_v2_str result;
	result.ptr = text;
	result.len = strlen(text);
	return result;
}

bool CreateDefaultValue(duckdb_v2_factory_handle factory, duckdb_v2_logical_type_handle null_type,
                        duckdb_v2_logical_type_handle varchar_type, const MacroParameter &parameter, duckdb_v2_value_handle *out_value,
                        duckdb_v2_error_info_handle *err) {
	*out_value = nullptr;
	switch (parameter.default_kind) {
	case NO_DEFAULT:
		return true;
	case NULL_DEFAULT:
		return duckdb_v2_value_create_null(factory, null_type, out_value, err) == DUCKDB_V2_ERROR_NONE;
	case FALSE_DEFAULT:
	case TRUE_DEFAULT:
		return duckdb_v2_value_create_bool(factory, parameter.default_kind == TRUE_DEFAULT, out_value, err) ==
		       DUCKDB_V2_ERROR_NONE;
	case VARCHAR_DEFAULT: {
		auto text = ToStr(parameter.varchar_default);
		return duckdb_v2_value_create_varchar(factory, &text, out_value, err) == DUCKDB_V2_ERROR_NONE;
	}
	case EMPTY_LIST_DEFAULT:
		return duckdb_v2_value_create_list(factory, varchar_type, nullptr, 0, out_value, err) == DUCKDB_V2_ERROR_NONE;
	}
	return false;
}

bool RegisterMacro(duckdb_v2_extension_handle extension, duckdb_v2_factory_handle factory,
                   duckdb_v2_logical_type_handle any_type, duckdb_v2_logical_type_handle null_type,
                   duckdb_v2_logical_type_handle varchar_type, const PivotTableMacro &macro,
                   duckdb_v2_error_info_handle *err) {
	duckdb_v2_macro_function_handle function = nullptr;
	bool success = false;
	do {
		if (duckdb_v2_macro_function_create(factory, macro.type, &function, err) != DUCKDB_V2_ERROR_NONE) {
			break;
		}
		auto name = ToStr(macro.name);
		if (duckdb_v2_macro_function_set_name(function, &name, err) != DUCKDB_V2_ERROR_NONE) {
			break;
		}
		auto body = ToStr(macro.body);
		if (duckdb_v2_macro_function_set_body(function, &body, err) != DUCKDB_V2_ERROR_NONE) {
			break;
		}
		duckdb_v2_function_signature_handle signature;
		if (duckdb_v2_macro_function_get_signature(function, &signature, err) != DUCKDB_V2_ERROR_NONE) {
			break;
		}
		bool parameters_added = true;
		for (const auto &parameter : macro.parameters) {
			duckdb_v2_value_handle default_value;
			if (!CreateDefaultValue(factory, null_type, varchar_type, parameter, &default_value, err)) {
				parameters_added = false;
				break;
			}
			auto parameter_name = ToStr(parameter.name);
			// ANY leaves the parameter untyped, like a parameter of a SQL CREATE MACRO statement
			auto status = duckdb_v2_function_signature_add_parameter(signature, &parameter_name, any_type, default_value,
			                                                         DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD, err);
			duckdb_v2_value_destroy(&default_value);
			if (status != DUCKDB_V2_ERROR_NONE) {
				parameters_added = false;
				break;
			}
		}
		if (!parameters_added) {
			break;
		}
		success = duckdb_v2_extension_register_macro_function(extension, function, err) == DUCKDB_V2_ERROR_NONE;
	} while (false);
	duckdb_v2_macro_function_destroy(&function);
	return success;
}

} // namespace

DUCKDB_EXTENSION_ENTRYPOINT(duckdb_v2_extension_handle extension, duckdb_v2_context_handle context,
                            duckdb_v2_error_info_handle *err) {
	duckdb_v2_factory_handle factory;
	if (duckdb_v2_context_get_factory(context, &factory, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	duckdb_v2_logical_type_handle any_type = nullptr;
	duckdb_v2_logical_type_handle null_type = nullptr;
	duckdb_v2_logical_type_handle varchar_type = nullptr;
	auto null_type_text = ToStr("VARCHAR[][]");
	if (duckdb_v2_factory_create_type_from_id(factory, DUCKDB_V2_LOGICAL_TYPE_ID_ANY, nullptr, nullptr, 0, &any_type,
	                                          err) == DUCKDB_V2_ERROR_NONE &&
	    // NULL defaults are only used for column_values (lists of combinations of values), typed as VARCHAR[][]
	    duckdb_v2_factory_create_type_from_text(factory, &null_type_text, &null_type, err) == DUCKDB_V2_ERROR_NONE &&
	    // The element type of the empty list default of the sort parameter
	    duckdb_v2_factory_create_type_from_id(factory, DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR, nullptr, nullptr, 0,
	                                          &varchar_type, err) == DUCKDB_V2_ERROR_NONE) {
		for (const auto &macro : PIVOT_TABLE_MACROS) {
			if (!RegisterMacro(extension, factory, any_type, null_type, varchar_type, macro, err)) {
				break;
			}
		}
	}
	duckdb_v2_logical_type_destroy(&varchar_type);
	duckdb_v2_logical_type_destroy(&null_type);
	duckdb_v2_logical_type_destroy(&any_type);
}

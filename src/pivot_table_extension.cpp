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

enum DefaultKind { NO_DEFAULT, NULL_DEFAULT, FALSE_DEFAULT, TRUE_DEFAULT, VARCHAR_DEFAULT };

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
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "nq_concat",
     {{"my_list", NO_DEFAULT, nullptr}, {"separator", NO_DEFAULT, nullptr}},
     R"( 
        -- We want to tolerate cases where a list is blank and use it to remove entire clauses
        -- (Ex: if there are no filters, there should be no where clause at all)
        CASE WHEN length(my_list) = 0 THEN NULL
        ELSE list_reduce(nq_list(my_list), lambda x, y: x || separator || y)
        END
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
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "totals_list",
     {{"rows", NO_DEFAULT, nullptr}, {"subtotals", TRUE_DEFAULT, nullptr}, {"grand_totals", TRUE_DEFAULT, nullptr}},
     R"( 
    -- Return a list of expressions that will be used in a "SELECT * REPLACE(" clause
    -- in order to enable subtotals and/or grand totals.
    -- This will be used to hardcode all values within specific columns into a single string
    -- so that when an aggregation is applied, it aggregates across the subtotal or grand_total level of granularity
    -- An example output would be: ['zzzSubtotal' as "subcat", 'zzzGrand Total' as "subcat", 'zzzGrand Total' as "category"]
    -- The zzz's are used to force the subtotals and grand totals to be placed at the bottom of the raw data when sorting
    [
        CASE WHEN i = length(rows) - 1 THEN 
            nq_concat(
                list_transform(
                    rows[:-(i+1):-1],
                    lambda j: '''zzzGrand Total'' as ' || dq(j)
                ),
                ', '
            )
        ELSE 
            nq_concat(
                list_transform(
                    rows[:-(i+1):-1],
                    lambda j: '''zzzSubtotal'' as ' || dq(j)
                ),
                ', '
            )
        END
        for i in range(
            CASE WHEN subtotals THEN 0 ELSE length(rows) - 1 END, /* If no subtotals, only do the all-columns case  */
            CASE WHEN grand_totals THEN length(rows) ELSE length(rows) - 1 END) /* If no grand_totals, we don't do all rows, we do rows-1 (there is no subtotal on first "row" parameter element)*/
    ]
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "replace_zzz",
     {{"rows", NO_DEFAULT, nullptr}, {"extra_cols", NO_DEFAULT, nullptr}},
     R"( 
        -- After sorting, remove the zzz's that forced subtotals and grand totals to the bottom
        'SELECT 
            replace(
                replace(
                    COLUMNS(lambda c: list_contains(['|| sq_concat(rows, ', ') ||', ' || 
                        sq_concat(extra_cols, ', ')|| '], c))::varchar,
                    ''zzzSubtotal'',
                    ''Subtotal''
                    ),
                ''zzzGrand Total'',
                ''Grand Total''),
            columns(lambda c: NOT list_contains(['||sq_concat(rows, ', ')||'], c) AND c NOT IN (' || 
                sq_concat(extra_cols, ', ') ||'))
        '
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
                nq_concat(list_transform(rows, lambda r: 'case when list_aggregate(['||nq_concat(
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
            
            -- VALUES 
            -- If values_axis is columns, then just have a separate column for each value
            -- If values_axis is rows, unnest so that there is a separate row for each value
            '||CASE WHEN values_axis != 'rows' OR length(values) = 0 THEN '' 
                ELSE ' UNNEST(['||sq_concat(values, ', ')||']) AS value_names, 
                    UNNEST([' END||'
                    '||coalesce(nq_concat(values, ', ')||' ', '') ||'
            '||CASE WHEN values_axis != 'rows' OR length(values) = 0 THEN '' ELSE ']) AS values ' END||'
        
        -- FILTERS 
        -- Filter the data if requested. The WHERE clause is entirely removed if filters is an empty list.
        '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '') ||'
        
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
        list_aggregate(['||nq_concat(
                        list_transform(
                            rows,
                            lambda i: 'GROUPING('||dq(i)||')'),
                            ', ') ||'],
                        ''sum'') != '||length(rows) ELSE '' END|| '
        
        -- If using subtotals or grand_totals, ensure the subtotal/grand_total rows are sorted below non-total values.
        -- If not, just ORDER BY ALL NULLS FIRST
        ORDER BY ' || 
            CASE WHEN (subtotals OR grand_totals) AND length(rows) > 0 THEN 
                nq_concat(
                    list_transform(
                        rows,
                        lambda i: 'GROUPING('||dq(i)||'), '||dq(i)),
                    ', ') || '
                -- If we have values_axis of rows, we need to include the value_names column to maintain deterministic ordering
                ' ||CASE WHEN values_axis = 'rows' AND length(values) > 0 THEN ', value_names ' ELSE ' ' END
            ELSE 'ALL NULLS FIRST ' 
            END 
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "columns_values_axis_columns",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}},
     R"( 
        -- If columns are being pivoted outward (the columns parameter is in use), and the values_axis is columns, use a PIVOT statement.
        -- The PIVOT is wrapped in a CTE so that subtotal/grand_total indicators can be renamed to friendly names (without zzz)
        -- after having been sorted correctly.
        'WITH raw_pivot AS (
            PIVOT (
                '||
                -- If using subtotals or grand_totals, add in extra copies of the raw data,
                -- but with some or all column values replaced with static strings (Ex: zzzSubtotal)
                -- so that the aggregations are at the subtotal or grand_total level instead of at the original level of granularity.
                CASE WHEN (subtotals OR grand_totals) AND length(rows) > 0 THEN 
                    nq_concat(
                        ['FROM query_table(['||dq_concat(table_names, ', ')||']) 
                        SELECT *, 1 as dummy_column
                        
                        -- FILTERS
                        '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '')] || 
                        list_transform(
                            totals_list(rows, subtotals:=subtotals, grand_totals:=grand_totals),
                            lambda k: 
                            'FROM query_table(['||dq_concat(table_names, ', ')||']) 
                            SELECT * replace(' || k || '), 1 as dummy_column

                            -- FILTERS
                            '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '')
                        ),
                        ' 
                        UNION ALL BY NAME 
                        ' 
                    )
                ELSE '
                    FROM query_table(['||dq_concat(table_names, ', ')||']) 
                    SELECT *, 1 as dummy_column

                    -- FILTERS
                    '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '')
                END ||'
            )
            -- COLUMNS 
            -- When pivoting, do not use all combinations of values in the columns parameter,
            -- only use the combinations that actually exist in the data. 
            -- This is achieved by only pivoting ON one expression (that has all columns concatenated together)
            -- The values to pivot out must be listed explicitly. They come from column_values
            -- (see pivot_table_column_values and resolve_column_values).
            -- The ON expression is parenthesized so that IN is not parsed as part of it.
            ON ('||dq_concat(columns, ' || ''_'' || ')||') IN ('||sq_concat(column_values, ', ')||')

            -- VALUES
            -- If values are passed in, use one or more values as summary metrics
            '|| coalesce('USING '||nq_concat(values, ', '), '')||'

            -- ROWS
            GROUP BY dummy_column'||coalesce(', '||dq_concat(rows, ', '),'') || ' 
            ORDER BY ALL NULLS FIRST LIMIT 10000000000
        ) FROM raw_pivot 
        '|| CASE WHEN (subtotals OR grand_totals) AND length(rows) > 0 THEN 
            replace_zzz(rows, ['dummy_column'])
        ELSE ''
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "columns_values_axis_rows",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "rows"}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}},
     R"( 
        -- If columns are being pivoted outward (the columns parameter is in use), and the values_axis is rows,
        -- use one PIVOT statement per value and stack them using UNION ALL BY NAME.
        -- The stack of PIVOTs is wrapped in a CTE so that subtotal/grand_total indicators can be renamed to friendly names 
        -- (without zzz) after having been sorted correctly.
        'WITH raw_pivot AS ( '||
            nq_concat(
                -- For each value, use a PIVOT statement, then stack each value together with UNION ALL BY NAME
                list_transform(values, lambda i: 
                    '
                    FROM (
                        PIVOT (
                            '||
                            -- If using subtotals or grand_totals, add in extra copies of the raw data,
                            -- but with some or all column values replaced with static strings (Ex: zzzSubtotal)
                            -- so that the aggregations are at the subtotal or grand_total level instead of at the original level of granularity.
                            CASE WHEN (subtotals OR grand_totals) AND length(rows) > 0 THEN 
                                nq_concat(
                                    ['FROM query_table(['||dq_concat(table_names, ', ')||']) 
                                    SELECT *, 1 as dummy_column, '|| sq(i)||' AS value_names 

                                    -- FILTERS
                                    '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '')] || 
                                    list_transform(
                                        totals_list(rows, subtotals:=subtotals, grand_totals:=grand_totals),
                                        lambda k: 
                                        'FROM query_table(['||dq_concat(table_names, ', ')||']) 
                                        SELECT * replace(' || k || '), 1 as dummy_column, '|| sq(i) ||' AS value_names 

                                        -- FILTERS
                                        '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '')
                                    ),
                                    ' 
                                    UNION ALL BY NAME 
                                    '
                                )
                            ELSE '
                                FROM query_table(['||dq_concat(table_names, ', ')||']) 
                                SELECT *, 1 as dummy_column, '|| sq(i) ||' AS value_names 

                                -- FILTERS
                                '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '')
                            END ||'
                        )
                        -- COLUMNS
                        -- When pivoting, do not use all combinations of values in the columns parameter,
                        -- only use the combinations that actually exist in the data. 
                        -- This is achieved by only pivoting ON one expression (that has all columns concatenated together)
                        -- The values to pivot out must be listed explicitly (see resolve_column_values).
                        -- The ON expression is parenthesized so that IN is not parsed as part of it.
                        ON ('||dq_concat(columns, ' || ''_'' || ')||') IN ('||sq_concat(column_values, ', ')||')
                        
                        -- VALUES
                        -- Each PIVOT will use a single value metric
                        USING '|| nq(i) ||'

                        -- ROWS
                        GROUP BY dummy_column' ||coalesce(', '||dq_concat(rows, ', '),'')||', value_names 
                    ) 
                    ' 
                ),
                ' UNION ALL BY NAME '
            ) || '
        ), ordered_pivot AS (FROM raw_pivot ORDER BY ALL NULLS FIRST LIMIT 10000000000)
        FROM ordered_pivot 
        '|| CASE WHEN (subtotals OR grand_totals) AND length(rows) > 0 THEN 
            replace_zzz(rows, ['dummy_column', 'value_names'])
        ELSE ''
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "pivot_table_column_values",
     {{"table_names", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}},
     R"(
        -- DuckDB MACROs must be a single statement, and to keep the PIVOT statement a single statement also,
        -- we need to already know the names of the columns that are being pivoted out.
        -- This function returns them as a sorted list, to be stored in a variable before calling pivot_table:
        --     SET VARIABLE pivot_table_column_values = pivot_table_column_values(['my_table'], ['year'], []);
        -- pivot_table reads that variable by default (or accepts the list directly with column_values := ...).
        -- Note that this is safe to call with an empty columns list, so calling code can
        -- always set the variable, even if it is not going to be used.
        (
            SELECT coalesce(list(column_value ORDER BY column_value), [])
            FROM query(
                '
            FROM query_table(['||dq_concat(table_names, ', ')||'])
            SELECT DISTINCT
                -- When pivoting, do not use all combinations of values in the columns parameter,
                -- only use the combinations that actually exist in the data.
                -- This is achieved by only pivoting ON one expression (that has all columns concatenated together).
                -- Therefore, we concatenate everything together here with an _ separator.
                '||coalesce(nq_concat(list_transform(dq_list(columns), lambda i: 'coalesce(' ||i||'::varchar , ''NULL'')'), ' || ''_'' || ')||'', '1')||' AS column_value
            '|| coalesce('WHERE 1=1 AND ' || nq_concat(filters, ' AND '), '') ||'
            '
            )
        )
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_SCALAR, "resolve_column_values",
     {{"columns", NO_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}},
     R"(
        -- The values to pivot out: the column_values parameter if passed, otherwise the
        -- pivot_table_column_values variable. Only needed when the columns parameter is in use.
        CASE WHEN length(columns) = 0 THEN []::VARCHAR[]
        WHEN coalesce(column_values, getvariable('pivot_table_column_values')) IS NULL THEN
            -- (The list cannot be computed inline: query() does not accept subqueries, so it is computed in a prior statement)
            error('pivot_table: when the columns parameter is in use, the values to pivot out must be known in advance. ' ||
                  'First run: SET VARIABLE pivot_table_column_values = pivot_table_column_values(table_names, columns, filters); ' ||
                  'or pass a list or another variable, such as column_values := $my_values')
        ELSE coalesce(column_values, getvariable('pivot_table_column_values'))::VARCHAR[]
        END
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_TABLE, "pivot_table",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}},
     R"( 
        -- Dynamically build up a SQL string then execute it using the query function.
        -- If the columns parameter is populated, a PIVOT statement will be executed.
        -- If an empty columns parameter is passed, then the statement will be a group by.
        -- The values_axis describes which axis to put multiple values parameters onto. 
        --    Ex: If values:=['sum(col1)', 'max(col2)'], should we have a separate column for each value or a separate row?
        -- If columns are passed in, the values axis should be handled differently, so there are 2 cases for the different values_axis parameters
        -- This function only requires one of these three lists to have at least one element: rows, values, columns. 
        -- The filters list is optional. 
        FROM query(
            CASE WHEN length(columns) = 0 THEN 
                no_columns(table_names, values, rows, filters, values_axis := values_axis, subtotals := subtotals, grand_totals := grand_totals)
            WHEN values_axis = 'columns' OR length(values) = 0 THEN 
                columns_values_axis_columns(table_names, values, rows, columns, filters, values_axis := 'columns', subtotals := subtotals, grand_totals := grand_totals, column_values := resolve_column_values(columns, column_values))
            WHEN values_axis = 'rows' THEN 
                columns_values_axis_rows(table_names, values, rows, columns, filters, values_axis := 'rows', subtotals := subtotals, grand_totals := grand_totals, column_values := resolve_column_values(columns, column_values))
            END
        )
        SELECT * EXCLUDE (dummy_column)
    )"},
    {DUCKDB_V2_MACRO_FUNCTION_TYPE_TABLE, "pivot_table_show_sql",
     {{"table_names", NO_DEFAULT, nullptr}, {"values", NO_DEFAULT, nullptr}, {"rows", NO_DEFAULT, nullptr}, {"columns", NO_DEFAULT, nullptr}, {"filters", NO_DEFAULT, nullptr}, {"values_axis", VARCHAR_DEFAULT, "columns"}, {"subtotals", FALSE_DEFAULT, nullptr}, {"grand_totals", FALSE_DEFAULT, nullptr}, {"column_values", NULL_DEFAULT, nullptr}},
     R"( 
        -- Show the SQL that pivot_table would have executed. 
        -- Useful for debugging or understanding the inner workings of pivot_table.
        SELECT 
                CASE WHEN length(columns) = 0 THEN 
                    no_columns(table_names, values, rows, filters, values_axis := values_axis, subtotals := subtotals, grand_totals := grand_totals)
                WHEN values_axis = 'columns' OR length(values) = 0 THEN 
                    columns_values_axis_columns(table_names, values, rows, columns, filters, values_axis := 'columns', subtotals := subtotals, grand_totals := grand_totals, column_values := resolve_column_values(columns, column_values))
                WHEN values_axis = 'rows' THEN 
                    columns_values_axis_rows(table_names, values, rows, columns, filters, values_axis := 'rows', subtotals := subtotals, grand_totals := grand_totals, column_values := resolve_column_values(columns, column_values))
                END AS sql_string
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
                        const MacroParameter &parameter, duckdb_v2_value_handle *out_value,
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
	}
	return false;
}

bool RegisterMacro(duckdb_v2_extension_handle extension, duckdb_v2_factory_handle factory,
                   duckdb_v2_logical_type_handle any_type, duckdb_v2_logical_type_handle null_type,
                   const PivotTableMacro &macro,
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
			if (!CreateDefaultValue(factory, null_type, parameter, &default_value, err)) {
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
	auto null_type_text = ToStr("VARCHAR[]");
	if (duckdb_v2_factory_create_type_from_id(factory, DUCKDB_V2_LOGICAL_TYPE_ID_ANY, nullptr, nullptr, 0, &any_type,
	                                          err) == DUCKDB_V2_ERROR_NONE &&
	    // NULL defaults are only used for lists of values (column_values), so they are typed as VARCHAR[]
	    duckdb_v2_factory_create_type_from_text(factory, &null_type_text, &null_type, err) == DUCKDB_V2_ERROR_NONE) {
		for (const auto &macro : PIVOT_TABLE_MACROS) {
			if (!RegisterMacro(extension, factory, any_type, null_type, macro, err)) {
				break;
			}
		}
	}
	duckdb_v2_logical_type_destroy(&null_type);
	duckdb_v2_logical_type_destroy(&any_type);
}

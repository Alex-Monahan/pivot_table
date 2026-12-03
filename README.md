# Pivot_table

This repository is based on https://github.com/duckdb/extension-template-c, check it out if you want to build and ship your own DuckDB extension using the C API.

---

This extension, pivot_table, allow you to pivot your data using a spreadsheet-like pivot API.
It is also similar to the Pandas `pivot_table` function. 
It does this solely through SQL macros. The extension's only native code registers those macros through the DuckDB C API
(`duckdb_v2_extension_register_macro_function`), so it does not depend on DuckDB's C++ internals.

Supporting this API means that depending on the parameters, sometimes the DuckDB `PIVOT` function is needed, and other times, a `GROUP BY` will suffice. 
This extension will dynamically generate the required SQL (in a manner that is safe from SQL injection) and then produce the desired output.

The main function is `pivot_table`. When the `columns` parameter is in use, the values to pivot out must be known
before the pivot runs (DuckDB's `PIVOT` inside `query()` needs an explicit `IN` list). Compute them with
`pivot_table_column_values` and store them in the `pivot_table_column_values` variable, which `pivot_table` reads by default.
For a full example, please see below.

The `pivot_table` function accepts the parameters:
* table_names
* values 
* rows
* columns
* filters: a list of SQL conditions (Ex: `['year = 2023 OR quarter = ''Q1''', 'revenue > 0']`), all of which must hold
* values_axis: `'columns'` (the default) puts each of several values in its own column, `'rows'` in its own row (named in a `value_names` column)
* sort: a list of `ORDER BY` expressions for the output rows (Ex: `['product_line desc', '"sum(revenue)" desc']`). See below.
* subtotals: add a subtotal row for each group of the `rows` parameter (except the innermost)
* grand_totals: add a grand total row
* column_values: the combinations of values of the `columns` parameter to pivot out, as a list of lists
  (Ex: `[['2022', 'Q1'], ['2022', 'Q2']]`), with one value per field of the `columns` parameter.
  Values are matched by their text (`::VARCHAR`), so a value must have the type of its column (Ex: `1.0`, not `1`, for a
  DOUBLE column), and a NULL is `NULL` (not the string `'NULL'`). Defaults to the `pivot_table_column_values` variable.
  Pass a list or any other variable instead, for example `column_values := $my_column_values`.
  If it is empty (Ex: the filters match no rows), the result has no pivoted-out columns (other than the column grand
  total, if any), only the `rows` fields (and `value_names`), which is an error if there are neither.
* column_subtotals: add a subtotal column for each group of the `columns` parameter (except the innermost)
* column_grand_totals: add a grand total column

All subtotals and grand totals (rows and columns) are aggregated from the raw data, not from other cells,
so non-additive values such as `avg()`, `count(DISTINCT ...)` or `median()` are correct at every level.

This extension contains many tests, so it is designed to be useful as more than an example, but it is brand new as of 2024-09-16 so please be careful in production!


```sql
CREATE OR REPLACE TABLE business_metrics (
    product_line VARCHAR, product VARCHAR, year INTEGER, quarter VARCHAR, revenue integer, cost integer
);
INSERT INTO business_metrics VALUES
    ('Waterfowl watercraft', 'Duck boats', 2022, 'Q1', 100, 100),
    ('Waterfowl watercraft', 'Duck boats', 2022, 'Q2', 200, 100),
    ('Waterfowl watercraft', 'Duck boats', 2022, 'Q3', 300, 100),
    ('Waterfowl watercraft', 'Duck boats', 2022, 'Q4', 400, 100),
    ('Waterfowl watercraft', 'Duck boats', 2023, 'Q1', 500, 100),
    ('Waterfowl watercraft', 'Duck boats', 2023, 'Q2', 600, 100),
    ('Waterfowl watercraft', 'Duck boats', 2023, 'Q3', 700, 100),
    ('Waterfowl watercraft', 'Duck boats', 2023, 'Q4', 800, 100),

    ('Duck Duds', 'Duck suits', 2022, 'Q1', 10, 10),
    ('Duck Duds', 'Duck suits', 2022, 'Q2', 20, 10),
    ('Duck Duds', 'Duck suits', 2022, 'Q3', 30, 10),
    ('Duck Duds', 'Duck suits', 2022, 'Q4', 40, 10),
    ('Duck Duds', 'Duck suits', 2023, 'Q1', 50, 10),
    ('Duck Duds', 'Duck suits', 2023, 'Q2', 60, 10),
    ('Duck Duds', 'Duck suits', 2023, 'Q3', 70, 10),
    ('Duck Duds', 'Duck suits', 2023, 'Q4', 80, 10),

    ('Duck Duds', 'Duck neckties', 2022, 'Q1', 1, 1),
    ('Duck Duds', 'Duck neckties', 2022, 'Q2', 2, 1),
    ('Duck Duds', 'Duck neckties', 2022, 'Q3', 3, 1),
    ('Duck Duds', 'Duck neckties', 2022, 'Q4', 4, 1),
    ('Duck Duds', 'Duck neckties', 2023, 'Q1', 5, 1),
    ('Duck Duds', 'Duck neckties', 2023, 'Q2', 6, 1),
    ('Duck Duds', 'Duck neckties', 2023, 'Q3', 7, 1),
    ('Duck Duds', 'Duck neckties', 2023, 'Q4', 8, 1),
;

FROM business_metrics;
```

|     product_line     |    product    | year | quarter | revenue | cost |
|----------------------|---------------|-----:|---------|--------:|-----:|
| Waterfowl watercraft | Duck boats    | 2022 | Q1      | 100     | 100  |
| Waterfowl watercraft | Duck boats    | 2022 | Q2      | 200     | 100  |
| Waterfowl watercraft | Duck boats    | 2022 | Q3      | 300     | 100  |
| Waterfowl watercraft | Duck boats    | 2022 | Q4      | 400     | 100  |
| Waterfowl watercraft | Duck boats    | 2023 | Q1      | 500     | 100  |
| Waterfowl watercraft | Duck boats    | 2023 | Q2      | 600     | 100  |
| Waterfowl watercraft | Duck boats    | 2023 | Q3      | 700     | 100  |
| Waterfowl watercraft | Duck boats    | 2023 | Q4      | 800     | 100  |
| Duck Duds            | Duck suits    | 2022 | Q1      | 10      | 10   |
| Duck Duds            | Duck suits    | 2022 | Q2      | 20      | 10   |
| Duck Duds            | Duck suits    | 2022 | Q3      | 30      | 10   |
| Duck Duds            | Duck suits    | 2022 | Q4      | 40      | 10   |
| Duck Duds            | Duck suits    | 2023 | Q1      | 50      | 10   |
| Duck Duds            | Duck suits    | 2023 | Q2      | 60      | 10   |
| Duck Duds            | Duck suits    | 2023 | Q3      | 70      | 10   |
| Duck Duds            | Duck suits    | 2023 | Q4      | 80      | 10   |
| Duck Duds            | Duck neckties | 2022 | Q1      | 1       | 1    |
| Duck Duds            | Duck neckties | 2022 | Q2      | 2       | 1    |
| Duck Duds            | Duck neckties | 2022 | Q3      | 3       | 1    |
| Duck Duds            | Duck neckties | 2022 | Q4      | 4       | 1    |
| Duck Duds            | Duck neckties | 2023 | Q1      | 5       | 1    |
| Duck Duds            | Duck neckties | 2023 | Q2      | 6       | 1    |
| Duck Duds            | Duck neckties | 2023 | Q3      | 7       | 1    |
| Duck Duds            | Duck neckties | 2023 | Q4      | 8       | 1    |

```sql
SET VARIABLE pivot_table_column_values = pivot_table_column_values(['business_metrics'], ['year', 'quarter'], []);

FROM pivot_table(['business_metrics'],
                 ['sum(revenue)', 'sum(cost)'],
                 ['product_line', 'product'],
                 ['year', 'quarter'],
                 [],
                 subtotals:=1,
                 grand_totals:=1,
                 values_axis:='rows'
                 );
```

|     product_line     |    product    | value_names  | 2022_Q1 | 2022_Q2 | 2022_Q3 | 2022_Q4 | 2023_Q1 | 2023_Q2 | 2023_Q3 | 2023_Q4 |
|----------------------|---------------|--------------|---------|---------|---------|---------|---------|---------|---------|---------|
| Duck Duds            | Duck neckties | sum(cost)    | 1       | 1       | 1       | 1       | 1       | 1       | 1       | 1       |
| Duck Duds            | Duck neckties | sum(revenue) | 1       | 2       | 3       | 4       | 5       | 6       | 7       | 8       |
| Duck Duds            | Duck suits    | sum(cost)    | 10      | 10      | 10      | 10      | 10      | 10      | 10      | 10      |
| Duck Duds            | Duck suits    | sum(revenue) | 10      | 20      | 30      | 40      | 50      | 60      | 70      | 80      |
| Duck Duds            | Subtotal      | sum(cost)    | 11      | 11      | 11      | 11      | 11      | 11      | 11      | 11      |
| Duck Duds            | Subtotal      | sum(revenue) | 11      | 22      | 33      | 44      | 55      | 66      | 77      | 88      |
| Waterfowl watercraft | Duck boats    | sum(cost)    | 100     | 100     | 100     | 100     | 100     | 100     | 100     | 100     |
| Waterfowl watercraft | Duck boats    | sum(revenue) | 100     | 200     | 300     | 400     | 500     | 600     | 700     | 800     |
| Waterfowl watercraft | Subtotal      | sum(cost)    | 100     | 100     | 100     | 100     | 100     | 100     | 100     | 100     |
| Waterfowl watercraft | Subtotal      | sum(revenue) | 100     | 200     | 300     | 400     | 500     | 600     | 700     | 800     |
| Grand Total          | Grand Total   | sum(cost)    | 111     | 111     | 111     | 111     | 111     | 111     | 111     | 111     |
| Grand Total          | Grand Total   | sum(revenue) | 111     | 222     | 333     | 444     | 555     | 666     | 777     | 888     |


Variables are scoped to the connection, so concurrent connections do not interfere with each other's column values.
Remember to recompute the variable when the data or the `columns` / `filters` parameters change.

### Column subtotals and grand totals
`column_subtotals` and `column_grand_totals` add total columns the way Excel lays them out: a subtotal column
(named after its group, Ex: `2022_Total`) follows the last column of each group, and the `Grand Total` column comes last.
They combine with the row `subtotals` and `grand_totals` (the corner cells are totals in both directions).
With a single field in the `columns` parameter there are no column subtotals, only the grand total.

```sql
SET VARIABLE pivot_table_column_values = pivot_table_column_values(['business_metrics'], ['year', 'quarter'], []);

FROM pivot_table(['business_metrics'],
                 ['sum(revenue)', 'avg(revenue)'],
                 ['product_line'],
                 ['year', 'quarter'],
                 [],
                 values_axis := 'rows',
                 grand_totals := true,
                 column_subtotals := true,
                 column_grand_totals := true
                 );
```

| product_line         | value_names  | 2022_Q1 | 2022_Q2 | 2022_Q3 | 2022_Q4 | 2022_Total | 2023_Q1 | 2023_Q2 | 2023_Q3 | 2023_Q4 | 2023_Total | Grand Total |
|----------------------|--------------|---------|---------|---------|---------|------------|---------|---------|---------|---------|------------|-------------|
| Duck Duds            | avg(revenue) | 5.5     | 11      | 16.5    | 22      | 13.75      | 27.5    | 33      | 38.5    | 44      | 35.75      | 24.75       |
| Duck Duds            | sum(revenue) | 11      | 22      | 33      | 44      | 110        | 55      | 66      | 77      | 88      | 286        | 396         |
| Waterfowl watercraft | avg(revenue) | 100     | 200     | 300     | 400     | 250        | 500     | 600     | 700     | 800     | 650        | 450         |
| Waterfowl watercraft | sum(revenue) | 100     | 200     | 300     | 400     | 1000       | 500     | 600     | 700     | 800     | 2600       | 3600        |
| Grand Total          | avg(revenue) | 37      | 74      | 111     | 148     | 92.5       | 185     | 222     | 259     | 296     | 240.5      | 166.5       |
| Grand Total          | sum(revenue) | 111     | 222     | 333     | 444     | 1110       | 555     | 666     | 777     | 888     | 2886       | 3996        |

The `Grand Total` average (166.5) is the average of all 24 rows of data, not the average of the averages above it.

Pivoted-out columns are named after their values joined with `_` (NULLs are named `NULL`), but they are matched by the
values themselves, so different values never share a column. If two columns get the same name (Ex: a data value `Total`
next to a subtotal column, or the values `a_b`, `c` and `a`, `b_c`), DuckDB names the second one with a `_1` suffix.

### Sorting
The `sort` parameter takes a list of `ORDER BY` expressions, each optionally followed by `asc` / `desc` and
`nulls first` / `nulls last` (Ex: `'product_line desc'`, `'"2022_Q1" + "2022_Q2" desc nulls first'`).
The expressions are evaluated against the output of the pivot, so they can refer to:
* the fields of the `rows` parameter (Ex: `'product_line desc'`)
* calculated columns, by their output names, in double quotes when they are not simple identifiers:
  a value (Ex: `'"sum(revenue)" desc'`), a pivoted-out column (Ex: `'"2022_Q1" desc'`), or a column total (Ex: `'"Grand Total" desc'`)
* `value_names`, when `values_axis := 'rows'`
* any SQL expression over those columns

By default, rows are ordered by the fields of the `rows` parameter, then by `value_names` (ascending, NULLs first),
with subtotal rows below their group and grand total rows last.
Rows that tie on every sort expression keep this default order. Like Excel, sorting respects the row totals:
groups of the `rows` parameter are ordered by their subtotal row and stay together, subtotal rows stay below their group,
and grand totals stay last. (Without `subtotals`, rows are sorted individually.) With `values_axis := 'rows'`, a group is
ordered by its first subtotal row in sort order, so lead with `'value_names'` to choose which value orders the groups.
When row totals are in use, the row fields are VARCHAR (to hold the `Subtotal` and `Grand Total` labels), so they sort as text.

```sql
SET VARIABLE pivot_table_column_values = pivot_table_column_values(['business_metrics'], ['year'], []);

FROM pivot_table(['business_metrics'],
                 ['sum(revenue)'],
                 ['product_line', 'product'],
                 ['year'],
                 [],
                 sort := ['"Grand Total" desc'],
                 subtotals := true,
                 grand_totals := true,
                 column_grand_totals := true
                 );
```

| product_line         | product       | 2022 | 2023 | Grand Total |
|----------------------|---------------|------|------|-------------|
| Waterfowl watercraft | Duck boats    | 1000 | 2600 | 3600        |
| Waterfowl watercraft | Subtotal      | 1000 | 2600 | 3600        |
| Duck Duds            | Duck suits    | 100  | 260  | 360         |
| Duck Duds            | Duck neckties | 10   | 26   | 36          |
| Duck Duds            | Subtotal      | 110  | 286  | 396         |
| Grand Total          | Grand Total   | 1110 | 2886 | 3996        |

Sort expressions are escaped like the `values` parameter (no semicolons, and `query()` runs a single read-only statement).

## Building
This extension uses the DuckDB C extension API, so building it does not require building DuckDB.
Macro registration is part of the V2 C API, which is unstable in DuckDB 2.x: the binary is pinned to
`TARGET_DUCKDB_VERSION` (see the `Makefile`) and must be rebuilt for each DuckDB release.
The build follows the DuckDB version being built in CI (`DUCKDB_VERSION`, set by the extension-ci-tools), so when the
community extensions repository rebuilds all extensions for a new DuckDB release, this extension is rebuilt for that
release without any change here (as long as the C API functions it uses are unchanged). A CI build of a DuckDB version
that is not a release (Ex: a commit of DuckDB's main branch) targets the default version instead, with a warning. Once DuckDB stabilizes them,
setting `USE_UNSTABLE_C_API=0` produces a single binary that loads in all later DuckDB versions.

### Build steps
Requirements: CMake, a C/C++ compiler, Python 3 (used for the test runner) and Git.
```sh
git submodule update --init --recursive
make configure
make debug
```
The extension is built to `./build/debug/pivot_table.duckdb_extension` (`make release` builds `./build/release/...`).

To target a different DuckDB release, run the build with `DUCKDB_VERSION` set (Ex: `DUCKDB_VERSION=v2.0.0 make configure release`),
or with `TARGET_DUCKDB_VERSION` set, or change the default `TARGET_DUCKDB_VERSION` in the `Makefile`
(`test/make/test_target_duckdb_version.sh` checks which version is targeted). The build downloads that release's
`duckdb_v2.h` and `duckdb_extension_v2.h` into `duckdb_capi/` (`duckdb_capi/DUCKDB_VERSION` records which release they are from),
and the tests run against the same release.

## Running the extension
Start DuckDB with unsigned extensions allowed (`duckdb -unsigned`), then load the built extension:
```sql
LOAD './build/debug/pivot_table.duckdb_extension';
```

Here is a basic example:
```
D create or replace temp table my_table as 
      SELECT x % 11 AS col1, x % 5 AS col2, x % 2 AS col3, 1 AS col4
      FROM range(1,101) t(x)
;
D select * FROM pivot_table(['my_table'],[], ['col3'], [], []);
┌───────┐
│ col3  │
│ int64 │
├───────┤
│     0 │
│     1 │
└───────┘
```

See above for a more complex example.

## Running the tests
The SQL tests in `./test/sql` run with DuckDB's Python sqllogictest runner, against the DuckDB version in `TARGET_DUCKDB_VERSION`:
```sh
make test_debug
```

`test/python/verify_totals.py` cross-checks every cell of pivot_table (over 2,000 combinations of rows, columns, values,
values_axis and all row/column total flags) against plain `GROUP BY` queries on the raw data:
```sh
make verify_totals
```

`test/python/verify_sort.py` checks the order of the rows for every combination of 0, 1 or 2 fields in the rows, columns and
values parameters, with 0, 1 and 2 sort expressions (row fields, calculated columns, `value_names` and expressions), both
values axes and the row and column total flags, against an independent ordering oracle (as well as the default order
without sort expressions):
```sh
make verify_sort
```
Both run in CI (`.github/workflows/MainDistributionPipeline.yml`), as does `test/make/test_target_duckdb_version.sh`.

### Installing the deployed binaries
To install your extension binaries from S3, you will need to do two things. Firstly, DuckDB should be launched with the
`allow_unsigned_extensions` option set to true. How to set this will depend on the client you're using. Some examples:

CLI:
```shell
duckdb -unsigned
```

Python:
```python
con = duckdb.connect(':memory:', config={'allow_unsigned_extensions' : 'true'})
```

NodeJS:
```js
db = new duckdb.Database(':memory:', {"allow_unsigned_extensions": "true"});
```

Secondly, you will need to set the repository endpoint in DuckDB to the HTTP url of your bucket + version of the extension
you want to install. To do this run the following SQL query in DuckDB:
```sql
SET custom_extension_repository='bucket.s3.eu-west-1.amazonaws.com/<your_extension_name>/latest';
```
Note that the `/latest` path will allow you to install the latest extension version available for your current version of
DuckDB. To specify a specific version, you can pass the version instead.

After running these steps, you can install and load your extension using the regular INSTALL/LOAD commands in DuckDB:
```sql
INSTALL pivot_table
LOAD pivot_table
```

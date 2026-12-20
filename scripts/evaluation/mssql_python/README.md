# mssql-python bulk copy evaluation

Scripts behind the evaluation in #83. They compare Microsoft's `mssql-python` bulk copy (`cursor.bulkcopy_arrow`) with the `bcp` CLI this package uses today. These are throwaway evaluation scripts: CI does not run them and the package does not import them.

## Running

You need a SQL Server (the devcontainer's, or the CI service container), `bcp` for the comparisons, and these packages:

```bash
uv run --with mssql-python --with polars --with pandas --with pyarrow python scripts/evaluation/mssql_python/eval_types.py
```

Connection settings come from the test suite's `TARGET_DB__HOST`, `TARGET_DB__PORT`, `TARGET_DB__USERNAME` and `TARGET_DB__PASSWORD`, and default to the CI values. The scripts create and use a database named `eval` (set `EVAL_DATABASE` to change it), and `eval_misc.py` also creates `eval_stage`. `BCP_PATH` overrides where `bcp` is found.

| script | what it checks |
|---|---|
| `eval_types.py` | Round-trip of every asset schema type from polars and pandas; XML and geography; odd names; column mappings; identity; an empty frame; error messages |
| `eval_misc.py` | Three-part names, NaN, implicit conversions, the error on a failed login, and copy speed against `bcp` (`ROWS`, default 1,000,000) |
| `eval_stage.py` | End-to-end staging strategies (copy plus `INSERT ... SELECT`) against today's `bcp` flow |
| `clean.py` | Smoke test on a clean image with no Microsoft driver or tools; see the comment in the file |

## Findings (2026-12-20)

### Works
- `cursor.bulkcopy_arrow(table, frame)` accepts polars DataFrames, pandas DataFrames (Arrow C stream) and pyarrow tables directly. No CSV, no format file, no subprocess.
- Typed round trip, NULLs included: INT, BIGINT, SMALLINT, FLOAT, DECIMAL(18,4), MONEY, BIT, NVARCHAR(MAX), VARCHAR, DATE, TIME, DATETIME, DATETIME2, DATETIMEOFFSET (tz-aware), VARBINARY.
- XML: a string column loads straight into an XML column. Geography/geometry: load WKT/WKB into a staging column, then convert in SQL (as today).
- Tabs, newlines, emoji and accents survive unchanged, so the `__TAB__`/`__NEWLINE__` replacement and its post-load UPDATE are not needed.
- Odd names: `[my schema].[a]]b o'neil;--]` with columns `my col`, `a]b`, `o'neil`, `ünï`. A three-part name `[eval_stage].[dbo].[t3]` works too (staging_database).
- `column_mappings` reorders and skips columns. An identity column can be left out of the frame.
- An empty frame copies 0 rows without an error.
- The password lives in the connection string, not on a command line, and a failed login does not echo it. This fixes the `-P` process-list exposure documented in the README.
- Clean `ubuntu:24.04` + `apt-get install libltdl7 libkrb5-3 libgssapi-krb5-2` + `pip install mssql-python polars pyarrow`: bulk copy works with no msodbcsql18 or mssql-tools18 installed. The ODBC driver ships in the `mssql-python-odbc` wheel. Without those three OS libs, connecting fails with "Failed to load the driver". Windows needs no OS libs (per the README; not tested here).

### Speed (1,000,000 rows x 6 cols: BIGINT, FLOAT, NVARCHAR(100), DATETIME2, BIT, NVARCHAR(MAX))
| method | time |
|---|---|
| bcp CLI, CSV + format file, `-b 5000` (the package today) | 8.5 s |
| bcp CLI, `-b 100000` | 6.6 s |
| bulkcopy_arrow, batch 5000 | 8.0 s |
| bulkcopy_arrow, batch 0 (default) | 7.3 s |
| bulkcopy_arrow, batch 100000 | 6.7 s |
| bulkcopy_arrow, batch 100000, table_lock | 4.9 s |
| bulkcopy_arrow from pandas (numpy dtypes), batch 100000 | 6.2 s |
Same speed as bcp at equal settings. It is faster than today's `-b 5000` default, and faster again with table_lock. No temp files.

### Catches
- **No implicit conversion.** The Arrow type has to match the SQL type. These fail with "type combination is not supported by the Arrow row-major writer": strings into INT, BIT, MONEY or DATETIME2; Float64 into DECIMAL; naive datetime into DATETIMEOFFSET; pandas int with NaN (float64) into INT. The package sends CSV text today and bcp converts it. Choices:
  (a) cast the frame to Arrow types that match the asset schema before the copy, or
  (b) stage every column as NVARCHAR(MAX), copy strings, and CAST in the existing INSERT ... SELECT. This is close to today's flow, and SQL Server does the conversion as bcp does now.
- NaN in a FLOAT column is rejected ("Non-finite float value (NaN) is not allowed"). It must become NULL first, as `_replace_values` does for "nan" today.
- Extra frame columns are dropped without an error (a 2-column frame into a 1-column table copied 1 row). The package already filters columns to the asset schema, so this is safe, but it must not be relied on.
- Error messages are clear and name the column: "String length (7 characters) exceeds schema size (3 characters)", "Cannot insert NULL value into non-nullable column 'a'".
- Bulk copy opens its own connection from the connection string. The parent transaction cannot roll it back, the same as bcp today.
- Needs pyarrow (already a core dependency).
- The SQL around the copy still uses SQLAlchemy + pyodbc, so the system ODBC driver stays a requirement unless those statements also move to mssql-python. Polars `load_input` uses connectorx, which needs no ODBC driver.
- Kerberos (-T) / Entra (-G): these become connection-string keywords (`Trusted_Connection=yes`, `Authentication=ActiveDirectory...`). Not tested here.

### Removing the ODBC driver too
- SQLAlchemy 2.1 ships an `mssql+mssqlpython` dialect (2.0.59, the version locked today, does not). Dagster requires `sqlalchemy>=1.0,<3`, so 2.1 is allowed.
- Tested: `exec_driver_sql("SELECT ? + 1, ?", (1, "x"))` works with `?` placeholders through that dialect, and `engine.raw_connection().cursor().bulkcopy_arrow(...)` works from the same engine.
- With the dialect, bulk copy and connectorx reads, a deployment needs no msodbcsql18, unixODBC or mssql-tools18. Linux still needs libltdl7, libkrb5-3 and libgssapi-krb5-2.

### Staging strategy, end to end (copy + INSERT ... SELECT into typed target), 1M rows
Columns: BIGINT, DECIMAL(18,2), NVARCHAR(100), DATETIME2, BIT, VARBINARY(MAX) from hex. Script: `eval_stage.py`.
| strategy | copy | total |
|---|---|---|
| A. today: CSV, bcp `-b 5000` into typed staging | 8.0 s | 11.3 s |
| B. strings into NVARCHAR(MAX) staging + CAST, batch 5000 | 16.7 s | 22.0 s |
| B. same, batch 100000 + table_lock | 13.1 s | 18.0 s |
| B2. strings into NVARCHAR(4000) staging + CAST, batch 5000 | 6.1 s | 11.0 s |
| **B2. same, batch 100000 + table_lock** | **2.9 s** | **7.6 s** |
| B3. tightly sized VARCHAR/NVARCHAR staging + CAST, 100000 + lock | 4.6 s | 9.1 s |
| C. typed Arrow into typed staging, 100000 + lock | 4.6 s | 7.8 s |
NVARCHAR(MAX) staging is the slow part (LOB storage). NVARCHAR(4000) staging matches typed Arrow and beats today's flow by about 33%.
A CAST failure reads: "Conversion failed when converting the nvarchar value 'x' to data type int." It does not name the column.
Hex input for VARBINARY loads with CONVERT(VARBINARY(MAX), col, 2).

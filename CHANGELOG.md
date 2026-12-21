# Changelog

## 0.2.0

This release makes every SQL statement and `bcp` call safe with untrusted names and values. Before it, a table or column name could run SQL, and a name or password could run shell commands on the Dagster machine. Several of the fixes change behaviour, so read the breaking changes before you upgrade. Stored data is unchanged: existing tables keep working and need no migration.

### Breaking changes

Each change is followed by what to do, if anything.

- **Python 3.11 or newer is required.** 0.1.5 claimed Python 3.8 and later. CI tests 3.11, 3.12, 3.13 and 3.14.
  *Migration:* upgrade Python to 3.11 or newer, or stay on 0.1.5.

- **`PandasBCP` and `PolarsBCP` take a config object.** They no longer take connection settings as keyword arguments: `PandasBCP(host=..., database=...)` raises `TypeError`. Settings now live on the new `BCPConnectionConfig`, a pydantic model exported from `dagster_mssql_bcp.bcp_core`.
  *Migration:* write `PandasBCP(config=BCPConnectionConfig(host=..., port="1433", database=...))`, and the same for `PolarsBCP`.

- **`port` is required and must be a string.** It defaulted to `"1433"` and an int was converted. Leaving it out, or passing `1433`, now raises a validation error.
  *Migration:* pass `port="1433"` (or your port) as a string.

- **Engine settings moved under `.config`.** `bcp.host`, `bcp.database`, `bcp.row_hash_column_name` and the other settings are now `bcp.config.host` and so on. `bcp.config` was a dict and is now the `BCPConnectionConfig`; the old dict is `bcp.config.config`.
  *Migration:* read settings through `bcp.config`.

- **`PandasBCPResource` and `PolarsBCPResource` no longer inherit the engine.** They used to subclass `PandasBCP` and `PolarsBCP`, so every engine method was on the resource. They now offer `load_bcp(...)`, the connection settings, and a new `get_engine()` that returns a `PandasBCP` or `PolarsBCP` built from them. Both IO managers declare `resource: BCPResource`.
  *Migration:* call methods other than `load_bcp` on `resource.get_engine()`.

- **Config values are normalised when the config is built.** `query_props` values are turned into strings (booleans into `yes`/`no`, as before), int values in `bcp_arguments` are turned into strings, and `staging_database` defaults to `""`, meaning the same as `database`, instead of `None`.
  *Migration:* none, unless you compare these values. Then expect strings.

- **`bcp_arguments` values are passed to `bcp` literally.** `bcp` now runs from an argument list, with no shell, on every platform. Shell quotes you put around a value reach `bcp` as part of the value.
  *Migration:* drop embedded quotes, for example `{"-t": '"\t"'}` becomes `{"-t": "\t"}`. Flags with an empty value, such as `{"-u": ""}`, are unchanged.

- **`bcp_arguments` replace the library's options with the same flag.** The load's error limit is now passed as `-m 1` rather than `-m1`, so `{"-m": "10"}` replaces it instead of being added next to it. A `"-m1"` key is no longer an override.
  *Migration:* write the error limit as `{"-m": "1"}`.

- **An empty `username` or `password` is passed to `bcp` as an empty argument**, not as a bare flag. The same applies to an empty `-U`, `-P`, `-d` or `-S` in `bcp_arguments`. A bare `-P` made `bcp` read the next option as the password.
  *Migration:* leave `username` and `password` unset (`None`) when you don't use a SQL login, rather than setting them to `""`.

- **`partition_expr` and `columns` take column names only.** Each name is quoted like any other identifier, so names with spaces or other characters work as they are. A SQL expression such as `CAST(ts AS DATE)` is now treated as a column with that exact name.
  *Migration:* store the value you partition on in its own column and name that column in `partition_expr`.

- **Partition keys match exactly.** Static and dynamic partitions match with `=` instead of `LIKE`. Before, `_` and `%` in a key were wildcards, so the cleanup `DELETE` for `a_b` also removed rows for `a-b`.
  *Migration:* none, unless you relied on wildcard matching. Then give each partition its own key.

- **The asset schema is validated strictly.** Unknown keys (such as the typo `precison`) and an empty schema raise a `ValueError`. Values must have their exact types: `length` is an int above 0 or `"MAX"`, `precision` an int from 1 to 38, `scale` an int from 0 to `precision`, `srid` an int, `hash`, `identity` and `pk` bools, and `datetime_format` a string. `"18"` is not a valid `precision`, and `1` is not a valid `hash`. A key set to `None` counts as left out, and `length`, `precision`, `scale` and `srid` are only checked for the types that use them. The allowed keys are `name`, `alias`, `type`, `length`, `precision`, `scale`, `srid`, `hash`, `identity`, `pk` and `datetime_format`. See [docs/assets.md](docs/assets.md#asset-schema).
  *Migration:* fix any key or value the error names. Use ints and bools, not strings.

- **Names are validated.** Every schema, table and column name, and the `database`, `staging_database` and `*_column_name` settings, are rejected if they are empty, longer than 128 characters, or contain a control character (tab and newline included), NUL, or an invisible formatting character such as a bidi override. Settings are checked when the resource is built, and names before any SQL runs.
  *Migration:* rename anything the error names. Spaces, brackets, quotes, semicolons and non-ASCII letters are all allowed now.

- **Column names must be unique ignoring case, after aliasing.** Columns `A` and `a` in one asset schema raise a `ValueError`, whatever the database collation. The meta columns are compared the same way, so an asset schema column `ROW_HASH` is used as the row hash column.
  *Migration:* rename one of the columns, or use `alias`.

- **The `uuid` argument to `load_bcp` must be a string.** Any string is stored in the load uuid column as given. A value that is not a valid UUID no longer becomes part of the staging table name: a generated UUID is used there instead. A value that is not a string raises a `ValueError` before anything is created.
  *Migration:* pass the uuid as a string (`str(...)`), or leave it out to have one generated.

- **`bcp` failures raise a new message.** `BCP failure` and `Non-zero exit code for bcp` are replaced by `bcp failed with exit code N: <command>`, with the password replaced by `*****`, followed by `bcp`'s `Error` lines, the error file's first line and the failing column's name. Format file generation also fails when `bcp` reports an `Error` line with exit code 0.
  *Migration:* update code or alerts that match the old messages.

- **Read errors from `load_input` are redacted.** A failed read raises a copy of the original exception, of the same type and with the same traceback, with the connection URI and the password replaced by `*****`. It carries a note naming the table and is not chained to the original. If the error can't be copied safely, a `RuntimeError` naming the original type is raised instead.
  *Migration:* none for code that catches the driver's exception type. Code that reads `__cause__` or `__context__` of the error no longer finds the original.

- **A partitioned asset without `partition_expr` raises `ValueError`** instead of `AssertionError`. An asset schema that is neither a list nor an `AssetSchema` raises `ValueError("Invalid asset schema of type ...")` instead of "No data table provided in metadata".
  *Migration:* catch `ValueError` if you caught `AssertionError`.

- **Removed: `BCPLogger` and `dagster_mssql_bcp.bcp_core.shell`.** Neither was part of the public API. The unused `schema_spec` dict on `AssetSchema` is also removed.
  *Migration:* stop importing them.

- **Logging changed.** The `bcp` command line and its output are logged at debug level through the Dagster logger. Only the password is masked now, wherever it appears in the command line, `bcp`'s output and error messages. `-U` is no longer masked. A very short password also masks the same characters elsewhere in those messages.
  *Migration:* none.

### Security

- Every schema, table and column name is bracket-quoted with `]` doubled (`[a]]b]`), as T-SQL `QUOTENAME` does (#53). Values such as partition keys and `INFORMATION_SCHEMA` lookups are bound parameters. Reads through connectorx, which takes no parameters, write keys as escaped literals.
- `bcp` runs without a shell, so a name or password holding `$(...)`, backticks or `;` reaches it as one literal argument.
- The password is replaced by `*****` in logged command lines, `bcp` output, error messages and read errors, in the forms a driver might echo it (URL-quoted, ODBC-escaped and `repr`-escaped).
- `bcp` only takes a SQL login's password on its command line, where other users of the machine can see it. The README's Security section describes `-T` and `-G` as alternatives.

### Added

- `dagster_mssql_bcp.bcp_core` exports `BCPConnectionConfig`, `BCPResource`, `execute_sql`, and the quoting and validation helpers `quote_identifier`, `quote_qualified`, `quote_string_literal`, `render_literal`, `validate_identifier` and `validate_uuid`.

### Fixes

- The `pandas`, `polars` and `all` extras now exist. Before, they were defined outside `[project.optional-dependencies]`, so `pip install "dagster-mssql-bcp[polars]"` installed no extras.
- With `add_load_datetime`, the loader checked `load_uuid_column_name` where it should have checked `load_datetime_column_name`.
- A `bcp` failure before the error file was written raised `FileNotFoundError` and hid the real error.
- Partition key checks used `assert`, which `python -O` skips. They are replaced by bound parameters.
- Column names with spaces broke `bcp`'s format file. They now load.
- Temporary files no longer use the table name in their paths, so any valid table name loads.
- `bcp ... format nul` no longer leaves a file named `nul` in the working directory on Linux.
- Reading a table's schema from the database maps a `VARBINARY(MAX)` length of `-1` to `"MAX"`, and orders columns by their position in the table.
- An empty asset schema now raises an error (#33).
- Docs and examples: `examples/time_partition.py` passed `partition=` to `@asset`, which Dagster rejects, and now passes `partitions_def=`. `docs/io_manager.md` used `user=` and left out the required `port`. The custom authentication example in `docs/dev.md` assigned to a frozen resource, and now overrides `yield_for_execution`.

### Development

- The project uses [uv](https://docs.astral.sh/uv/). `uv.lock` is committed, and dev dependencies are in `[dependency-groups] dev`.
- CI runs `uv run pytest` on Python 3.11 to 3.14 against SQL Server 2022 with real `bcp`, and `uv run ruff check` as a separate job. The publish workflow builds with `uv build`.
- The devcontainer installs the Microsoft tools for the Debian or Ubuntu release it runs on, and uses uv.
- Tests now cover hostile names (`my table`, `a]b`, `o'neil`, `semi;colon`, `ünï` and an injection payload) for schema, table and column, shell payloads in names and passwords, and password redaction.

## 0.1.5 and earlier

See the [GitHub releases](https://github.com/cody-scott/dagster-mssql-bcp/releases).

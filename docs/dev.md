# Development

## Getting started

The project uses [uv](https://docs.astral.sh/uv/) for dependencies, tests and builds. `uv.lock` is committed, so everyone, CI included, runs the same versions.

### Devcontainer

The easiest setup is the devcontainer in `.devcontainer/`. It starts a SQL Server 2022 container (`dagster_sql_server_bcp`) next to the dev container, then:

* `setup_drivers.sh` (on create) installs the Microsoft ODBC Driver 18 and `mssql-tools18` (`sqlcmd`, `bcp`) from Microsoft's apt repository.
* `post_start.sh` (on every start) waits for SQL Server, creates the `staging` and test databases, installs uv if it is missing and runs `uv sync --all-extras`.

The `TARGET_DB__*` variables are already set in `devcontainer.json`.

### Without the devcontainer

You need a SQL Server you can create databases on, the ODBC Driver 18 and `bcp` at `/opt/mssql-tools18/bin/bcp` (the path the tests use). On Debian or Ubuntu, `.devcontainer/setup_drivers.sh` installs both. Then:

```bash
uv sync --all-extras          # creates .venv with the library, both extras and the dev group
```

### Running tests

The tests load data into a live SQL Server with real `bcp`. They read the connection from these variables:

| Variable | Example |
| --- | --- |
| `TARGET_DB__HOST` | `localhost` |
| `TARGET_DB__PORT` | `1433` |
| `TARGET_DB__DATABASE` | `dagster_bcp_test` |
| `TARGET_DB__USERNAME` | `sa` |
| `TARGET_DB__PASSWORD` | `yourStrong_Password` |

`.devcontainer/setup_database.sh` waits for the server and creates `staging` and `$TARGET_DB__DATABASE`. With the variables exported:

```bash
bash .devcontainer/setup_database.sh
uv run pytest
uv run ruff check             # lint; CI runs this as a separate job
```

To try another Python version: `uv run --python 3.11 pytest`. CI runs 3.11, 3.12, 3.13 and 3.14.

### Building

```bash
uv build                      # writes the sdist and wheel to dist/
```

The IO manager is a wrapper around the generic BCP loader. This splits the logic from the IO out from the BCP loader itself. This allows for easier testing and development of the BCP loader, known as `BCPCore`.

## BCP Core

This is the core abstract base class that the IO manager uses. This is the class that should be inherited and implemented to create a new BCP loader.

implementing this class requires the following methods:

* `_reorder_columns`

    Should reorder the columns to match the order in the list passed in.

* `_add_meta_columns`

    Should add the metadata columns to the dataframe using the properties `row_hash_column_name`, `load_uuid_column_name` and `load_datetime_column_name`.

* `_process_datetime`

    Should process the datetime columns in the dataframe to the accepted format. Removing the `+Z` and replacing with `+00:00`. and `T` between the date and time.

* `_replace_values`
    
    Replace the values in the dataframe with the replacements in the `replacements` dictionary. This includes NULLS with empty spaces. and new lines and tabs with the properties `_new_line_character` and `_tab_character`.

* `_rename_columns`
    
    Rename the columns in the data with the the values from the `columns` dict. Keys being current, values being new.

* `_get_frame_columns`

    return a list of the columns in the data.

* `_filter_columns`

    Remove any columns that are not in the `columns` list.

* `_save_csv`

    Save the dataframe to a CSV file.

* `_add_identity_columns`

    Adds missing identity columns to the dataset if they are omitted on delivery

* `_add_replacement_flag_column`

    Adds a bit column to indicate if that row should take place in the replacement.
    This is used to update the tab and new line removal from a string

### BCP Resource

This should inherit from the BCPResource and the implement class of BCPCore

#### Custom authentication

Resources are frozen, so authentication that must run before each run (fetching a token, say) goes in a subclass of the resource that overrides `yield_for_execution`. It yields a copy of the resource with the settings it needs, and the IO manager uses that copy for the run.

```python
# example
import os
import tempfile
from contextlib import contextmanager

from dagster_mssql_bcp import PandasBCPIOManager, PandasBCPResource


class PandasResourceWithEntraToken(PandasBCPResource):
    @contextmanager
    def yield_for_execution(self, context):
        token = my_auth_function()
        # On Linux and macOS, bcp 17.8 and later reads a Microsoft Entra
        # access token from a file: -G, then -P with the file's path, and no
        # -U (leave `username` and `password` unset). The token never reaches
        # the command line, which other users of the machine can see. The
        # file must be UTF-16LE with no BOM; mkstemp makes it readable by
        # this user only.
        fd, token_file = tempfile.mkstemp()
        try:
            with os.fdopen(fd, 'wb') as f:
                f.write(token.encode('utf-16-le'))
            # Values are passed to bcp literally. The password (here the
            # token file's path) is replaced by ***** in logs and errors
            # wherever it appears, but no other value is, so never put a
            # secret in another argument.
            yield self.model_copy(
                update={'bcp_arguments': {**self.bcp_arguments, '-G': '', '-P': token_file}}
            )
        finally:
            os.remove(token_file)


io_manager = PandasBCPIOManager(
    resource=PandasResourceWithEntraToken(
        host='my_mssql_server',
        port='1433',
        database='my_database',
        # the SQLAlchemy connection that creates tables needs its own Entra
        # sign-in, through an `Authentication` value the ODBC driver supports
        query_props={'Authentication': 'ActiveDirectoryMsi'},
    )
)
```

`bcp` only gets the token. The SQLAlchemy connection, which creates the schemas and tables, signs in through `query_props`, so give it an `Authentication` value that the ODBC driver supports, such as `ActiveDirectoryMsi` for a managed identity.

Reads in `load_input` sign in differently. `PandasBCPIOManager` reads with pandas through the same ODBC driver, so the `Authentication` value applies there too. `PolarsBCPIOManager` reads through connectorx, which has its own SQL Server client and may not support Entra sign-in this way, so check reads before using this pattern with polars.

On Windows, bcp cannot read a token file. There, `-G` on its own signs in as the current Windows account, and `-G` with `-U` and `-P` signs in with an Entra password, which is then visible on the command line. See [Authenticate with Microsoft Entra ID in bcp](https://learn.microsoft.com/en-us/sql/tools/bcp/bcp-authentication).

## BCP IO Manager

The IO manager is a wrapper around the BCP core, and is the class used in the dagster pipeline. `BCPIOManagerCore` implements `load_input` and `handle_output`. A subclass for a dataframe library implements:

* `_read_from_database(sql, connection_string)`: run the select statement and return the data.
* `check_empty(obj)`: return `True` if the data is empty.

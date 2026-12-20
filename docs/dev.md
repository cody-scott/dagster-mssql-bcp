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

To try another Python version: `uv run --python 3.10 pytest`. CI runs 3.10, 3.11, 3.12 and 3.13.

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

## BCP IO Manager

The IO manager is a wrapper around the BCP core. This is the class that should be used in the dagster pipeline. This class should be inherited and the `bcp` method should be implemented. This method should return the data to be loaded.

implementing this class requires the following methods:

* `load_input`: Load the data from the input manager.
* `check_empty`: Check if the data is empty. return bool if empty

If you need to connect to something like azure for auth, this is a good place to override the `setup_for_execution` function to process your authentication logic before passing the arguments down to the `BCPCore` using the `query_props` and `bcp_arguments`.

```python
# example
import os
import tempfile

from dagster_mssql_bcp import PandasBCPIOManager

class PandasIOWithSomeOtherAuth(PandasBCPIOManager):
    def setup_for_execution(self):
        result = my_auth_function()
        # On Linux and macOS, bcp 17.8 and later reads a Microsoft Entra
        # access token from a file: -G, then -P with the file's path, and no
        # -U (leave `username` and `password` unset). The token never reaches
        # the command line, which other users of the machine can see. The
        # file must be UTF-16LE with no BOM; mkstemp makes it readable by
        # this user only.
        fd, token_file = tempfile.mkstemp()
        with os.fdopen(fd, 'wb') as f:
            f.write(result.token.encode('utf-16-le'))
        # Values are passed to bcp literally. The password (here the token
        # file's path) is replaced by ***** in logs and errors wherever it
        # appears, but no other value is, so never put a secret in another
        # argument.
        self.bcp_arguments = {
            '-G': '',
            '-P': token_file,
        }
        self.query_params = {
            'token': result.token
        }
        yield self
        os.remove(token_file)
```

On Windows, bcp cannot read a token file. There, `-G` on its own signs in as the current Windows account, and `-G` with `-U` and `-P` signs in with an Entra password, which is then visible on the command line. See [Authenticate with Microsoft Entra ID in bcp](https://learn.microsoft.com/en-us/sql/tools/bcp/bcp-authentication).
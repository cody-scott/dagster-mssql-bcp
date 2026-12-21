# dagster-mssql-bcp

![Unit tests](https://github.com/cody-scott/dagster-mssql-bcp/actions/workflows/python-test.yml/badge.svg)


ODBC is slow 🐢 bcp is fast! 🐰

This is a custom dagster IO manager for loading data into SQL Server using the `bcp` utility.

Upgrading from 0.1.x? 0.2.0 has breaking changes: see the [CHANGELOG](https://github.com/cody-scott/dagster-mssql-bcp/blob/main/CHANGELOG.md) for each one and what to change.

## What you need to run it

### Pypi

![PyPI](https://img.shields.io/pypi/v/dagster-mssql-bcp?label=latest%20stable&logo=pypi)

`pip install dagster-mssql-bcp`

Extras name the dataframe library you load from:

```bash
pip install "dagster-mssql-bcp[polars]"   # polars and connectorx
pip install "dagster-mssql-bcp[pandas]"   # pandas
pip install "dagster-mssql-bcp[all]"      # both
```

With uv: `uv add "dagster-mssql-bcp[polars]"`.

Requires Python 3.11 or newer.

### BCP Utility

The `bcp` utility must be installed on the machine that is running the dagster pipeline.

See [Microsoft's documentation](https://learn.microsoft.com/en-us/sql/tools/bcp-utility?view=sql-server-ver16&tabs=windows) for more information.

Ideally you should place this on your `PATH`, but you can specify in the IO configuration where it is located.

### ODBC Drivers

You need the ODBC drivers installed on the machine that is running the dagster pipeline.

See [Microsoft's documentation](https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server?view=sql-server-ver16) for more information.

### Permissions

The user running the dagster pipeline must have the necessary permissions to load data into the SQL Server database. 

* `CREATE SCHEMA`
* `CREATE/ALTER TABLES`

### Security

`bcp` is run directly, without a shell, and every value (table name, password, `bcp_arguments`) reaches it as one literal argument. The command line is logged at debug level with the password replaced by `*****`.

`bcp` only accepts a SQL login's password on its command line (`-P`). While a load runs, other users on the same machine can see the command line in the process list (`ps`, Task Manager), and that includes the password. Where you can, avoid sending a password:

* `-T` uses a trusted connection (Windows or Kerberos authentication): `bcp_arguments={"-T": ""}` with no `username` or `password`.
* `-G` uses Microsoft Entra ID authentication. Only some of its forms keep secrets off the command line:
    * `-G` on its own uses the identity you are signed in as (integrated authentication), with no secret.
    * On Linux and macOS, `-G` with `-P` set to the path of a file holding an Entra access token, and no `-U`, reads the token from that file (`bcp` 17.8 and later). See the example in [docs/dev.md](https://github.com/cody-scott/dagster-mssql-bcp/blob/main/docs/dev.md#custom-authentication).
    * `-G` with `-U` and `-P` signs in with an Entra password, and that password is on the command line like any other.

  See [Authenticate with Microsoft Entra ID in bcp](https://learn.microsoft.com/en-us/sql/tools/bcp/bcp-authentication).

If you must use a password, run Dagster on a machine that untrusted users cannot log in to.

## Basic Usage

## Polars

Polars processes as a `LazyFrame`. Either a `DataFrame` or `LazyFrame` can be provided as an output of your asset before its cast automatically to `lazy`

```python
from dagster import asset, Definitions
from dagster_mssql_bcp import PolarsBCPIOManager, PolarsBCPResource
import polars as pl

io_manager = PolarsBCPIOManager(
    resource=PolarsBCPResource(
        host="my_mssql_server",
        database="my_database",
        port='1433',
        username="username",
        password="password",
        query_props={
            "TrustServerCertificate": "yes",
        },
        # values reach bcp literally, with no shell: write {"-t": "\t"}, not {"-t": '"\t"'}
        bcp_arguments={"-u": "", "-b": "5000"},
        bcp_path="/opt/mssql-tools18/bin/bcp",
    )
)

@asset(
    metadata={
        "asset_schema": [
            {"name": "id", "type": "INT"},
        ],
        "schema": "my_schema",
    }
)
def my_polars_asset(context):
    return pl.DataFrame({"id": [1, 2, 3]})


@asset(
    metadata={
        "asset_schema": [
            {"name": "id", "type": "INT"},
        ],
        "schema": "my_schema",
    }
)
def my_polars_asset_lazy(context):
    return pl.LazyFrame({"id": [1, 2, 3]})

defs = Definitions(
    assets=[my_polars_asset, my_polars_asset_lazy],
    resources={
        "io_manager": io_manager,
    },
)

```

## Pandas

```python
from dagster import asset, Definitions
from dagster_mssql_bcp import PandasBCPIOManager, PandasBCPResource
import pandas as pd

io_manager = PandasBCPIOManager(
    resource=PandasBCPResource(
        host="my_mssql_server",
        database="my_database",
        port='1433',
        username="username",
        password="password",
        query_props={
            "TrustServerCertificate": "yes",
        },
        # values reach bcp literally, with no shell: write {"-t": "\t"}, not {"-t": '"\t"'}
        bcp_arguments={"-u": "", "-b": "5000"},
        bcp_path="/opt/mssql-tools18/bin/bcp",
    )
)


@asset(
    metadata={
        "asset_schema": [
            {"name": "id", "type": "INT"},
        ],
        "schema": "my_schema",
    }
)
def my_pandas_asset(context):
    return pd.DataFrame({"id": [1, 2, 3]})


defs = Definitions(
    assets=[my_pandas_asset],
    resources={
        "io_manager": io_manager,
    },
)

```

The `asset schema` defines your table structure and your asset returns your data to load.

## Docs

For more details see [assets doc](https://github.com/cody-scott/dagster-mssql-bcp/blob/main/docs/assets.md), [io manager doc](https://github.com/cody-scott/dagster-mssql-bcp/blob/main/docs/io_manager.md), and for how its implemented, the [dev doc](https://github.com/cody-scott/dagster-mssql-bcp/blob/main/docs/dev.md). Changes between releases are in the [CHANGELOG](https://github.com/cody-scott/dagster-mssql-bcp/blob/main/CHANGELOG.md).

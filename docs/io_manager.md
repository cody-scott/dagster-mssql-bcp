# IO Manager

The IO manager is a custom IO manager that loads data using BCP into MSSQL.

## Basic Usage

The io manager is used in conjunction with a `BCPResource`. The Resource is a configurable resource, allowing usage outside the io manager.

The BCPResource requires the following arguments:

* `host`: str -> The host of the MSSQL server.
* `port`: str -> The port of the MSSQL server, such as `'1433'`.
* `database`: str -> The database to load the data into.

You should also pass in the authentication requirements and other connection string and bcp properties you require to connect.

These are passed through the `query_props` dictionary and `bcp_arguments` dictionary. 

`query_props` are directly passed along to the pyodbc/sqlalchemy connection. 
[See the sqlalchemy docs for details](https://docs.sqlalchemy.org/en/20/core/engines.html#sqlalchemy.engine.URL.create)

`bcp_arguments` are passed along to the `bcp` command. [BCP doc link](https://learn.microsoft.com/en-us/sql/tools/bcp-utility?view=sql-server-ver16&tabs=windows#download-the-latest-version-of-the-bcp-utility)

The following example shows connecting using a username and password, trusting the server certificate and setting the path to the BCP tool, as its not on the path.

Once you have the resource implement you can call the IO manager with its property

```python
from dagster_mssql_bcp import PandasBCPIOManager, PandasBCPResource

io_manager = PandasBCPIOManager(
    resource=PandasBCPResource(
        host='my_mssql_server',
        port='1433',
        database='my_database',
        username='username',
        password='password',
        query_props={
                    "TrustServerCertificate": "yes",
        },
        bcp_arguments={
            '-u': '',
        },
        bcp_path="/opt/mssql-tools18/bin/bcp",
        staging_database=None
    )
)

{'io_manager': io_manager}
```

The IO manager supports all partition arguments from dagster. The partition column is given as `partition_expr`: a column name for a single partitions definition, or a dict of dimension name to column name for a `MultiPartitionsDefinition`.

`partition_expr` and `columns` (the optional list of columns that `load_input` reads) are column names, not SQL. They are quoted automatically, so names with spaces or other characters work as they are. SQL expressions such as `CAST(ts AS DATE)` are not supported: they are treated as a column with that exact name.

```python
metadata={
    "partition_expr": "event date",           # or {"date": "event date", "region": "region"}
    "columns": ["id", "event date"],
}
```

Partition keys are matched exactly. Static and dynamic partitions use `[column] = key`, so a key `a_b` only matches `a_b` and not `a-b`. Time windows use `[column] >= start AND [column] < end`, comparing the window's wall-clock times. The bounds are compared as datetimes, unless the asset schema declares the partition column as `VARCHAR` or `NVARCHAR`: then they are compared as `YYYY-MM-DD HH:MM:SS` strings, so a stored value that is not a valid datetime does not make the query fail. When writing, the keys are bound parameters. When reading, `load_input` goes through connectorx, which takes no parameters, so the keys are written into the query as escaped literals.

`load_input` reads with `pl.read_database_uri` (polars) or `pd.read_sql` (pandas), which are given a connection URI that contains the password. If the read fails, the error is raised again as the same exception type (for example SQLAlchemy's `OperationalError`, with its driver error in `orig`), with its traceback, and with the URI and the password replaced by `*****` in its message and attributes. It carries a note naming the table. If an error can't be copied, or its message would still contain the password after redaction, a `RuntimeError` naming the original type and holding its redacted message is raised instead. The password is replaced as written and in the forms a driver might echo it: URL-quoted (as SQLAlchemy, `quote` and `quote_plus` quote it, with upper- or lowercase escapes), with `}` doubled as in an ODBC `PWD={...}` value, and escaped as `repr` escapes it. The original exception is not chained, because its text may contain the URI.

## BCP Data Requirements

The BCP tool requires the data to be in a specific structure. This includes...

* Datetimes as `YYYY-MM-DD HH:MM:SS.SSS+00:00`. Example `2020-01-01 00:00:00.000+00:00`
    * UTC should **not** be `+Z`, as this will cause an error. Should be `+00:00`
* `NULLS` or `blanks` should be empty strings
* Numbers should be in the format `123456` not `123,456`
* No `tabs` or `new lines` in values. The IO manager replaces them with `__TAB__` and `__NEWLINE__` before loading, and an `UPDATE` after the load puts them back, so they arrive unchanged.

These are all handled by the IO manager automatically for you, but you can optionally disabled if you wish, such as if your data is already in the correct format.

* process_datetime: bool -> Flag to process the datetime columns. Default is `True`.
* process_replacements: bool -> Flag to process the replacements. Default is `True`.

These can also be added as arguments to the metadata dictionary in the asset function.

```python
metadata={
    'process_datetime': False,
    'process_replacements': False
}
```

## Arguments

### connection arguments

These include the host, port, database, username, password, driver and query_props. These are passed along to SQLAlchemy/pyodbc to connect to the MSSQL server. This is used to create the intial tables, schemas and connections.

* `host`: str -> The host of the MSSQL server.
* `port`: str -> The port of the MSSQL server.
* `database`: str -> The database to load the data into.
* `username`: str | None -> The username to connect to the MSSQL server. Leave it unset when you don't use a SQL login.
* `password`: str | None -> The password to connect to the MSSQL server. Leave it unset when you don't use a SQL login.
* `driver`: str -> The driver to use to connect to the MSSQL server. Default is `ODBC Driver 18 for SQL Server`.
* `query_props`: dict[str, Any] -> The properties to pass to the pyodbc/sqlalchemy connection.
* `staging_database`: str | None -> Optional staging database to ingest to. Will connect to db, but swap and insert to this as needed. Defaults to `database`.


### bcp arguments

The `bcp_arguments` dictionary is passed along to the `bcp` command. [BCP doc link](https://learn.microsoft.com/en-us/sql/tools/bcp-utility?view=sql-server-ver16&tabs=windows#download-the-latest-version-of-the-bcp-utility)

If your BCP tool is not on your `path`, then you can set the path to the BCP tool using the `bcp_path` argument.

* `bcp_arguments`: dict[str, str] -> The arguments to pass to the BCP command.
* `bcp_path`: str -> The path to the BCP tool. If not on the path, you must set this.

`bcp` is run without a shell, so each value in `bcp_arguments` is passed to it literally, exactly as written. Drop any shell quotes you used to put around values, or `bcp` receives the quotes as part of the value:

```python
bcp_arguments={"-u": "", "-b": "5000"}   # a flag with an empty value is passed on its own
bcp_arguments={"-t": "\t"}               # was {"-t": '"\t"'}
```

Your `bcp_arguments` are added after the ones the library sets (`-U`, `-P`, `-d`, `-S`, then the load's own options such as `-c`, `-t` and `-f`), and replace them when they use the same flag. `-U`, `-P`, `-d` and `-S` always take a value, so an empty one is passed to `bcp` as an empty argument, not as a bare flag.

The library writes tab-separated files and already sets `-t` to a tab, so the `-t` line above only shows how quoting changed. Setting `-t`, `-r`, `-c` or `-C` to anything else makes `bcp` read the file the library wrote in the wrong format.

The command line is logged at debug level with the password replaced by `*****`, both after `-P` and anywhere else it appears. The password is also replaced in `bcp`'s logged output and in error messages. See the Security section of the README for why a password on the command line is visible to other users of the machine, and for `-T` and `-G` as alternatives.


### meta column arguments

These are the arguments that are added to the data when loaded. These are used to track the data as it is loaded into the database. These are to help identify the loads and rows that are loaded from the job. Setting the `add_*` flags to `False` will disable the addition of these columns.

* `add_row_hash`: bool -> Flag to add a hash of the row to the data. Default is `True`.
* `add_load_uuid`: bool -> Flag to add a load UUID to the data. Default is `True`.
* `add_load_datetime`: bool -> Flag to add a load date to the data. Default is `True`.
* `add_identity_column`: bool -> Flag to add an identity column to the data. Default is `False`. Useful to then mark as a primary key

* `row_hash_column_name`: str -> The name of the column to store the row hash in. Default is `row_hash`.
* `load_uuid_column_name`: str -> The name of the column to store the load UUID in. Default is `load_uuid`.
* `load_datetime_column_name`: str -> The name of the column to store the load datetime in. Default is `load_datetime`.
* `identity_column_name`: str -> The name of the default identity column. Default is `id`.

```python
metadata={
    'add_row_hash': False,
    'add_load_uuid': False,
    'add_load_datetime': False,
    'add_identity_column': False,
}
```

## Additional Details

This is built around username/password. If you connect using other arguments (tokens, etc.) you should pass these through the `query_props` dictionary and the bcp arguments as needed.

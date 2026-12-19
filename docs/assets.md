# Assets

Loading data using BCP requires, at minimum, two items in addition to the IO manager resource.

1. Data to load from your `asset` function. If using pandas or polars this will be a dataframe.
2. An `Asset Schema` that describes the data you are loading.

## Asset Function

Create a standard dagster asset function like normal. The dataframe should be returned from the function.

The arguments for BCP should be added to `metadata` as a dictionary. The dictionary should have the following keys:

* `asset_schema`: List[Dict[str, Any]] -> The schema of the data you are loading. See below for more information.
* `table`: str | None -> The name of the table to load the data into. This is optional. If skipped then it will use the name of the asset function.
* `schema`: str | None -> The schema of the table to load the data into. This is optional. If skipped it will use the key_prefix of the asset function. If no key_prefix present, `dbo` will be used.

```python
# example
from dagster import asset
import pandas as pd

asset_schema = [
    {'name': 'first_column', 'type': 'INT'},
]

@asset(
    metadata={
        'asset_schema': asset_schema,
        'schema': 'my_schema'
    },
    key_prefix=['my','bcp']
)
def my_bcp_table():
    return pd.DataFrame({'first_column': [1, 2, 3]})

```

## Asset Schema

The `Asset Schema` is a non-empty list of dictionaries that describe the data you are loading. Each dictionary describes one column and may only use the keys below. An unknown key (for example a typo such as `precison`) raises a `ValueError`, as does an empty schema.

| Key | Type | Required | Default | Notes |
| --- | --- | --- | --- | --- |
| `name` | `str` | yes | | Name of the column in the data. |
| `alias` | `str` | no | `name` | Renames the column in SQL. |
| `type` | `str` | yes | | SQL type, case-insensitive. One of `VARCHAR`, `NVARCHAR`, `DATETIME2`, `DATETIME`, `DATETIMEOFFSET`, `DATE`, `TIME`, `BIT`, `BIGINT`, `INT`, `SMALLINT`, `FLOAT`, `NUMERIC`, `DECIMAL`, `MONEY`, `XML`, `BINARY`, `VARBINARY`, `GEOGRAPHY`, `GEOMETRY`. |
| `length` | `int` > 0, or `"MAX"` | no | `"MAX"` | Used by string and binary types, ignored otherwise. |
| `precision` | `int`, 1 to 38 | no | `18` | Used by `DECIMAL` and `NUMERIC`, ignored otherwise. |
| `scale` | `int`, 0 to `precision` | no | `0` | Used by `DECIMAL` and `NUMERIC`, ignored otherwise. |
| `srid` | `int` | no | `4326` | Spatial reference id for `GEOGRAPHY` and `GEOMETRY`. See [xml_and_geo.md](xml_and_geo.md). |
| `hash` | `bool` | no | `True` | If `False`, the column is left out of the row hash. |
| `identity` | `bool` | no | `False` | If `True`, the column is `IDENTITY(1,1)`. It may or may not appear in the data; if it does, it is ignored. Should be an integer type. |
| `pk` | `bool` | no | `False` | Accepted for compatibility; not used by the loader yet. |
| `datetime_format` | `str` | no | | Format of a string datetime column, used when processing. Newer polars versions raise an error when timezones are not specified or formatted. |

Values must have exactly these types: `"18"` is not a valid `precision`, and `1` is not a valid `hash`. Setting an optional key to `None` is the same as leaving it out, so its default applies.

`length`, `precision`, `scale` and `srid` are only checked for the types that use them. For any other type they are ignored, so `{'name': 'f', 'type': 'FLOAT', 'precision': 53}` is accepted and creates a plain `FLOAT` column.

### Column names

A name is rejected with a `ValueError` if it is empty, longer than 128 characters, or contains a control character (tab and newline included), NUL, a line or paragraph separator (U+2028, U+2029), or an invisible formatting character such as a bidi override (U+202E), zero-width space (U+200B) or byte order mark (U+FEFF). Zero-width joiner and non-joiner (U+200D, U+200C) are allowed, because emoji and some scripts need them. The same rule applies to the `database`, `staging_database` and `*_column_name` resource settings, which are checked when the resource is built.

Any other character is allowed: spaces, brackets, quotes, semicolons and non-ASCII letters all work, as in `my col`, `a]b`, `o'neil` or `ünï`. Every schema, table and column name is bracket-quoted in the generated SQL (`[a]]b]`, the way T-SQL `QUOTENAME` does it), so a name is only ever used as a name.

Column names must be unique ignoring case, after aliasing: `A` and `a` raise a `ValueError` before anything is created, because SQL Server's default collation treats them as the same column. This applies whatever the database's collation is. The meta columns are compared the same way, so an asset schema column `ROW_HASH` is used as the row hash column (with the default `row_hash_column_name`) and no second one is added. When a meta column is enabled and the asset schema already declares it, that column is left out of the row hash, whatever its `hash` setting, as its value changes on every load.

```python
# example

asset_schema = [
    {'name': 'column_a', 'type': 'INT'},
    {'name': 'column_b', 'type': 'NVARCHAR', 'length': 20},
    {'name': 'column_c', 'type': 'DECIMAL', 'precision': 18, 'scale': 3},
    {'name': 'MyColumn', 'alias': 'column_d', 'type': 'DATETIME2'},
    {'name': 'ident_col', 'alias': 'identity_column', 'type': 'INT', 'identity': True},
]

```

### About loading

Only the columns defined in your asset schema will be loaded.

This means:

1. If you have a column in your data that is not in the schema, it will not be loaded.
2. If you have a column in SQL that is not in the schema, it will not be loaded.
3. If a column in your schema stops being sent, the load fails.

This assumes that what you define is **at minimum** what is sent. 
You are saying *"I expect column X"* by defining an entry in the schema. If it no longer appears in the delivery, the load fails.

The input data and SQL tables can be be modified by adding new columns to either set. This sets a good boundary for schema migrations in the DB prior to schema migrations in the `asset schema`.

## Staging Database

the property `staging_database` allows you to define a different database then the target to load data to.
The loader will ingestion the bcp table into the staging db, then insert from the staging db into your final database table.
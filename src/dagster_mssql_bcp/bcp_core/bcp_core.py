from __future__ import annotations

import re
from abc import abstractmethod
from collections.abc import Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Annotated, Any, NoReturn
from uuid import uuid4

import pydantic
from dagster import (
    get_dagster_logger,
)
from pydantic import BeforeValidator, model_validator
from sqlalchemy import Connection

from .asset_schema import AssetSchema
from .bcp_runner import argv_passwords, redact_argv, redact_text, run_bcp
from .mssql_connection import connect_mssql, execute_sql
from .sql_safety import (
    quote_identifier,
    quote_qualified,
    quote_string_literal,
    validate_identifier,
    validate_uuid,
)

# column added to the staging table to flag rows that need the tab and
# newline replacements reversed
_REPLACEMENTS_FLAG_COLUMN = "should_process_replacements"


def _convert_query_props_to_string(query_props):
    """This maps boolean properties to the yes or no values
    Because of the underlying YAML in dagster launch pad it converts yes/no to boolean.
    For the defined properties, this maps it back to the proper Yes/No.

    https://learn.microsoft.com/en-us/sql/relational-databases/native-client/applications/using-connection-string-keywords-with-sql-server-native-client?view=sql-server-ver15
    """
    if query_props is None:
        return {}

    mappings = {"multisubnetfailover": {True: "Yes", False: "No"}}
    for _ in query_props:
        prop_value = query_props[_]
        if _.lower() in mappings:
            prop_value = mappings[_.lower()].get(prop_value)
        elif isinstance(prop_value, bool):
            prop_value = "yes" if prop_value else "no"

        query_props[_] = str(prop_value)

    return query_props


class BCPConnectionConfig(pydantic.BaseModel):
    host: str
    port: str
    database: str
    username: str | None = None
    password: str | None = None

    query_props: Annotated[
        dict[str, Any], BeforeValidator(_convert_query_props_to_string)
    ] = {}

    bcp_arguments: dict[str, str] = {}
    bcp_path: str = "bcp"

    driver: str = "ODBC Driver 18 for SQL Server"

    process_datetime: bool = True
    process_replacements: bool = True

    add_row_hash: bool = True
    add_load_datetime: bool = True
    add_load_uuid: bool = True
    add_identity_column: bool = False

    row_hash_column_name: str = "row_hash"
    load_uuid_column_name: str = "load_uuid"
    load_datetime_column_name: str = "load_datetime"
    identity_column_name: str = "id"

    _new_line_character: str = "__NEWLINE__"
    _tab_character: str = "__TAB__"

    staging_database: str = ""

    @model_validator(mode="before")
    @classmethod
    def set_staging_database(cls, data: Any):
        # "" is the field default, so treat it as unset too
        if not data.get('staging_database'):
            data['staging_database'] = data.get('database')
        
        new_bcp = {}
        c_bcp = data.get('bcp_arguments', {})
        for _ in c_bcp:
            if isinstance(c_bcp[_], int):
                new_bcp[_] = str(c_bcp[_])
            else:
                new_bcp[_] = c_bcp[_]
            
        data['bcp_arguments'] = new_bcp
        return data

    @model_validator(mode="after")
    def validate_identifiers(self):
        """Reject database and column names that SQL Server cannot use.

        This does not make the names safe to paste into SQL on its own: they
        must still be quoted with ``quote_identifier`` where they are used.
        """
        validate_identifier(self.database, "database")
        validate_identifier(self.staging_database, "staging_database")
        validate_identifier(self.row_hash_column_name, "row_hash_column_name")
        validate_identifier(self.load_uuid_column_name, "load_uuid_column_name")
        validate_identifier(
            self.load_datetime_column_name, "load_datetime_column_name"
        )
        validate_identifier(self.identity_column_name, "identity_column_name")
        return self

    @property
    def config(self):
        return {
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "username": self.username,
            "password": self.password,
            "add_row_hash": self.add_row_hash,
            "add_load_datetime": self.add_load_datetime,
            "add_load_uuid": self.add_load_uuid,
            "driver": self.driver,
            "query_props": self.query_props,
            "bcp_arguments": self.bcp_arguments,
            "bcp_path": self.bcp_path,
            "process_datetime": self.process_datetime,
            "process_replacements": self.process_replacements,
            "row_hash_column_name": self.row_hash_column_name,
            "load_uuid_column_name": self.load_uuid_column_name,
            "load_datetime_column_name": self.load_datetime_column_name,
        }

    @property
    def connection_config(self):
        """
        Generates a dictionary containing the configuration parameters for a database connection.
        Returns:
            dict: A dictionary with the following keys:
                - drivername (str): The name of the database driver.
                - username (str): The username for the database connection.
                - password (str): The password for the database connection.
                - host (str): The hostname of the database server.
                - port (int): The port number of the database server.
                - database (str): The name of the database.
                - query (dict): Additional query parameters, including the driver and any other properties.
        """

        return {
            "drivername": "mssql+pyodbc",
            "username": self.username,
            "password": self.password,
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "query": {
                "driver": self.driver,
            }
            | self.query_props,
        }


class BCPCore:
    config: BCPConnectionConfig

    def __init__(self, config: BCPConnectionConfig) -> None:
        self.config = config

    def load_bcp(
        self,
        data,
        schema: str,
        table: str,
        asset_schema: list[dict] | AssetSchema | None = None,
        add_row_hash: bool | None = None,
        add_load_datetime: bool | None = None,
        add_load_uuid: bool | None = None,
        add_identity_column: bool | None = None,
        uuid: str | None = None,
        process_datetime: bool | None = None,
        process_replacements: bool | None = None,
    ):
        """
        Load data into a SQL table using Bulk Copy Program (BCP) with optional metadata and processing.
        Args:
            data: The data to be loaded, typically a DataFrame.
            schema (str): The schema name where the table resides.
            table (str): The table name where data will be loaded.
            asset_schema (list[dict] | AssetSchema | None, optional): Schema definition for the asset. Defaults to None.
            add_row_hash (bool, optional): Whether to add a row hash column. Defaults to True.
            add_load_datetime (bool, optional): Whether to add a load timestamp column. Defaults to True.
            add_load_uuid (bool, optional): Whether to add a load UUID column. Defaults to True.
            uuid (str | None, optional): Value stored in the load UUID column for this load. Any string is accepted and stored unchanged. If None, a new UUID will be generated. Defaults to None.
            process_datetime (bool | None, optional): Whether to process datetime columns. Defaults to None.
            process_replacements (bool | None, optional): Whether to process value replacements. Defaults to None.
        Returns:
            dict: A dictionary containing the UUID of the load, the row count of the new data, and any schema deltas.
        """
        if process_datetime is None:
            process_datetime = self.config.process_datetime
        if process_replacements is None:
            process_replacements = self.config.process_replacements

        if add_row_hash is None:
            add_row_hash = self.config.add_row_hash
        if add_load_datetime is None:
            add_load_datetime = self.config.add_load_datetime
        if add_load_uuid is None:
            add_load_uuid = self.config.add_load_uuid
        if add_identity_column is None:
            add_identity_column = self.config.add_identity_column

        # validate every name before anything touches the database
        validate_identifier(schema, "schema")
        validate_identifier(table, "table")
        if uuid is None:
            uuid = str(uuid4())
        if not isinstance(uuid, str):
            raise ValueError(f"Invalid uuid {uuid!r}: must be a string")  # noqa: TRY004
        # the caller's value is stored as given; only the staging table name
        # needs a safe suffix, so use a canonical UUID there
        try:
            staging_suffix = validate_uuid(uuid)
        except ValueError:
            staging_suffix = str(uuid4())
        uuid_table = staging_suffix.replace("-", "_")
        staging_table = validate_identifier(
            f"{table}_staging_{uuid_table}", "staging table"
        )

        asset_schema = self._parse_asset_schema(schema, table, asset_schema)

        if add_identity_column:
            asset_schema.add_column(
                {
                    "name": self.config.identity_column_name,
                    "type": "BIGINT",
                    "identity": True,
                }
            )

        get_dagster_logger().debug("renaming columns")
        data = self._rename_columns(data, asset_schema.get_rename_dict())

        self._add_meta_to_asset_schema(
            asset_schema, add_row_hash, add_load_datetime, add_load_uuid
        )

        with connect_mssql(self.config.connection_config) as connection:
            data, schema_deltas = self._pre_bcp_stage(
                connection=connection,
                data=data,
                schema=schema,
                table=table,
                asset_schema=asset_schema,
                add_row_hash=add_row_hash,
                add_load_datetime=add_load_datetime,
                add_load_uuid=add_load_uuid,
                uuid=uuid,
                process_datetime=process_datetime,
                process_replacements=process_replacements,
                staging_table=staging_table,
            )

        self._bcp_stage(data, schema, staging_table)

        with connect_mssql(self.config.connection_config) as connection:
            new_line_count = self._post_bcp_stage(
                connection,
                data,
                schema,
                table,
                staging_table,
                asset_schema,
                add_row_hash,
                process_replacements,
            )

        return {
            "uuid": uuid,
            "schema_table_name": f"{schema}.{table}",
            "row_count": new_line_count,
            "schema_deltas": schema_deltas,
        }

    def _pre_bcp_stage(
        self,
        connection,
        data,
        schema,
        table,
        asset_schema,
        add_row_hash,
        add_load_datetime,
        add_load_uuid,
        uuid,
        process_datetime,
        process_replacements,
        staging_table,
    ):
        get_dagster_logger().info("preprocessing stage")

        get_dagster_logger().debug("running prehook")
        data = self._pre_processing_start_hook(data)
        self._create_target_tables(
            schema, table, asset_schema, staging_table, connection
        )
        data, schema_deltas = self._standarize_input_data(
            connection,
            data,
            schema,
            table,
            asset_schema,
            add_row_hash,
            add_load_datetime,
            add_load_uuid,
            uuid,
            process_datetime,
            process_replacements,
        )
        data = self._pre_processing_complete_hook(data)

        return data, schema_deltas

    def _standarize_input_data(
        self,
        connection: Connection,
        data,
        schema: str,
        table: str,
        asset_schema: AssetSchema,
        add_row_hash: bool,
        add_load_datetime: bool,
        add_load_uuid: bool,
        uuid: str,
        process_datetime: bool,
        process_replacements: bool,
    ):
        """
        This step is responsible for preparing the data for the BCP stage.
        This includes renaming and reformating columns, adding metadata columns, and validating the schema.
        """
        get_dagster_logger().debug("Standarizing input frame for bcp")

        get_dagster_logger().debug("Adding meta columns to frame")
        data = self._add_meta_columns(
            data,
            uuid_value=uuid,
            add_hash=add_row_hash,
            add_datetime=add_load_datetime,
            add_uuid=add_load_uuid,
            column_names=self._meta_column_names(asset_schema),
        )

        get_dagster_logger().debug("Adding identity columns to frame")
        data = self._add_identity_columns(data=data, asset_schema=asset_schema)

        sql_structure = self._get_sql_columns(
            connection, self.config.database, schema, table
        )
        frame_columns = self._get_frame_columns(data)

        schema_deltas = {}
        if sql_structure is not None:
            get_dagster_logger().debug("Validating schemas")
            schema_deltas = self._validate_columns(
                frame_columns, asset_schema.get_columns(), sql_structure
            )

        get_dagster_logger().debug(
            "Dropping undefined columns in asset schema from frame"
        )
        data = self._filter_columns(data, asset_schema.get_columns(True))

        get_dagster_logger().debug("Re-ordering columns to match SQL table")
        data = self._reorder_columns(data, asset_schema.get_columns(True))

        data = self._add_replacement_flag_column(data)
        if process_replacements:
            get_dagster_logger().debug("Replacing column values")
            data = self._replace_values(data, asset_schema)
        if process_datetime:
            get_dagster_logger().debug("Processing date and time columns")
            data = self._process_datetime(data, asset_schema)

        return data, schema_deltas

    def _bcp_stage(self, data, schema, staging_table):
        get_dagster_logger().debug("bcp stage")
        with TemporaryDirectory() as temp_dir:
            temp_dir = Path(temp_dir)
            # fixed file names: the temporary directory is already unique, and
            # table names may hold characters that are not valid in paths
            format_file = temp_dir / "format_file.fmt"
            error_file = temp_dir / "error_file.err"
            get_dagster_logger().info("saving data to csv")
            csv_file = self._save_csv(data, temp_dir, "data.csv")

            self._generate_format_file(schema, staging_table, format_file)
            self._insert_with_bcp(
                schema,
                staging_table,
                csv_file,
                format_file,
                error_file,
            )

    def _post_bcp_stage(
        self,
        connection: Connection,
        data,
        schema,
        table,
        staging_table,
        asset_schema,
        add_row_hash,
        process_replacements,
    ):
        get_dagster_logger().debug("post-bcp stage")
        # Validate loads (counts of tables match)
        new_line_count = self._validate_bcp_load(
            connection, schema, staging_table, None
        )

        if process_replacements:
            self._replace_temporary_tab_newline(
                connection, schema, staging_table, asset_schema
            )

        if add_row_hash:
            self._calculate_row_hash(
                connection,
                schema,
                staging_table,
                asset_schema.get_hash_columns(),
                self._meta_column_names(asset_schema)["hash"],
            )

        self._insert_and_drop_bcp_table(
            connection, schema, table, staging_table, asset_schema
        )

        return new_line_count

    def _pre_processing_complete_hook(self, dataframe):
        return dataframe

    def _pre_processing_start_hook(self, dataframe):
        return dataframe

    def _parse_asset_schema(
        self, schema, table, asset_schema
    ):
        """
        Parses and returns the asset schema for a given table.
        If `asset_schema` is None, it retrieves the schema from the database
        using the provided `schema` and `table` names, excluding specific columns.

        If `asset_schema` is a list, it converts it to an `AssetSchema` object.
        Args:
            schema (str): The schema name of the table.
            table (str): The table name.
            asset_schema (None or list): The asset schema to be parsed. If None,
                         the schema is retrieved from the database.
                         If a list, it is converted to an `AssetSchema` object.
        Returns:
            AssetSchema: The parsed asset schema.
        """
        if asset_schema is None:
            with connect_mssql(self.config.connection_config) as connection:
                asset_schema = AssetSchema.get_asset_schema_from_db(
                    connection=connection,
                    schema=schema,
                    table=table,
                    exclude_columns=[
                        self.config.row_hash_column_name,
                        self.config.load_uuid_column_name,
                        self.config.load_datetime_column_name,
                    ],
                )
        elif isinstance(asset_schema, list):
            asset_schema = AssetSchema(asset_schema)
        elif isinstance(asset_schema, AssetSchema):
            pass
        else:
            asset_schema = None

        if asset_schema is None:
            raise ValueError("No data table provided in metadata")

        return asset_schema

    # region pre load
    def _meta_column_names(
        self, asset_schema: AssetSchema | None = None
    ) -> dict[str, str]:
        """Names of the meta columns, keyed ``hash``, ``uuid`` and ``datetime``.

        A meta column already in ``asset_schema`` under another case (an
        asset schema column ``ROW_HASH`` for ``row_hash_column_name``
        ``row_hash``) is named as the asset schema spells it, because frame
        column names are case sensitive.
        """
        names = {
            "hash": self.config.row_hash_column_name,
            "uuid": self.config.load_uuid_column_name,
            "datetime": self.config.load_datetime_column_name,
        }
        if asset_schema is None:
            return names
        by_casefold = {_.casefold(): _ for _ in asset_schema.get_columns()}
        return {
            key: by_casefold.get(name.casefold(), name) for key, name in names.items()
        }

    def _add_meta_to_asset_schema(
        self,
        asset_schema,
        add_row_hash,
        add_load_datetime,
        add_load_uuid,
    ) -> AssetSchema:
        """
        Adds metadata columns to the asset schema if specified.
        This method adds columns for row hash, load timestamp, and load UUID to the given
        asset schema based on the provided flags. The columns are only added if they are
        not already present in the asset schema.
        Args:
            asset_schema (AssetSchema): The schema to which metadata columns will be added.
            add_row_hash (bool): Flag indicating whether to add the row hash column.
            add_load_datetime (bool): Flag indicating whether to add the load timestamp column.
            add_load_uuid (bool): Flag indicating whether to add the load UUID column.
        Returns:
            AssetSchema: The updated asset schema with the added metadata columns.
        """
        get_dagster_logger().debug("adding meta to asset schema")

        # compared ignoring case, as SQL Server's default collation does: an
        # asset schema column ROW_HASH is the row hash column
        schema_columns = {_.casefold() for _ in asset_schema.get_columns()}

        def missing(name: str) -> bool:
            return name.casefold() not in schema_columns

        meta_columns = [
            (add_row_hash, self.config.row_hash_column_name, "NVARCHAR", 200),
            (add_load_uuid, self.config.load_uuid_column_name, "NVARCHAR", 200),
            (add_load_datetime, self.config.load_datetime_column_name, "DATETIME2", None),
        ]
        for add, name, sql_type, length in meta_columns:
            if not add:
                continue
            if missing(name):
                column = {"name": name, "type": sql_type, "hash": False}
                if length is not None:
                    column["length"] = length
                asset_schema.add_column(column)
            else:
                # the asset schema's own column is the meta column: its value
                # changes on every load, so it must never be part of the hash
                asset_schema.exclude_from_hash(name)
        return asset_schema

    def _create_target_tables(
        self, schema, table, asset_schema: AssetSchema, staging_table, connection
    ):
        self._create_schema(connection, self.config.staging_database, schema)
        self._create_schema(connection, self.config.database, schema)

        # staging
        get_dagster_logger().debug(
            f"Dropping existing staging table {schema}.{staging_table}"
        )
        staging_name = quote_qualified(
            (self.config.staging_database, "staging_database"),
            (schema, "schema"),
            (staging_table, "staging table"),
        )
        execute_sql(connection, f"DROP TABLE IF EXISTS {staging_name}")

        # problem is this is creating a table with identity but we have filtered out the identity column
        self._create_table(
            connection,
            self.config.staging_database,
            schema,
            staging_table,
            asset_schema.get_sql_columns(True)
            + [f"{quote_identifier(_REPLACEMENTS_FLAG_COLUMN)} BIT"],
        )
        # target db
        self._create_table(
            connection,
            self.config.database,
            schema,
            table,
            asset_schema.get_sql_columns(),
        )

    @abstractmethod
    def _reorder_columns(
        self,
        data,
        column_list: list[str],
    ):
        """
        Reorders the columns of the given data according to the specified column list.
        Args:
            data: The data whose columns need to be reordered. The type of data can vary
                  (e.g., DataFrame, list of dictionaries, etc.), depending on the implementation.
            column_list (list[str]): A list of column names in the desired order.
        """
        raise NotImplementedError

    @abstractmethod
    def _add_meta_columns(
        self,
        data,
        uuid_value: str,
        add_hash: bool = True,
        add_uuid: bool = True,
        add_datetime: bool = True,
        column_names: dict[str, str] | None = None,
    ):
        """
        Adds metadata columns to the given data.
        This function should add the column to each row of the data.

        ie:
            pandas/polars = new column
            jsonl = new key value pair
        Args:
            data: The data to which metadata columns will be added.
            uuid_value (str): The UUID value to be added to the data.
            add_hash (bool): If True, a hash column will be added to the data. Default is True.
            add_uuid (bool): If True, a UUID column will be added to the data. Default is True.
            add_datetime (bool): If True, a datetime column will be added to the data. Default is True.
            column_names (dict[str, str] | None): The meta column names, keyed
                ``hash``, ``uuid`` and ``datetime``, as ``_meta_column_names``
                returns them. Defaults to the configured names.
        """
        raise NotImplementedError

    @abstractmethod
    def _process_datetime(self, data, asset_schema: AssetSchema):
        """
        Processes datetime data according to the provided asset schema.
        BCP expects the datetime data to be in a specific format, so this method should
        convert the datetime data to the correct format.

        Example format: 2024-12-31 23:59:59.9999999+00:00
        Args:
            data: The datetime data to be processed.
            asset_schema (AssetSchema): The schema defining the structure of the asset.
        """
        raise NotImplementedError

    @abstractmethod
    def _replace_values(self, data, asset_schema: AssetSchema):
        """
        Replace values in the given data according to the provided asset schema.

        This method should replace values in the data to ensure they are compatible with BCP.
        You must replace tab characters with {_tab_character}, newline characters with {_new_line_character}.

        None/Nulls should be replaced with an empty string.
        True/False should be replaced with 1/0.

        Numeric columns that are stored as strings should have commas removed.

        Args:
            data: The data in which values need to be replaced.
            asset_schema (AssetSchema): The schema that defines how values should be replaced.
        """

        raise NotImplementedError

    @abstractmethod
    def _rename_columns(self, data, columns: dict):
        """
        Renames columns in the given DataFrame according to the provided mapping.
        Args:
            data: The data whose columns are to be renamed.
            columns (dict): A dictionary where keys are current column names and values are the new column names.
        """
        raise NotImplementedError

    def _validate_columns(
        self,
        data_columns: list[str],
        asset_schema_columns: list[str],
        sql_columns: list[str] | None = None,
    ) -> dict:
        """
        Validates the columns of a DataFrame against a schema and optionally against SQL columns.
        This method will fail if data is no longer delivered in the new delivery which was defined in the schema.

        Args:
            data_columns (list[str]): List of column names in the data.
            asset_schema_columns (list[str]): List of column names in the schema.
            sql_columns (list[str] | None, optional): List of column names in the SQL table. Defaults to None.
        Returns:
            dict: A dictionary containing the differences between the columns in the data, asset schema, and SQL table.
        Raises:
            ValueError: If there are columns in the asset schema that are not present in the data.
        """
        results = {}

        if sql_columns is not None:
            sql_columns = [column for column in sql_columns]
            results["Columns in SQL that are not in DataFrame"] = (
                self.__get_item_in_first_set_not_in_second_set(
                    sql_columns, data_columns
                )
            )
            results["Columns in SQL that are not in Schema"] = (
                self.__get_item_in_first_set_not_in_second_set(
                    sql_columns, asset_schema_columns
                )
            )
            results["Columns in DataFrame that are not in SQL"] = (
                self.__get_item_in_first_set_not_in_second_set(
                    data_columns,
                    sql_columns,
                )
            )
            results["Columns in Schema that are not in SQL"] = (
                self.__get_item_in_first_set_not_in_second_set(
                    asset_schema_columns, sql_columns
                )
            )

        results["Columns in DataFrame that are not in Schema"] = (
            self.__get_item_in_first_set_not_in_second_set(
                data_columns,
                asset_schema_columns,
            )
        )
        results["Columns in Schema that are not in DataFrame"] = (
            self.__get_item_in_first_set_not_in_second_set(
                asset_schema_columns, data_columns
            )
        )

        # this fails if you said a column should be there, but it no longer appears in the dataframe
        # aka reverse evolution where a column is removed.
        if len(results.get("Columns in Schema that are not in DataFrame", [])) != 0:
            error_message = []
            for key, values in results.items():
                if len(values) > 0:
                    error_lines = "\n".join(values)
                    error_message.append(f"{key}:\n{error_lines}")

            raise ValueError("\n\n".join(error_message))

        return {_: results[_] for _ in results if len(results[_]) != 0}

    def __get_item_in_first_set_not_in_second_set(
        self, first_set: list, second_set: list
    ):
        """
        Returns a list of items that are present in the first set but not in the second set.
        Args:
            first_set (list): The first list of items.
            second_set (list): The second list of items.
        Returns:
            list: A list containing items that are in the first set but not in the second set.
        """
        return [item for item in first_set if item not in second_set]

    def _create_schema(self, connection: Connection, database: str, schema: str):
        """
        Creates a schema in the database if it does not already exist.
        Args:
            connection (Connection): The database connection object.
            schema (str): The name of the schema to be created.
        """
        self._set_database(connection, database)

        get_dagster_logger().debug("Create schema if not existing")
        # CREATE SCHEMA must be alone in its batch, hence EXEC; the statement
        # is passed to EXEC as a string literal with ' doubled
        create_sql = f"CREATE SCHEMA {quote_identifier(schema, 'schema')}"
        sql = f"""
        IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = ?)
        BEGIN
            EXEC({quote_string_literal(create_sql)})
        END
        """
        execute_sql(connection, sql, (schema,))

    def _create_table(
        self,
        connection: Connection,
        database: str,
        schema: str,
        table: str,
        columns: list[str],
    ):
        """
        Creates a table in the specified schema if it does not already exist.
        Args:
            connection (Connection): The database connection object.
            schema (str): The schema in which to create the table.
            table (str): The name of the table to create.
            columns (list[str]): a list of strings containing the SQL type and constraints. NVARCHAR(10), BIGINT, DECIMAL(18,2).
        Returns:
            None
        """
        get_dagster_logger().debug(f"Creating table {schema}.{table}...")
        column_list = columns

        column_list_str = ",\n".join(column_list)
        database_name = quote_identifier(database, "database")
        table_name = quote_qualified(
            (database, "database"), (schema, "schema"), (table, "table")
        )
        sql = f"""
        IF NOT EXISTS (SELECT * FROM {database_name}.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?)
        BEGIN
        CREATE TABLE {table_name} (
            {column_list_str}
        )
        END
        """
        execute_sql(connection, sql, (schema, table))

    def _get_sql_columns(
        self, connection: Connection, database: str, schema: str, table: str
    ) -> list[str] | None:
        """
        Retrieves the column names of a specified table within a given schema from the database.
        Primary reason is BCP returns as the structure of the table.
        This is an easy way of getting back its representation at the cost of a call to SQL.
        Args:
            connection (Connection): The database connection object.
            schema (str): The schema name where the table resides.
            table (str): The name of the table whose columns are to be retrieved.
        Returns:
            list[str] | None: A list of column names if the table exists and has columns,
                              otherwise None if the table has no columns.
        """
        database_name = quote_identifier(database, "database")
        sql = f"""
        SELECT COLUMN_NAME FROM {database_name}.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
        ORDER BY ORDINAL_POSITION
        """
        result = [row[0] for row in execute_sql(connection, sql, (schema, table))]
        result = None if len(result) == 0 else result
        return result

    @abstractmethod
    def _add_identity_columns(self, data, asset_schema: AssetSchema):
        """
        Adds missing identity columns to the given data.
        This method should add identity columns to the data where they are missing.
        Args:
            data: The data to which identity columns will be added.
            asset_schema (AssetSchema): The schema that defines the identity columns.
        """
        raise NotImplementedError

    @abstractmethod
    def _get_frame_columns(self, data) -> list[str]:
        """
        Extracts and returns the column names from the given data.
        Args:
            data: The data from which to extract column names.
        Returns:
            list[str]: A list of column names.
        """
        raise NotImplementedError

    @abstractmethod
    def _filter_columns(self, data, columns: list[str]):
        """
        Filters the given data based on the specified columns.
        This should return the data with only the columns specified in the `columns` list.
        Args:
            data: The data to be filtered.
            columns (list[str]): A list of column names to filter the data by.
        """
        raise NotImplementedError

    @abstractmethod
    def _save_csv(self, data, path: Path, file_name: str):
        """
        Save the given data to a CSV file at the specified path.
        Args:
            data: The data to be saved to the CSV file.
            path (Path): The directory path where the CSV file will be saved.
            file_name (str): The name of the CSV file to be saved.
        """
        raise NotImplementedError

    def _parse_bcp_args(self, additional_args: Mapping[str, object]) -> list[str]:
        """Build the bcp options as a list of literal argv items.

        The order is ``-U``, ``-P``, ``-d``, ``-S host,port``, then
        ``additional_args``, then the configured ``bcp_arguments``. A later
        value for the same flag replaces the earlier one in place. A flag with
        an empty value (such as ``-u`` or ``-c``) becomes a bare flag, except
        the login and connection flags (``-U``, ``-P``, ``-d``, ``-S``): they
        always take a value, so an empty one is passed as an empty argument
        rather than letting bcp read the next flag as their value.

        No value is quoted: the list is run without a shell, so each value
        reaches bcp exactly as given.
        """
        bcp_args: dict[str, object] = {}
        if self.config.username is not None:
            bcp_args["-U"] = self.config.username
        if self.config.password is not None:
            bcp_args["-P"] = self.config.password

        bcp_args["-d"] = self.config.staging_database
        bcp_args["-S"] = f"{self.config.host},{self.config.port}"

        bcp_args = bcp_args | additional_args
        bcp_args = bcp_args | self.config.bcp_arguments

        argv: list[str] = []
        for flag, value in bcp_args.items():
            argv.append(flag)
            value = self._bcp_value(value)
            if value != "" or flag in self._BCP_FLAGS_WITH_VALUE:
                argv.append(value)
        return argv

    _BCP_FLAGS_WITH_VALUE = frozenset({"-U", "-P", "-d", "-S"})

    @staticmethod
    def _bcp_value(value: object) -> str:
        """A ``bcp_arguments`` value as the literal argv item: ``None`` is
        empty, anything else its ``str``."""
        return "" if value is None else str(value)

    # character format, UTF-8, tab-separated fields, newline-terminated rows:
    # how _save_csv writes the file and the format file describes it
    _BCP_CHARACTER_FORMAT_ARGS: Mapping[str, str] = MappingProxyType(
        {"-c": "", "-C": "65001", "-t": "\t", "-r": "\n"}
    )

    def _bcp_secrets(self) -> list[str]:
        """Every password that can reach bcp's command line.

        The configured password, a ``-P`` override in ``bcp_arguments``, and
        a password attached to the flag there (``{"-Psecret": ""}``).
        """
        secrets = [self.config.password or ""]
        # each flag on its own, so a value of "-P" (a username, say) is never
        # read as the flag for the next item
        for flag, value in self.config.bcp_arguments.items():
            secrets.extend(argv_passwords([flag, self._bcp_value(value)]))
        return [secret for secret in secrets if secret]

    def _bcp_argv(
        self,
        schema: str,
        table: str,
        direction: str,
        data_file: str,
        options: Mapping[str, str],
    ) -> list[str]:
        """The full bcp command: ``bcp [schema].[table] direction data_file``
        followed by the login, connection and character format options, then
        ``options``."""
        return [
            self.config.bcp_path,
            quote_qualified((schema, "schema"), (table, "table")),
            direction,
            data_file,
            *self._parse_bcp_args(self._BCP_CHARACTER_FORMAT_ARGS | options),
        ]

    def _run_bcp(self, argv: list[str], cwd: Path) -> tuple[str, int]:
        """Run bcp from ``argv`` with no shell, in the directory ``cwd``.

        ``cwd`` is the load's temporary directory, so files bcp writes there
        (``nul`` on Linux) are removed with it. The command line is logged at
        debug level with the password replaced by ``*****``.
        """
        logger = get_dagster_logger()
        secrets = self._bcp_secrets()
        logger.debug(f"Running command: {redact_argv(argv, secrets)}")
        return run_bcp(argv, logger, cwd=cwd, secrets=secrets)

    # bcp can exit 0 and still report a failure: this marks the lines that do
    _BCP_ERROR_MARKER = "Error"

    @classmethod
    def _bcp_output_errors(cls, output: str) -> str:
        """The lines of bcp's output that report an error."""
        return "\n".join(
            line.strip()
            for line in output.splitlines()
            if cls._BCP_ERROR_MARKER in line
        )

    def _generate_format_file(self, schema: str, table: str, format_file_path: Path):
        """
        Generates a BCP format file for the specified schema and table.
        Args:
            schema (str): The schema name of the table.
            table (str): The table name for which the format file is generated.
            format_file_path (Path): The file path where the format file will be saved.
        Raises:
            RuntimeError: If the BCP command returns a non-zero exit code.
        """

        get_dagster_logger().debug("Generating BCP format file")
        argv = self._bcp_argv(
            schema, table, "format", "nul", {"-f": str(format_file_path)}
        )
        output, exit_code = self._run_bcp(argv, format_file_path.parent)
        if exit_code != 0:
            self._raise_bcp_failure(
                "bcp format file generation", argv, output, exit_code
            )

        self._replace_format_file_column_names(format_file_path)

    # one column line of a non-XML format file: host field order, data type,
    # prefix length, data length, "terminator", server column order, server
    # column name, collation. The name is written unquoted, so it may hold
    # spaces; the collation never does.
    _FORMAT_FILE_COLUMN = re.compile(
        r'^(?P<head>\s*\d+\s+\S+\s+\d+\s+\d+\s+"(?:[^"\\]|\\.)*"\s+(?P<order>\d+)\s+)'
        r"(?P<name>.+?)"
        r"(?P<collation>\s+\S+\s*)$"
    )

    @classmethod
    def _replace_format_file_column_names(cls, format_file: Path):
        """Replace each server column name in the format file with ``c<n>``.

        bcp splits format file lines on whitespace, so a column named
        ``my col`` makes it read the wrong number of fields. It matches
        columns by server column order, so the names are only informational.
        """
        # surrogateescape: bcp writes the file in the system code page, which
        # is not UTF-8 on Windows. Undecodable bytes are only ever in the
        # names this replaces, and pass through unchanged everywhere else.
        lines = format_file.read_text(
            encoding="utf-8", errors="surrogateescape"
        ).splitlines(keepends=True)
        out = []
        for line in lines:
            match = cls._FORMAT_FILE_COLUMN.match(line.rstrip("\r\n"))
            if match is not None:
                ending = line[len(line.rstrip("\r\n")) :]
                line = (
                    f"{match['head']}c{match['order']}{match['collation']}{ending}"
                )
            out.append(line)
        format_file.write_text("".join(out), encoding="utf-8", errors="surrogateescape")

    def _insert_with_bcp(
        self,
        schema: str,
        bcp_table: str,
        csv_file_path: Path,
        format_file_path: Path,
        error_file_path: Path,
    ):
        """
        Inserts data into a specified table using the Bulk Copy Program (BCP).
        Args:
            schema (str): The schema of the table.
            bcp_table (str): The name of the table to insert data into.
            csv_file_path (Path): The path to the CSV file containing the data to be inserted.
            format_file_path (Path): The path to the BCP format file.
            error_file_path (Path): The path to the file where errors will be logged.
        Raises:
            RuntimeError: If BCP fails or returns a non-zero exit code.
        """
        get_dagster_logger().debug("Inserting data with BCP")
        argv = self._bcp_argv(
            schema,
            bcp_table,
            "in",
            str(csv_file_path),
            {
                "-f": str(format_file_path),
                "-e": str(error_file_path),
                "-m": "1",
                "-F": "2",
                "-b": "5000",
            },
        )
        output, exit_code = self._run_bcp(argv, format_file_path.parent)
        if exit_code == 0 and not self._bcp_output_errors(output):
            return

        self._raise_bcp_failure(
            "bcp",
            argv,
            output,
            exit_code,
            self._bcp_error_file_detail(csv_file_path, error_file_path),
        )

    def _raise_bcp_failure(
        self,
        action: str,
        argv: list[str],
        output: str,
        exit_code: int,
        detail: str = "",
    ) -> NoReturn:
        """Log and raise a ``RuntimeError`` for a failed bcp run.

        The message holds the exit code and the redacted command, then
        ``detail`` (from the error file), or bcp's own ``Error`` lines when
        there is no detail. Every password in the command and the detail is
        replaced by ``*****``.
        """
        # only bcp's command and output are redacted, never the whole message:
        # a short password (such as "1") would otherwise hide the exit code
        secrets = self._bcp_secrets()
        message = (
            f"{action} failed with exit code {exit_code}: "
            f"{redact_argv(argv, secrets)}"
        )
        detail = redact_text(detail or self._bcp_output_errors(output), secrets)
        if detail:
            message = f"{message}\n{detail}"
        get_dagster_logger().error(message)
        raise RuntimeError(message)

    @staticmethod
    def _bcp_error_file_detail(csv_file_path: Path, error_file_path: Path) -> str:
        """The first line of bcp's error file, with the failing column's name.

        Empty when bcp wrote no error file, as when it fails before the load
        starts (a login failure, for example).
        """
        # read as UTF-8 with errors="replace", not the platform default
        # (cp1252 on Windows), so decoding never hides the bcp error
        try:
            error_lines = error_file_path.read_text(
                encoding="utf-8", errors="replace"
            ).splitlines()
        except OSError:
            error_lines = []
        error_line = next((line.strip() for line in error_lines if line.strip()), "")
        if not error_line:
            return ""

        column_number = re.search(r"(?<=Column )\d+", error_line)
        if column_number is None:
            return error_line
        column_index = int(column_number.group(0)) - 1
        # the header names the columns; if it can't be read, the error line
        # alone must still be reported
        try:
            with csv_file_path.open(encoding="utf-8", errors="replace") as csv_file:
                header = csv_file.readline().rstrip("\r\n").split("\t")
        except OSError:
            return error_line
        if 0 <= column_index < len(header):
            return f"{error_line} - column name: {header[column_index]}"
        return error_line

    # endregion

    # region post load
    def _validate_bcp_load(
        self,
        connection: Connection,
        schema: str,
        bcp_table: str,
        row_count: int | None = None,
    ):
        """
        Validates the BCP load by comparing the row count in the specified table with the expected row count.
        Args:
            connection (Connection): The database connection object.
            schema (str): The schema name where the table resides.
            bcp_table (str): The name of the table to validate.
            row_count (int): The expected number of rows in the table.
        Returns:
            int: The actual number of rows in the table.
        Raises:
            ValueError: If the validation fails or no result is returned from the query.
        """
        get_dagster_logger().debug("Validating BCP load")
        table_name = quote_qualified(
            (self.config.staging_database, "staging_database"),
            (schema, "schema"),
            (bcp_table, "staging table"),
        )
        cursor = execute_sql(connection, f"SELECT COUNT(*) FROM {table_name}")
        result = cursor.fetchone()
        if result is None:
            raise ValueError("No result from validation")
        if row_count is not None and result[0] != row_count:
            raise ValueError("Validation failed")
        return result[0]

    def _replace_temporary_tab_newline(
        self, connection: Connection, schema: str, table: str, asset_schema: AssetSchema
    ):
        """
        Reverses temporary replacements of TAB and NEWLINE characters in specified columns of a table.
        This method updates the specified table by replacing temporary representations of
        newline and tab characters with their actual character equivalents (CHAR(10) for newline
        and CHAR(9) for tab) in all text columns defined in the asset schema.
        Args:
            connection (Connection): The database connection object used to execute the update query.
            schema (str): The schema name of the table to be updated.
            table (str): The table name to be updated.
            asset_schema (AssetSchema): An object that provides the schema of the asset, including
                                        methods to retrieve text columns.
        Returns:
            None
        """
        get_dagster_logger().debug("Replacing temporary tab and newline characters")
        new_line = quote_string_literal(self.config._new_line_character)  # type: ignore
        tab = quote_string_literal(self.config._tab_character)  # type: ignore
        update_sets = []
        for column in asset_schema.get_text_columns():
            column_name = quote_identifier(column, "column")
            update_sets.append(
                f"{column_name} = REPLACE(REPLACE({column_name}, {new_line}, CHAR(10)), {tab}, CHAR(9))"
            )

        if len(update_sets) == 0:
            return

        table_name = quote_qualified(
            (self.config.staging_database, "staging_database"),
            (schema, "schema"),
            (table, "staging table"),
        )
        set_columns = ",\n".join(update_sets)
        update_sql = f"""
        UPDATE {table_name}
        SET
        {set_columns}
        WHERE
        COALESCE({quote_identifier(_REPLACEMENTS_FLAG_COLUMN)}, 1) = 1
        """
        execute_sql(connection, update_sql)

    def _insert_and_drop_bcp_table(
        self,
        connection: Connection,
        schema: str,
        table: str,
        bcp_table: str,
        asset_schema: AssetSchema,
    ):
        """
        Inserts data from a BCP (Bulk Copy Program) table into the main table and then drops the BCP table.
        Args:
            connection (Connection): The database connection object.
            schema (str): The schema name where the tables reside.
            table (str): The name of the main table where data will be inserted.
            bcp_table (str): The name of the BCP table from which data will be selected.
            asset_schema (AssetSchema): An object representing the schema of the asset, used to get column names.
        Returns:
            None
        Raises:
            SQLAlchemyError: If there is an error executing the SQL statements.
        """

        schema_columns_str = ", ".join(
            quote_identifier(_, "column") for _ in asset_schema.get_columns()
        )

        schema_with_cast = asset_schema.get_sql_columns_with_cast()
        schema_with_cast_str = ", ".join(schema_with_cast)

        target_name = quote_qualified(
            (self.config.database, "database"), (schema, "schema"), (table, "table")
        )
        staging_name = quote_qualified(
            (self.config.staging_database, "staging_database"),
            (schema, "schema"),
            (bcp_table, "staging table"),
        )

        get_dagster_logger().debug("Inserting data")
        insert_sql = f"""
        INSERT INTO {target_name} ({schema_columns_str})
        SELECT {schema_with_cast_str} FROM {staging_name}
        """
        execute_sql(connection, insert_sql)
        get_dagster_logger().debug("dropping BCP table")
        execute_sql(connection, f"DROP TABLE {staging_name}")

    def _calculate_row_hash(
        self,
        connection: Connection,
        schema: str,
        table: str,
        columns: list[str],
        row_hash_column_name: str | None = None,
    ):
        """
        Calculates and updates the row hash for a given table in the database.
        This method constructs a SQL query to calculate a hash value for each row in the specified
        table based on the provided columns. The hash value is then stored in a column named 'row_hash'.
        Args:
            connection (Connection): The database connection object.
            schema (str): The schema name of the table.
            table (str): The table name.
            columns (list[str]): A list of column names to be included in the hash calculation.
        Returns:
            None
        """
        get_dagster_logger().info("Calculating row hash")
        col_sql = [
            f"COALESCE(CAST({quote_identifier(column, 'column')} AS NVARCHAR(MAX)), '')"
            for column in columns
        ]
        col_sql_str = " + ".join(col_sql)

        hash_sql = f"""CONVERT(NVARCHAR(32), HASHBYTES('MD5', {col_sql_str}), 2)"""

        table_name = quote_qualified(
            (self.config.staging_database, "staging_database"),
            (schema, "schema"),
            (table, "staging table"),
        )
        if row_hash_column_name is None:
            row_hash_column_name = self.config.row_hash_column_name
        row_hash_column = quote_identifier(row_hash_column_name, "row_hash_column_name")
        update_sql = f"""
        UPDATE {table_name}
        SET {row_hash_column} = {hash_sql}
        """

        execute_sql(connection, update_sql)

    # endregion

    @abstractmethod
    def _add_replacement_flag_column(self, data):
        """
        Adds a bit column, `should_replace`, to indicate if that row should have the REPLACE applied.
        Replace is applied for tabs and new lines only
        """
        raise NotImplementedError

    def _remove_collation_from_format_file(self, format_file: Path):
        """
        Extract the collation components from the format file and replace them with `""`.
        This allows the collation to be supplied by the `-C` argument, instead of being
        override by the format file.

        This solves the issue of loading values with accents to SQL Server
        """

        regex_pattern = r"^\d.{10,}\s(\w+)$"
        regex_pattern = re.compile(regex_pattern)

        out_data = []
        with format_file.open() as fl:
            for _ in fl.readlines():
                match_obj = re.match(regex_pattern, _)
                if match_obj is not None:
                    val = match_obj.group(1)
                    _ = _.replace(val, '""')
                out_data.append(_)

        out_data = "".join(out_data)
        with format_file.open("w") as fl:
            fl.write(out_data)

    @staticmethod
    def _set_database(connection: Connection, database: str):
        get_dagster_logger().debug(f"Setting database to {database}")
        use_db_sql = f"USE {quote_identifier(database, 'database')}"
        execute_sql(connection, use_db_sql)

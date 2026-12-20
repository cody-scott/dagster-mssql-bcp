from abc import ABC, abstractmethod
from urllib.parse import quote_plus
from uuid import uuid4

from dagster import (
    ConfigurableIOManager,
    InputContext,
    OutputContext,
    TableColumn,
    TableSchema,
    get_dagster_logger,
)
from sqlalchemy import URL

from .asset_schema import AssetSchema
from .bcp_resource import BCPResource
from .bcp_runner import redact_text
from .mssql_connection import connect_mssql, execute_sql
from .sql_safety import (
    quote_identifier,
    quote_qualified,
    quote_string_literal,
    validate_identifier,
)
from .utils import get_cleanup_statement, get_select_statement


class BCPIOManagerCore(ConfigurableIOManager, ABC):
    resource: BCPResource

    def load_input(self, context: InputContext):
        asset_key = context.asset_key
        schema, table = asset_key.path[-2], asset_key.path[-1]

        _sql = get_select_statement(
            table,
            schema,
            context,
            (context.definition_metadata or {}).get("columns"),
        )

        connection_str = URL(
            **self.resource.connection_config  # type: ignore
        ).render_as_string(hide_password=False)

        # connectorx only takes a URI, so the URI carries the password. Any
        # read error is raised again with it redacted, and without the
        # original chained, since that may show the URI.
        try:
            return self._read_from_database(sql=_sql, connection_string=connection_str)
        except Exception as error:  # noqa: BLE001 - any driver error may hold the URI
            secrets = [connection_str, *_password_forms(self.resource.password)]
            message = redact_text(f"{type(error).__name__}: {error}", secrets)
            raise RuntimeError(
                f"Reading {schema}.{table} from the database failed: {message}"
            ) from None

    @abstractmethod
    def _read_from_database(self, sql: str, connection_string: str):
        raise NotImplementedError

    def handle_output(self, context: OutputContext, obj):
        if obj is None:
            get_dagster_logger().info("No data to load")
            return

        bcp_resource = self.resource
        bcp_engine = bcp_resource.get_engine()

        metadata = (
            context.definition_metadata
            if context.definition_metadata is not None
            else {}
        )

        if len(context.asset_key.path) < 2:
            schema = "dbo"
            table = context.asset_key.path[-1]
        else:
            schema, table = context.asset_key.path[-2], context.asset_key.path[-1]

        schema = validate_identifier(metadata.get("schema", schema), "schema")
        table = validate_identifier(metadata.get("table", table), "table")

        _asset_schema = metadata.get("asset_schema")
        if _asset_schema is None:
            raise ValueError("Missing asset schema in metadata def")
        asset_schema = AssetSchema(_asset_schema)

        add_row_hash = metadata.get("add_row_hash", True)
        add_load_datetime = metadata.get("add_load_datetime", True)
        add_load_uuid = metadata.get("add_load_uuid", True)

        add_identity_column = metadata.get("add_identity_column", bcp_resource.add_identity_column)
        if add_identity_column:
            pk_name = metadata.get(
                "identity_column_name", bcp_resource.identity_column_name
            )
            asset_schema.add_column({'name': pk_name, 'type': 'BIGINT', 'identity': True})

        process_datetime = metadata.get(
            "process_datetime", bcp_resource.process_datetime
        )
        process_replacements = metadata.get(
            "process_replacements", bcp_resource.process_replacements
        )

        uuid = str(uuid4())
        uuid_table = uuid.replace("-", "_").split("_")[0]
        staging_table = validate_identifier(f"{table}__io__{uuid_table}", "staging table")

        obj = bcp_engine._rename_columns(obj, asset_schema.get_rename_dict())

        asset_schema = bcp_engine._add_meta_to_asset_schema(
            asset_schema,
            add_row_hash=add_row_hash,
            add_load_datetime=add_load_datetime,
            add_load_uuid=add_load_uuid,
        )

        # built before anything is written, so invalid metadata (such as a
        # `columns` value that is not a list) fails the run with no data changed
        select_query = get_select_statement(
            table, schema, context, metadata.get("columns")
        )
        uuid_query = self._uuid_query(
            schema,
            table,
            uuid,
            bcp_engine._meta_column_names(asset_schema)["uuid"],
        )

        get_dagster_logger().debug("Connecting to sql...")
        with connect_mssql(bcp_resource.connection_config) as connection:
            data, schema_deltas = bcp_engine._pre_bcp_stage(
                connection=connection,
                data=obj,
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

        bcp_engine._bcp_stage(data, schema, staging_table)

        get_dagster_logger().debug("Connecting to sql...")
        with connect_mssql(bcp_resource.connection_config) as connection:
            cleanup_sql, cleanup_params = get_cleanup_statement(table, schema, context)
            execute_sql(connection, cleanup_sql, cleanup_params)
            row_count = bcp_engine._post_bcp_stage(
                connection=connection,
                data=obj,
                schema=schema,
                table=table,
                staging_table=staging_table,
                asset_schema=asset_schema,
                add_row_hash=add_row_hash,
                process_replacements=process_replacements,
            )

        meta_tbl = []
        for _ in asset_schema.get_sql_columns_as_dict(False):
            meta_tbl.append(TableColumn(name=_["name"], type=_["type"]))
        meta_schema = TableSchema(columns=meta_tbl)

        context.add_output_metadata(
            {
                "query": select_query,
                "uuid_query": uuid_query,
                "row_count": row_count,
            }
            | {"dagster/column_schema": meta_schema}
            | schema_deltas
        )

    def _uuid_query(
        self, schema: str, table: str, uuid: str, column_name: str | None = None
    ) -> str:
        """The query, shown in the output metadata, that selects this load's rows."""
        table_name = quote_qualified((schema, "schema"), (table, "table"))
        if column_name is None:
            column_name = self.resource.load_uuid_column_name
        column = quote_identifier(column_name, "load_uuid_column_name")
        return f"SELECT * FROM {table_name} WHERE {column} = {quote_string_literal(uuid)}"

    @abstractmethod
    def check_empty(self, obj) -> bool:
        """Checks if frame is empty"""
        raise NotImplementedError


def _password_forms(password: str | None) -> list[str]:
    """``password`` as written, as SQLAlchemy quotes it in a URI and as
    ``quote_plus`` quotes it, so it is redacted in any of those forms."""
    if not password:
        return []
    rendered = URL.create("x", username="u", password=password).render_as_string(
        hide_password=False
    )
    # "x://u:<quoted password>@"
    sqlalchemy_form = rendered[len("x://u:") : -1]
    return [password, sqlalchemy_form, quote_plus(password)]

from __future__ import annotations

from datetime import datetime
from typing import Any

from dagster import (
    DynamicPartitionsDefinition,
    MultiPartitionsDefinition,
    OutputContext,
    StaticPartitionsDefinition,
    TimeWindowPartitionsDefinition,
)

from .asset_schema import AssetSchema
from .sql_safety import (
    naive_datetime,
    quote_identifier,
    quote_qualified,
    render_literal,
)

# One partition condition: (quoted column, operator, value). The value is a
# str (static and dynamic keys) or a datetime (time window bounds).
_Condition = tuple[str, str, Any]


def get_select_statement(
    table: str, schema: str, context, columns: list[str] | None = None
) -> str:
    """Return the ``SELECT`` used to read an asset back.

    This statement goes to connectorx, which takes no bound parameters, so
    partition values are written as escaped literals by ``render_literal``.
    """
    table_name = quote_qualified((schema, "schema"), (table, "table"))

    if columns is not None:
        if isinstance(columns, str) or not columns:
            raise ValueError(
                f"Invalid columns {columns!r}: must be a non-empty list of column names"
            )
        columns_str = ", ".join(quote_identifier(_, "column") for _ in columns)
    else:
        columns_str = "*"

    conditions = _partition_conditions(context)
    where_clause = ""
    if conditions:
        where_clause = "WHERE " + " AND ".join(
            f"{column} {operator} {render_literal(value)}"
            for column, operator, value in conditions
        )

    sql = f"SELECT {columns_str} FROM {table_name} {where_clause}"
    return sql.strip()


def get_cleanup_statement(
    table: str, schema: str, context: OutputContext
) -> tuple[str, list[Any]]:
    """Return the statement, with its ``?`` parameters, that deletes the rows
    the output being written replaces: the partition's rows, or every row.
    """
    table_name = quote_qualified((schema, "schema"), (table, "table"))
    exist_block = (
        "SELECT * FROM INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?"
    )
    params: list[Any] = [schema, table]

    delete_block = f"DELETE FROM {table_name}"
    if context.has_partition_key or context.has_asset_partitions:
        where_clause, where_params = _partition_where_clause(context)
        if where_clause:
            delete_block = f"{delete_block} {where_clause}"
            params += where_params

    return f"IF EXISTS ({exist_block}) {delete_block}", params


def _partition_where_clause(context: OutputContext) -> tuple[str, list[Any]]:
    """Return the partition's ``WHERE`` clause with ``?`` placeholders, and
    the values to bind to them, or ``("", [])`` when there is no partition.
    """
    conditions = _partition_conditions(context)
    if not conditions:
        return "", []

    where = " AND ".join(
        f"{column} {operator} ?" for column, operator, _ in conditions
    )
    params = [value for _, _, value in conditions]
    return f"WHERE {where}", params


def _partition_conditions(context) -> list[_Condition]:
    """The conditions that select the rows of the context's partition."""
    if not context.has_asset_partitions:
        return []

    if context.definition_metadata is None:
        return []

    partition_expr = context.definition_metadata.get("partition_expr")
    if partition_expr is None:
        raise ValueError("Partitioned assets need partition_expr in their metadata")

    results: list[_Condition] = []
    if isinstance(context.asset_partitions_def, MultiPartitionsDefinition):
        if not isinstance(partition_expr, dict):
            raise ValueError(  # noqa: TRY004
                "partition_expr for a multi-partitioned asset must be a dict "
                f"of dimension name to column name, got {partition_expr!r}"
            )

        # this stores the reference to the actual partition. Useful for static
        keys = context.asset_partition_key.keys_by_dimension  # type: ignore
        for _ in context.asset_partitions_def.partitions_defs:
            field_name = partition_expr.get(_.name)
            if field_name is None:
                raise ValueError(f"partition_expr has no column for dimension {_.name!r}")

            if isinstance(_.partitions_def, TimeWindowPartitionsDefinition):
                results += _time_window_conditions(
                    context.asset_partitions_time_window,
                    field_name,
                    _is_text_column(context, field_name),
                )
            else:
                results.append(_static_condition(keys.get(_.name), field_name))

    elif isinstance(context.asset_partitions_def, TimeWindowPartitionsDefinition):
        results += _time_window_conditions(
            context.asset_partitions_time_window,
            partition_expr,
            _is_text_column(context, partition_expr),
        )

    elif isinstance(
        context.asset_partitions_def,
        (StaticPartitionsDefinition, DynamicPartitionsDefinition),
    ):
        results.append(_static_condition(context.partition_key, partition_expr))

    else:
        raise NotImplementedError("Partition definition type not defined")

    return results


# how time window bounds are written for a text partition column, as the
# string-formatted SQL before step 3 of #72 wrote them
_TEXT_DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def _is_text_column(context, column: str) -> bool:
    """Whether the asset schema in the context's metadata declares ``column``
    as ``VARCHAR`` or ``NVARCHAR``, compared ignoring case. ``False`` when
    there is no asset schema.
    """
    asset_schema = (context.definition_metadata or {}).get("asset_schema")
    if isinstance(asset_schema, list):
        asset_schema = AssetSchema(asset_schema)
    if not isinstance(asset_schema, AssetSchema):
        return False
    return column.casefold() in {
        _.casefold() for _ in asset_schema.get_text_columns()
    }


def _time_window_conditions(
    time_window: tuple[datetime, datetime], time_column: str, as_text: bool = False
) -> list[_Condition]:
    """``time_column >= start AND time_column < end``.

    The bounds are kept as ``datetime`` objects, so they are never parsed
    from strings and compare as datetimes. For a text column (``as_text``)
    they are ``YYYY-MM-DD HH:MM:SS`` strings instead and compare as strings:
    comparing to a datetime would convert every stored value, and one value
    that does not convert would fail the whole statement.
    """
    start_dt, end_dt = time_window
    for bound in (start_dt, end_dt):
        if not isinstance(bound, datetime):
            raise TypeError(
                f"Time window bounds must be datetimes, got {type(bound).__name__}"
            )
    column = quote_identifier(time_column, "partition_expr")
    start, end = naive_datetime(start_dt), naive_datetime(end_dt)
    if as_text:
        return [
            (column, ">=", start.strftime(_TEXT_DATETIME_FORMAT)),
            (column, "<", end.strftime(_TEXT_DATETIME_FORMAT)),
        ]
    return [(column, ">=", start), (column, "<", end)]


def _static_condition(value, column: str) -> _Condition:
    """``column = value`` for a static or dynamic partition key.

    ``=`` rather than ``LIKE``: ``_`` and ``%`` are ``LIKE`` wildcards, so
    a key ``a_b`` would also match ``a-b``.
    """
    if not isinstance(value, str):
        raise ValueError(f"Invalid partition key {value!r}: must be a string")  # noqa: TRY004
    return (quote_identifier(column, "partition_expr"), "=", value)

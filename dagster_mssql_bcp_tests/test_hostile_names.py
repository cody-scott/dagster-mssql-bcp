"""Live database tests: load and read back through names that need quoting.

Every name is used for the schema, the table and a column at once. Each test
checks that the rows round-trip and that ``dbo.canary`` still exists, so a
name that escaped its quoting and ran as SQL would be caught.
"""

import os
from contextlib import contextmanager

import pandas as pd
import polars as pl
import pytest
from dagster import (
    AssetKey,
    DagsterInstance,
    DynamicPartitionsDefinition,
    StaticPartitionsDefinition,
    asset,
    build_input_context,
    materialize,
)
from sqlalchemy import URL, create_engine

from dagster_mssql_bcp.bcp_core import BCPConnectionConfig, quote_qualified
from dagster_mssql_bcp.bcp_pandas import (
    PandasBCP,
    PandasBCPIOManager,
    PandasBCPResource,
)
from dagster_mssql_bcp.bcp_polars import (
    PolarsBCP,
    PolarsBCPIOManager,
    PolarsBCPResource,
)

HOSTILE = "x'; DROP TABLE dbo.canary; --"
NAMES = ["my table", "a]b", "o'neil", "semi;colon", "ünï", "a?b", "a:b", HOSTILE]
FRAMEWORKS = ["polars", "pandas"]

VALUES = ["it's", "semi;colon ]"]


def settings() -> dict:
    return {
        "host": os.getenv("TARGET_DB__HOST", ""),
        "port": os.getenv("TARGET_DB__PORT", "1433"),
        "database": os.getenv("TARGET_DB__DATABASE", ""),
        "username": os.getenv("TARGET_DB__USERNAME", ""),
        "password": os.getenv("TARGET_DB__PASSWORD", ""),
        "query_props": {"TrustServerCertificate": "yes"},
        "bcp_arguments": {"-u": ""},
        "bcp_path": "/opt/mssql-tools18/bin/bcp",
    }


@contextmanager
def connect():
    config = settings()
    url = URL(
        "mssql+pyodbc",
        username=config["username"],
        password=config["password"],
        host=config["host"],
        port=int(config["port"]),
        database=config["database"],
        query={
            "driver": "ODBC Driver 18 for SQL Server",
            "TrustServerCertificate": "yes",
        },  # type: ignore
    )
    with create_engine(url).begin() as conn:
        yield conn


def drop_table(schema: str, table: str):
    with connect() as conn:
        conn.exec_driver_sql(f"DROP TABLE IF EXISTS {quote_qualified(schema, table)}")


def table_exists(schema: str, table: str) -> bool:
    with connect() as conn:
        row = conn.exec_driver_sql(
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (schema, table),
        ).fetchone()
    return row is not None and row[0] == 1


def read_rows(schema: str, table: str, columns: list[str]) -> list[tuple]:
    from dagster_mssql_bcp.bcp_core import quote_identifier

    cols = ", ".join(quote_identifier(_) for _ in columns)
    order = quote_identifier(columns[0])
    with connect() as conn:
        result = conn.exec_driver_sql(
            f"SELECT {cols} FROM {quote_qualified(schema, table)} ORDER BY {order}"
        )
        return [tuple(_) for _ in result]


@pytest.fixture(autouse=True)
def canary():
    with connect() as conn:
        conn.exec_driver_sql(
            "IF OBJECT_ID('dbo.canary', 'U') IS NULL CREATE TABLE dbo.canary (a INT)"
        )
    yield
    assert table_exists("dbo", "canary"), "dbo.canary was dropped"


def make_frame(framework: str, data: dict):
    if framework == "polars":
        return pl.DataFrame(data)
    return pd.DataFrame(data)


def frame_rows(frame, columns: list[str]) -> list[tuple]:
    if isinstance(frame, pl.DataFrame):
        frame = frame.to_pandas()
    frame = frame.sort_values(columns[0])
    return [tuple(str(v) for v in row) for row in frame[columns].itertuples(index=False)]


def make_engine(framework: str):
    config = BCPConnectionConfig(**settings())
    return PolarsBCP(config=config) if framework == "polars" else PandasBCP(config=config)


def make_io_manager(framework: str):
    if framework == "polars":
        return PolarsBCPIOManager(resource=PolarsBCPResource(**settings()))
    return PandasBCPIOManager(resource=PandasBCPResource(**settings()))


@pytest.mark.parametrize("framework", FRAMEWORKS)
@pytest.mark.parametrize("name", NAMES)
def test_load_bcp_round_trip(framework, name):
    drop_table(name, name)
    engine = make_engine(framework)
    asset_schema = [
        {"name": "id", "type": "BIGINT"},
        {"name": name, "type": "NVARCHAR", "length": 50},
    ]
    data = {"id": [1, 2], name: VALUES}

    result = engine.load_bcp(
        data=make_frame(framework, data),
        schema=name,
        table=name,
        asset_schema=asset_schema,
    )
    assert result["row_count"] == 2
    assert read_rows(name, name, ["id", name]) == [(1, VALUES[0]), (2, VALUES[1])]

    # asset_schema=None reads the schema back from the existing table
    result = engine.load_bcp(
        data=make_frame(framework, {"id": [3], name: ["more"]}),
        schema=name,
        table=name,
        asset_schema=None,
    )
    assert result["row_count"] == 1
    assert read_rows(name, name, ["id", name]) == [
        (1, VALUES[0]),
        (2, VALUES[1]),
        (3, "more"),
    ]

    drop_table(name, name)


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_asset_schema_none_with_hostile_table(framework):
    """The original injection: with no asset schema, the table name went into
    the INFORMATION_SCHEMA lookup."""
    engine = make_engine(framework)
    with pytest.raises(ValueError, match="No data table"):
        engine.load_bcp(
            data=make_frame(framework, {"a": [1]}),
            schema="dbo",
            table=HOSTILE,
            asset_schema=None,
        )
    assert not table_exists("dbo", HOSTILE)


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_hostile_uuid_is_stored_as_given(framework):
    """Any string is accepted as the load uuid and stored unchanged; the
    staging table gets a generated suffix instead."""
    table = "hostile_uuid_table"
    drop_table("dbo", table)
    engine = make_engine(framework)
    uuid = "not-a-uuid'; DROP TABLE dbo.canary; --"
    result = engine.load_bcp(
        data=make_frame(framework, {"a": [1]}),
        schema="dbo",
        table=table,
        asset_schema=[{"name": "a", "type": "INT"}],
        uuid=uuid,
    )
    assert result["uuid"] == uuid
    assert read_rows("dbo", table, ["a", "load_uuid"]) == [(1, uuid)]
    drop_table("dbo", table)


@pytest.mark.parametrize("framework", FRAMEWORKS)
@pytest.mark.parametrize("name", NAMES)
def test_io_manager_round_trip(framework, name):
    drop_table(name, name)
    io_manager = make_io_manager(framework)
    data = make_frame(framework, {"id": [1, 2], name: VALUES})

    @asset(
        name="hostile_asset",
        metadata={
            "schema": name,
            "table": name,
            "asset_schema": [
                {"name": "id", "type": "BIGINT"},
                {"name": name, "type": "NVARCHAR", "length": 50},
            ],
        },
    )
    def hostile_asset():
        return data

    result = materialize([hostile_asset], resources={"io_manager": io_manager})
    assert result.success
    assert read_rows(name, name, ["id", name]) == [(1, VALUES[0]), (2, VALUES[1])]

    # the uuid_query in the output metadata runs and finds this load's rows
    materialization = result.asset_materializations_for_node("hostile_asset")[0]
    uuid_query = materialization.metadata["uuid_query"].value
    with connect() as conn:
        assert len(conn.exec_driver_sql(uuid_query).fetchall()) == 2

    # read back through load_input; the asset key carries the hostile names
    context = build_input_context(
        asset_key=AssetKey([name, name]),
        definition_metadata={"columns": ["id", name]},
    )
    frame = io_manager.load_input(context)
    assert frame_rows(frame, ["id", name]) == [("1", VALUES[0]), ("2", VALUES[1])]

    drop_table(name, name)


def _partitioned_asset(table, partitions_def, data_by_key):
    @asset(
        name=table,
        key_prefix=["dbo"],
        partitions_def=partitions_def,
        metadata={
            "asset_schema": [
                {"name": "part key", "type": "NVARCHAR", "length": 10},
                {"name": "v", "type": "INT"},
            ],
            "partition_expr": "part key",
        },
    )
    def partitioned(context):
        return data_by_key[context.partition_key]

    return partitioned


@pytest.mark.parametrize("framework", FRAMEWORKS)
@pytest.mark.parametrize("kind", ["static", "dynamic"])
def test_partition_keys_only_match_themselves(framework, kind):
    """``_`` is a LIKE wildcard: loading ``a_b`` used to delete ``a-b``'s rows."""
    table = f"partition_{kind}_{framework}"
    drop_table("dbo", table)

    instance = DagsterInstance.ephemeral()
    if kind == "static":
        partitions_def = StaticPartitionsDefinition(["a_b", "a-b"])
    else:
        partitions_def = DynamicPartitionsDefinition(name="parts")
        instance.add_dynamic_partitions("parts", ["a_b", "a-b"])

    io_manager = make_io_manager(framework)
    data_by_key = {
        "a-b": make_frame(framework, {"part key": ["a-b"], "v": [1]}),
        "a_b": make_frame(framework, {"part key": ["a_b"], "v": [2]}),
    }
    partitioned = _partitioned_asset(table, partitions_def, data_by_key)

    def run(key):
        result = materialize(
            [partitioned],
            partition_key=key,
            resources={"io_manager": io_manager},
            instance=instance,
        )
        assert result.success

    run("a-b")
    run("a_b")
    data_by_key["a_b"] = make_frame(framework, {"part key": ["a_b"], "v": [3]})
    run("a_b")

    assert read_rows("dbo", table, ["v", "part key"]) == [(1, "a-b"), (3, "a_b")]

    # load_input renders the key as a literal for connectorx
    context = build_input_context(
        asset_key=AssetKey(["dbo", table]),
        partition_key="a_b",
        asset_partitions_def=partitions_def,
        definition_metadata={"partition_expr": "part key"},
        instance=instance,
    )
    frame = io_manager.load_input(context)
    assert frame_rows(frame, ["v", "part key"]) == [("3", "a_b")]

    drop_table("dbo", table)

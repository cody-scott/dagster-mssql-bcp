"""The base resource, connections, and the paths of the pandas and polars IO
managers that the load tests don't reach: reading, the empty check,
``handle_output`` edge cases and read errors. Tests named ``live`` need SQL
Server; the rest never contact one."""

import os

import pandas as pd
import polars as pl
import pytest
from dagster import AssetKey, build_input_context, build_output_context
from sqlalchemy import URL

from dagster_mssql_bcp.bcp_core import BCPResource, connect_mssql, execute_sql
from dagster_mssql_bcp.bcp_core.bcp_runner import REDACTED
from dagster_mssql_bcp.bcp_pandas import PandasBCPIOManager, PandasBCPResource
from dagster_mssql_bcp.bcp_polars import PolarsBCPIOManager, PolarsBCPResource

FRAMEWORKS = ["polars", "pandas"]


def live_settings(**overrides) -> dict:
    settings = {
        "host": os.getenv("TARGET_DB__HOST", ""),
        "port": os.getenv("TARGET_DB__PORT", "1433"),
        "database": os.getenv("TARGET_DB__DATABASE", ""),
        "username": os.getenv("TARGET_DB__USERNAME", ""),
        "password": os.getenv("TARGET_DB__PASSWORD", ""),
        "query_props": {"TrustServerCertificate": "yes"},
        "bcp_arguments": {"-u": ""},
        "bcp_path": "/opt/mssql-tools18/bin/bcp",
    }
    settings.update(overrides)
    return settings


def offline_settings(**overrides) -> dict:
    """Settings for a server that does not exist, for tests that must never
    reach one."""
    settings = {
        "host": "localhost",
        "port": "1",
        "database": "db",
        "username": "u",
        "password": "pw",
    }
    settings.update(overrides)
    return settings


def make_io_manager(framework: str, **settings):
    if framework == "polars":
        return PolarsBCPIOManager(resource=PolarsBCPResource(**settings))
    return PandasBCPIOManager(resource=PandasBCPResource(**settings))


def make_frame(framework: str, data: dict):
    return pl.DataFrame(data) if framework == "polars" else pd.DataFrame(data)


def rows(framework: str, frame) -> list[tuple]:
    if framework == "polars":
        return frame.rows()
    return list(frame.itertuples(index=False, name=None))


def drop_table(schema: str, table: str):
    with connect_mssql(BCPResource(**live_settings()).connection_config) as conn:
        execute_sql(conn, f"DROP TABLE IF EXISTS [{schema}].[{table}]")


# region resource and connection


def test_base_resource_get_engine_raises():
    with pytest.raises(NotImplementedError):
        BCPResource(**offline_settings()).get_engine()


def test_base_resource_load_bcp_raises():
    """load_bcp goes through get_engine, so the base resource can't load."""
    with pytest.raises(NotImplementedError):
        BCPResource(**offline_settings()).load_bcp(
            data=None, schema="dbo", table="t"
        )


def test_live_connect_mssql_connection_only():
    config = BCPResource(**live_settings()).connection_config
    with connect_mssql(config, connection_only=True) as connection:
        assert execute_sql(connection, "SELECT 1").scalar() == 1


def test_live_connect_mssql_connection_only_does_not_commit():
    """connection_only gives a plain connection, so nothing is committed
    unless the caller commits; the default connection commits on exit."""
    config = BCPResource(**live_settings()).connection_config
    table = "test_core_connection_only"
    drop_table("dbo", table)
    with connect_mssql(config, connection_only=True) as connection:
        execute_sql(connection, f"CREATE TABLE dbo.{table} (a INT)")
    with connect_mssql(config) as connection:
        found = execute_sql(
            connection, "SELECT OBJECT_ID(?)", (f"dbo.{table}",)
        ).scalar()
    assert found is None
    drop_table("dbo", table)


# endregion

# region IO manager: empty check and reading


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_check_empty(framework):
    io_manager = make_io_manager(framework, **offline_settings())
    assert io_manager.check_empty(None)
    assert io_manager.check_empty(make_frame(framework, {}))
    assert io_manager.check_empty(make_frame(framework, {"a": []}))
    assert not io_manager.check_empty(make_frame(framework, {"a": [1]}))


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_live_read_from_database(framework):
    io_manager = make_io_manager(framework, **live_settings())
    uri = URL(**io_manager.resource.connection_config).render_as_string(
        hide_password=False
    )

    frame = io_manager._read_from_database(
        sql="SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v (x, y) ORDER BY x",
        connection_string=uri,
    )
    assert list(frame.columns) == ["x", "y"]
    expected = [(1, "a"), (2, "b")] if framework == "polars" else [("1", "a"), ("2", "b")]
    assert rows(framework, frame) == expected
    assert not io_manager.check_empty(frame)

    empty = io_manager._read_from_database(
        sql="SELECT 1 AS x WHERE 1 = 0", connection_string=uri
    )
    assert list(empty.columns) == ["x"]
    assert io_manager.check_empty(empty)


# endregion

# region IO manager: handle_output


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_handle_output_none_does_nothing(framework):
    """None is skipped before any connection, so a server that doesn't exist
    is never contacted."""
    io_manager = make_io_manager(framework, **offline_settings())
    context = build_output_context(asset_key=AssetKey(["dbo", "t"]))
    assert io_manager.handle_output(context, None) is None


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_handle_output_missing_asset_schema(framework):
    io_manager = make_io_manager(framework, **offline_settings())
    context = build_output_context(
        asset_key=AssetKey(["dbo", "t"]), definition_metadata={}
    )
    with pytest.raises(ValueError, match="Missing asset schema"):
        io_manager.handle_output(context, make_frame(framework, {"a": [1]}))


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_handle_output_no_metadata(framework):
    io_manager = make_io_manager(framework, **offline_settings())
    context = build_output_context(asset_key=AssetKey(["dbo", "t"]))
    with pytest.raises(ValueError, match="Missing asset schema"):
        io_manager.handle_output(context, make_frame(framework, {"a": [1]}))


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_live_handle_output_one_part_key_defaults_to_dbo(framework):
    table = f"test_core_one_part_key_{framework}"
    drop_table("dbo", table)
    io_manager = make_io_manager(framework, **live_settings())
    context = build_output_context(
        asset_key=AssetKey([table]),
        definition_metadata={
            "asset_schema": [
                {"name": "a", "type": "INT"},
                {"name": "b", "type": "NVARCHAR", "length": 10},
            ],
            "add_row_hash": False,
            "add_load_datetime": False,
            "add_load_uuid": False,
        },
    )
    io_manager.handle_output(context, make_frame(framework, {"a": [1, 2], "b": ["x", "y"]}))

    with connect_mssql(io_manager.resource.connection_config) as connection:
        loaded = execute_sql(
            connection, f"SELECT a, b FROM dbo.{table} ORDER BY a"
        ).fetchall()
    assert [tuple(row) for row in loaded] == [(1, "x"), (2, "y")]
    drop_table("dbo", table)


# endregion

# region IO manager: load_input errors


PASSWORD = "p@ss:w/o%rd é+ x"


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_load_input_error_hides_password(framework, monkeypatch):
    io_manager = make_io_manager(framework, **offline_settings(password=PASSWORD))
    seen = {}

    def fail(self, sql, connection_string):
        seen["uri"] = connection_string
        raise ValueError(
            f"could not connect to {connection_string}; password {PASSWORD!r}; "
            f"quoted {connection_string.split(':')[2].split('@')[0]}"
        )

    monkeypatch.setattr(type(io_manager), "_read_from_database", fail)
    context = build_input_context(asset_key=AssetKey(["dbo", "t"]))
    with pytest.raises(RuntimeError) as error:
        io_manager.load_input(context)

    message = str(error.value)
    assert seen["uri"].startswith("mssql+pyodbc://u:")
    assert PASSWORD not in message
    assert seen["uri"] not in message
    assert "%40ss" not in message
    assert message.startswith(
        "Reading dbo.t from the database failed: ValueError: could not connect to *****"
    )
    assert message.count(REDACTED) == 3
    # the original, which holds the URI, is neither the cause nor the context
    # shown with the traceback
    assert error.value.__cause__ is None
    assert error.value.__suppress_context__


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_load_input_error_without_password(framework, monkeypatch):
    io_manager = make_io_manager(framework, **offline_settings(password=""))

    def fail(self, sql, connection_string):
        raise ValueError("Invalid object name 'dbo.t'")

    monkeypatch.setattr(type(io_manager), "_read_from_database", fail)
    context = build_input_context(asset_key=AssetKey(["dbo", "t"]))
    with pytest.raises(RuntimeError, match="Invalid object name 'dbo.t'"):
        io_manager.load_input(context)


def test_live_load_input_wrong_password_hides_password():
    """A real failed login, through pandas. Polars is left out: connectorx
    retries a failed login for about 30 seconds and then reports only a pool
    timeout, which the fake error tests above already cover."""
    wrong_password = "Wr0ng-p@ssword!"
    io_manager = make_io_manager(
        "pandas", **live_settings(password=wrong_password)
    )
    context = build_input_context(asset_key=AssetKey(["dbo", "t"]))
    with pytest.raises(RuntimeError) as error:
        io_manager.load_input(context)
    assert "Login failed" in str(error.value)
    assert wrong_password not in str(error.value)
    assert "Wr0ng-p%40ssword" not in str(error.value)


# endregion

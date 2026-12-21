"""The base resource, connections, and the paths of the pandas and polars IO
managers that the load tests don't reach: reading, the empty check,
``handle_output`` edge cases and read errors. Tests that don't need SQL Server
point at a port where none listens, so a test that connects by mistake fails."""

import sys
from urllib.parse import quote_plus

import pandas as pd
import polars as pl
import pytest
from dagster import AssetKey, build_input_context, build_output_context
from sqlalchemy import URL
from sqlalchemy.exc import DBAPIError, OperationalError

from dagster_mssql_bcp.bcp_core import (
    BCPResource,
    connect_mssql,
    execute_sql,
    quote_qualified,
)
from dagster_mssql_bcp.bcp_core.redaction import REDACTED
from dagster_mssql_bcp.bcp_pandas import PandasBCPIOManager, PandasBCPResource
from dagster_mssql_bcp.bcp_polars import PolarsBCPIOManager, PolarsBCPResource

from .bcp_core.offline import offline_settings
from .live import live_settings

FRAMEWORKS = ["polars", "pandas"]

PASSWORD = "p@ss:w/o%rd é+ x"


def unreachable_settings(**overrides) -> dict:
    """``offline_settings`` on a port where no server listens."""
    return offline_settings(port="1", **overrides)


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
        execute_sql(conn, f"DROP TABLE IF EXISTS {quote_qualified(schema, table)}")


def test_base_resource_get_engine_raises():
    with pytest.raises(NotImplementedError):
        BCPResource(**unreachable_settings()).get_engine()


def test_base_resource_load_bcp_raises():
    """load_bcp goes through get_engine, so the base resource can't load."""
    with pytest.raises(NotImplementedError):
        BCPResource(**unreachable_settings()).load_bcp(
            data=None, schema="dbo", table="t"
        )


def test_connect_mssql_connection_only():
    config = BCPResource(**live_settings()).connection_config
    with connect_mssql(config, connection_only=True) as connection:
        assert execute_sql(connection, "SELECT 1").scalar() == 1


def test_connect_mssql_connection_only_does_not_commit():
    """connection_only gives a plain connection, so nothing is committed
    unless the caller commits; the default connection commits on exit."""
    config = BCPResource(**live_settings()).connection_config
    table = "test_core_connection_only"
    drop_table("dbo", table)
    with connect_mssql(config, connection_only=True) as connection:
        execute_sql(connection, f"CREATE TABLE {quote_qualified('dbo', table)} (a INT)")
    with connect_mssql(config) as connection:
        found = execute_sql(
            connection, "SELECT OBJECT_ID(?)", (quote_qualified("dbo", table),)
        ).scalar()
    assert found is None
    drop_table("dbo", table)


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_check_empty(framework):
    io_manager = make_io_manager(framework, **unreachable_settings())
    assert io_manager.check_empty(None)
    assert io_manager.check_empty(make_frame(framework, {}))
    assert io_manager.check_empty(make_frame(framework, {"a": []}))
    assert not io_manager.check_empty(make_frame(framework, {"a": [1]}))


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_read_from_database(framework):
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


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_handle_output_none_does_nothing(framework):
    """None is skipped before any connection, so a server that doesn't exist
    is never contacted."""
    io_manager = make_io_manager(framework, **unreachable_settings())
    context = build_output_context(asset_key=AssetKey(["dbo", "t"]))
    assert io_manager.handle_output(context, None) is None


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_handle_output_missing_asset_schema(framework):
    io_manager = make_io_manager(framework, **unreachable_settings())
    context = build_output_context(
        asset_key=AssetKey(["dbo", "t"]), definition_metadata={}
    )
    with pytest.raises(ValueError, match="Missing asset schema"):
        io_manager.handle_output(context, make_frame(framework, {"a": [1]}))


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_handle_output_no_metadata(framework):
    io_manager = make_io_manager(framework, **unreachable_settings())
    context = build_output_context(asset_key=AssetKey(["dbo", "t"]))
    with pytest.raises(ValueError, match="Missing asset schema"):
        io_manager.handle_output(context, make_frame(framework, {"a": [1]}))


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_handle_output_one_part_key_defaults_to_dbo(framework):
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
            connection, f"SELECT a, b FROM {quote_qualified('dbo', table)} ORDER BY a"
        ).fetchall()
    assert [tuple(row) for row in loaded] == [(1, "x"), (2, "y")]
    drop_table("dbo", table)


def load_input_failing_with(framework, monkeypatch, password, make_error):
    """Run ``load_input`` with a ``_read_from_database`` that raises
    ``make_error(connection_string)``; return the URI it was given and the
    error raised."""
    io_manager = make_io_manager(framework, **unreachable_settings(password=password))
    seen = {}

    def fail(self, sql, connection_string):
        seen["uri"] = connection_string
        raise make_error(connection_string)

    monkeypatch.setattr(type(io_manager), "_read_from_database", fail)
    context = build_input_context(asset_key=AssetKey(["dbo", "t"]))
    with pytest.raises(Exception) as error:
        io_manager.load_input(context)
    return seen["uri"], error.value


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_load_input_error_hides_password(framework, monkeypatch):
    uri, error = load_input_failing_with(
        framework,
        monkeypatch,
        PASSWORD,
        lambda uri: ValueError(
            f"could not connect to {uri}; password {PASSWORD!r}; "
            f"quoted {uri.split(':')[2].split('@')[0]}; "
            f"plus-quoted {quote_plus(PASSWORD)}"
        ),
    )

    message = str(error)
    assert type(error) is ValueError
    assert uri.startswith("mssql+pyodbc://u:")
    assert PASSWORD not in message
    assert uri not in message
    assert "%40ss" not in message
    assert quote_plus(PASSWORD) not in message
    assert message.startswith("could not connect to *****")
    assert message.count(REDACTED) == 4
    if sys.version_info >= (3, 11):
        assert error.__notes__ == ["Reading dbo.t from the database failed"]
    # the original, which holds the URI, is neither the cause nor the context
    # shown with the traceback
    assert error.__cause__ is None
    assert error.__suppress_context__


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_load_input_error_without_password(framework, monkeypatch):
    _, error = load_input_failing_with(
        framework,
        monkeypatch,
        "",
        lambda uri: ValueError("Invalid object name 'dbo.t'"),
    )
    assert type(error) is ValueError
    assert str(error) == "Invalid object name 'dbo.t'"


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_load_input_sqlalchemy_error_keeps_type(framework, monkeypatch):
    """pandas reads through SQLAlchemy, whose errors wrap the driver's."""

    def make_error(uri):
        driver_error = ValueError(f"login failed for {uri} with {PASSWORD}")
        return OperationalError("SELECT 1", {"uri": uri}, driver_error)

    uri, error = load_input_failing_with(framework, monkeypatch, PASSWORD, make_error)

    assert type(error) is OperationalError
    assert type(error.orig) is ValueError
    for text in (str(error), repr(error), str(error.orig), repr(error.params)):
        assert PASSWORD not in text
        assert uri not in text
    assert "login failed for *****" in str(error)
    assert error.__traceback__ is not None


def test_load_input_wrong_password_hides_password():
    """A real failed login, through pandas. Polars is left out: connectorx
    retries a failed login for about 30 seconds and then reports only a pool
    timeout, which the fake error tests above already cover."""
    wrong_password = "Wr0ng-p@ssword!"
    io_manager = make_io_manager(
        "pandas", **live_settings(password=wrong_password)
    )
    context = build_input_context(asset_key=AssetKey(["dbo", "t"]))
    with pytest.raises(DBAPIError) as error:
        io_manager.load_input(context)
    assert "Login failed" in str(error.value)
    assert wrong_password not in str(error.value)
    assert "Wr0ng-p%40ssword" not in str(error.value)

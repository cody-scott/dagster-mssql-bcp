from datetime import datetime

import pendulum
import pytest
from dagster import (
    DailyPartitionsDefinition,
    MultiPartitionsDefinition,
    OutputContext,
    StaticPartitionsDefinition,
)
from dagster._core.definitions.partitions.utils.time_window import TimeWindow
from pytest_mock import MockerFixture
from sqlalchemy import Connection

from dagster_mssql_bcp.bcp_core import utils


@pytest.fixture
def output_context__time_partition(mocker: MockerFixture):
    mp = DailyPartitionsDefinition("2020-01-01")
    mock = mocker.MagicMock(spec=OutputContext)
    mock.asset_partitions_def = mp
    mock.has_asset_partitions = True
    mock.has_partition_key = True
    mock.metadata = {"partition_expr": "sample_field"}
    mock.definition_metadata = {"partition_expr": "sample_field"}
    mock.partition_key = "sample_key"
    mock.asset_partitions_time_window = [datetime(2020, 1, 1), datetime(2020, 1, 2)]

    yield mock


@pytest.fixture
def output_context__static_partition(mocker: MockerFixture):
    mp = StaticPartitionsDefinition(["p1"])
    mock = mocker.MagicMock(spec=OutputContext)
    mock.asset_partitions_def = mp
    mock.has_asset_partitions = True
    mock.has_partition_key = True
    mock.metadata = {"partition_expr": "sample_field"}
    mock.definition_metadata = {"partition_expr": "sample_field"}
    mock.partition_key = "sample_key"
    yield mock


@pytest.fixture
def output_context__static_partition_with_quote(mocker: MockerFixture):
    mp = StaticPartitionsDefinition(["p1"])
    mock = mocker.MagicMock(spec=OutputContext)
    mock.asset_partitions_def = mp
    mock.has_asset_partitions = True
    mock.has_partition_key = True
    mock.metadata = {"partition_expr": "sample_field"}
    mock.definition_metadata = {"partition_expr": "sample_field"}
    mock.partition_key = "sample_key'with_quote'"
    yield mock


@pytest.fixture
def output_context__multi_partition(mocker: MockerFixture):
    mp = MultiPartitionsDefinition(
        {
            "date": DailyPartitionsDefinition("2020-01-01"),
            "static": StaticPartitionsDefinition(["p1"]),
        }
    )

    mock = mocker.MagicMock(spec=OutputContext)

    mock.has_asset_partitions = True

    mock.asset_partitions_def = mp
    mock.asset_partitions_time_window = TimeWindow(
        start=pendulum.datetime(2020, 1, 1), end=pendulum.datetime(2020, 1, 2)
    )
    mock.asset_partition_key.keys_by_dimension = {
        "date": "2020-01-01'",
        "static": "static_key",
    }
    mock.metadata = {"partition_expr": {"date": "date_field", "static": "static_field"}}
    mock.definition_metadata = {
        "partition_expr": {"date": "date_field", "static": "static_field"}
    }
    yield mock


@pytest.fixture
def output_context__no_partitions_mock(mocker: MockerFixture):
    mock = mocker.MagicMock(spec=OutputContext)
    mock.has_asset_partitions = False
    mock.has_partition_key = False
    return mock


@pytest.fixture
def connection_mock(mocker: MockerFixture):
    mock = mocker.MagicMock(spec=Connection)
    return mock


def test__static_condition():
    assert utils._static_condition("hello", "sample") == ("[sample]", "=", "hello")


def test__static_condition_quotes_column():
    assert utils._static_condition("v", "my col]") == ("[my col]]]", "=", "v")


def test__static_condition_rejects_non_string_key():
    with pytest.raises(ValueError, match="Invalid partition key"):
        utils._static_condition(1, "sample")


def test___time_window_conditions():
    _start = datetime(2020, 1, 1)
    _end = datetime(2021, 1, 1)
    result = utils._time_window_conditions((_start, _end), "sample")
    assert result == [("[sample]", ">=", _start), ("[sample]", "<", _end)]


def test___time_window_conditions_drop_time_zone():
    start = pendulum.datetime(2020, 1, 1, 6, tz="America/Toronto")
    end = pendulum.datetime(2020, 1, 2, 6, tz="America/Toronto")
    result = utils._time_window_conditions((start, end), "sample")
    assert result[0][2] == datetime(2020, 1, 1, 6)
    assert result[0][2].tzinfo is None
    assert result[1][2] == datetime(2020, 1, 2, 6)


def test___time_window_conditions_reject_strings():
    with pytest.raises(TypeError, match="must be datetimes"):
        utils._time_window_conditions(("2020-01-01", "2020-01-02"), "sample")  # type: ignore


def test_static___partition_where_clause(output_context__static_partition):
    result = utils._partition_where_clause(output_context__static_partition)
    assert result == ("WHERE [sample_field] = ?", ["sample_key"])


def test_static___partition_where_clause_with_quote(
    output_context__static_partition_with_quote,
):
    # the value is bound, never pasted into the SQL
    result = utils._partition_where_clause(output_context__static_partition_with_quote)
    assert result == ("WHERE [sample_field] = ?", ["sample_key'with_quote'"])


def test_time__partition_where_clause(output_context__time_partition):
    result = utils._partition_where_clause(output_context__time_partition)
    assert result == (
        "WHERE [sample_field] >= ? AND [sample_field] < ?",
        [datetime(2020, 1, 1), datetime(2020, 1, 2)],
    )


def test_multi__partition_where_clause(output_context__multi_partition):
    ctx = output_context__multi_partition
    result = utils._partition_where_clause(ctx)
    assert result == (
        "WHERE [date_field] >= ? AND [date_field] < ? AND [static_field] = ?",
        [datetime(2020, 1, 1), datetime(2020, 1, 2), "static_key"],
    )


def test_no_partitions__partition_where_clause(output_context__no_partitions_mock):
    assert utils._partition_where_clause(output_context__no_partitions_mock) == ("", [])


def test_partition_expr_with_space(output_context__static_partition):
    ctx = output_context__static_partition
    ctx.definition_metadata = {"partition_expr": "event date"}
    assert utils._partition_where_clause(ctx) == (
        "WHERE [event date] = ?",
        ["sample_key"],
    )


def test_partition_expr_is_a_column_name_not_sql(output_context__static_partition):
    ctx = output_context__static_partition
    ctx.definition_metadata = {"partition_expr": "CAST(ts AS DATE)"}
    sql, _ = utils._partition_where_clause(ctx)
    assert sql == "WHERE [CAST(ts AS DATE)] = ?"


def test_invalid_partition_expr_raises(output_context__static_partition):
    ctx = output_context__static_partition
    ctx.definition_metadata = {"partition_expr": "a\tb"}
    with pytest.raises(ValueError, match="Invalid partition_expr name"):
        utils._partition_where_clause(ctx)


def test_missing_partition_expr_raises(output_context__static_partition):
    ctx = output_context__static_partition
    ctx.definition_metadata = {}
    with pytest.raises(ValueError, match="partition_expr"):
        utils._partition_where_clause(ctx)


def test_multi_partition_expr_must_be_dict(output_context__multi_partition):
    ctx = output_context__multi_partition
    ctx.definition_metadata = {"partition_expr": "date_field"}
    with pytest.raises(ValueError, match="must be a dict"):
        utils._partition_where_clause(ctx)


_EXISTS = (
    "IF EXISTS (SELECT * FROM INFORMATION_SCHEMA.TABLES "
    "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?) "
)


def test_time__get_cleanup_statement(output_context__time_partition):
    result = utils.get_cleanup_statement(
        "table", "schema", output_context__time_partition
    )
    assert result == (
        _EXISTS
        + "DELETE FROM [schema].[table] WHERE [sample_field] >= ? AND [sample_field] < ?",
        ["schema", "table", datetime(2020, 1, 1), datetime(2020, 1, 2)],
    )


def test_no_partition__get_cleanup_statement(output_context__no_partitions_mock):
    result = utils.get_cleanup_statement(
        "table", "schema", output_context__no_partitions_mock
    )
    assert result == (_EXISTS + "DELETE FROM [schema].[table]", ["schema", "table"])


def test_cleanup_statement_hostile_names(output_context__static_partition):
    hostile = "x'; DROP TABLE dbo.canary; --"
    ctx = output_context__static_partition
    ctx.partition_key = hostile
    sql, params = utils.get_cleanup_statement(hostile, "a]b", ctx)
    assert sql == (
        _EXISTS + "DELETE FROM [a]]b].[x'; DROP TABLE dbo.canary; --] WHERE [sample_field] = ?"
    )
    assert params == ["a]b", hostile, hostile]


def test___get_select_statement(
    output_context__no_partitions_mock, output_context__time_partition
):
    target = "SELECT * FROM [schema].[table]"
    result = utils.get_select_statement(
        "table", "schema", output_context__no_partitions_mock
    )
    assert target == result

    target += (
        " WHERE [sample_field] >= CAST('2020-01-01T00:00:00' AS DATETIME2)"
        " AND [sample_field] < CAST('2020-01-02T00:00:00' AS DATETIME2)"
    )
    result = utils.get_select_statement(
        "table", "schema", output_context__time_partition
    )
    assert target == result


def test_get_select_statement_columns(output_context__no_partitions_mock):
    result = utils.get_select_statement(
        "t", "s", output_context__no_partitions_mock, ["id", "event date", "a]b"]
    )
    assert result == "SELECT [id], [event date], [a]]b] FROM [s].[t]"


@pytest.mark.parametrize("columns", ["id", []])
def test_get_select_statement_columns_must_be_list(
    output_context__no_partitions_mock, columns
):
    with pytest.raises(ValueError, match="Invalid columns"):
        utils.get_select_statement("t", "s", output_context__no_partitions_mock, columns)


def test_get_select_statement_static_value_is_escaped(
    output_context__static_partition_with_quote,
):
    result = utils.get_select_statement(
        "t", "s", output_context__static_partition_with_quote
    )
    assert result == (
        "SELECT * FROM [s].[t] WHERE [sample_field] = N'sample_key''with_quote'''"
    )


def test_get_select_statement_multi(output_context__multi_partition):
    result = utils.get_select_statement("t", "s", output_context__multi_partition)
    assert result == (
        "SELECT * FROM [s].[t] WHERE [date_field] >= CAST('2020-01-01T00:00:00' AS DATETIME2) "
        "AND [date_field] < CAST('2020-01-02T00:00:00' AS DATETIME2) AND [static_field] = N'static_key'"
    )


def test_get_select_statement_hostile_names(output_context__no_partitions_mock):
    with pytest.raises(ValueError, match="Invalid table name"):
        utils.get_select_statement("a\nb", "dbo", output_context__no_partitions_mock)
    result = utils.get_select_statement(
        "x'; DROP TABLE dbo.canary; --", "o'neil", output_context__no_partitions_mock
    )
    assert result == "SELECT * FROM [o'neil].[x'; DROP TABLE dbo.canary; --]"


@pytest.mark.parametrize("sql_type", ["NVARCHAR", "varchar"])
def test_time_window_text_column_compares_as_string(
    output_context__time_partition, sql_type
):
    ctx = output_context__time_partition
    ctx.definition_metadata = {
        "partition_expr": "sample_field",
        "asset_schema": [{"name": "Sample_Field", "type": sql_type, "length": 20}],
    }
    assert utils.get_select_statement("t", "s", ctx) == (
        "SELECT * FROM [s].[t] WHERE [sample_field] >= N'2020-01-01 00:00:00'"
        " AND [sample_field] < N'2020-01-02 00:00:00'"
    )
    _, params = utils.get_cleanup_statement("t", "s", ctx)
    assert params == ["s", "t", "2020-01-01 00:00:00", "2020-01-02 00:00:00"]


def test_time_window_datetime_column_compares_as_datetime(
    output_context__time_partition,
):
    ctx = output_context__time_partition
    ctx.definition_metadata = {
        "partition_expr": "sample_field",
        "asset_schema": [{"name": "sample_field", "type": "DATETIME2"}],
    }
    _, params = utils.get_cleanup_statement("t", "s", ctx)
    assert params == ["s", "t", datetime(2020, 1, 1), datetime(2020, 1, 2)]


def test_multi_partition_expr_missing_dimension(output_context__multi_partition):
    ctx = output_context__multi_partition
    ctx.definition_metadata = {"partition_expr": {"date": "date_field"}}
    with pytest.raises(ValueError, match="no column for dimension 'static'"):
        utils._partition_where_clause(ctx)

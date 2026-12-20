"""Unit tests for the SQL that BCPCore generates. No database needed: a fake
connection records every statement and its bound parameters."""

import re
from contextlib import contextmanager

import pytest

from dagster_mssql_bcp.bcp_core import AssetSchema
from dagster_mssql_bcp.bcp_polars import PolarsBCP

from .offline import make_offline_engine

HOSTILE = "x'; DROP TABLE dbo.canary; --"


class RecordingConnection:
    def __init__(self, rows=None):
        self.calls: list[tuple[str, tuple]] = []
        self.rows = rows or []

    def exec_driver_sql(self, sql, params=()):
        self.calls.append((sql, params))
        return FakeResult(self.rows)


class FakeResult:
    def __init__(self, rows):
        self.rows = rows

    def __iter__(self):
        return iter(self.rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


def squash(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


@pytest.fixture
def config():
    return make_offline_engine(
        database="target db", staging_database="stg]db", password="p"
    ).config


@pytest.fixture
def engine(config):
    return PolarsBCP(config=config)


@pytest.fixture
def connection():
    return RecordingConnection()


def test_set_database(engine, connection):
    engine._set_database(connection, "a]b")
    assert connection.calls == [("USE [a]]b]", ())]


def test_create_schema(engine, connection):
    engine._create_schema(connection, "target db", "o'neil]")
    assert connection.calls[0] == ("USE [target db]", ())
    sql, params = connection.calls[1]
    assert squash(sql) == (
        "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = ?) "
        "BEGIN EXEC(N'CREATE SCHEMA [o''neil]]]') END"
    )
    assert params == ("o'neil]",)


def test_create_table(engine, connection):
    engine._create_table(
        connection, "target db", "a]b", HOSTILE, ["[c] INT", "[d] NVARCHAR(10)"]
    )
    sql, params = connection.calls[0]
    assert squash(sql) == (
        "IF NOT EXISTS (SELECT * FROM [target db].INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?) "
        f"BEGIN CREATE TABLE [target db].[a]]b].[{HOSTILE}] ( [c] INT, [d] NVARCHAR(10) ) END"
    )
    assert params == ("a]b", HOSTILE)


def test_get_sql_columns(engine):
    connection = RecordingConnection(rows=[("a",), ("b",)])
    assert engine._get_sql_columns(connection, "target db", "s", HOSTILE) == ["a", "b"]
    sql, params = connection.calls[0]
    assert squash(sql) == (
        "SELECT COLUMN_NAME FROM [target db].INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION"
    )
    assert params == ("s", HOSTILE)


def test_get_sql_columns_no_table(engine, connection):
    assert engine._get_sql_columns(connection, "db", "s", "t") is None


def test_create_target_tables(engine, connection):
    asset_schema = AssetSchema([{"name": "my col", "type": "INT"}])
    engine._create_target_tables("s", "t", asset_schema, "t_stg", connection)
    statements = [squash(sql) for sql, _ in connection.calls]
    assert "DROP TABLE IF EXISTS [stg]]db].[s].[t_stg]" in statements
    creates = [s for s in statements if "CREATE TABLE" in s]
    assert "CREATE TABLE [stg]]db].[s].[t_stg] ( [my col] INT, [should_process_replacements] BIT )" in creates[0]
    assert "CREATE TABLE [target db].[s].[t] ( [my col] INT )" in creates[1]


def test_validate_bcp_load(engine):
    connection = RecordingConnection(rows=[(3,)])
    assert engine._validate_bcp_load(connection, "a]b", HOSTILE) == 3
    assert connection.calls == [(f"SELECT COUNT(*) FROM [stg]]db].[a]]b].[{HOSTILE}]", ())]


def test_replace_temporary_tab_newline(engine, connection):
    asset_schema = AssetSchema(
        [{"name": "o'neil", "type": "NVARCHAR"}, {"name": "n", "type": "INT"}]
    )
    engine._replace_temporary_tab_newline(connection, "s", "t", asset_schema)
    sql, params = connection.calls[0]
    assert squash(sql) == (
        "UPDATE [stg]]db].[s].[t] SET "
        "[o'neil] = REPLACE(REPLACE([o'neil], N'__NEWLINE__', CHAR(10)), N'__TAB__', CHAR(9)) "
        "WHERE COALESCE([should_process_replacements], 1) = 1"
    )
    assert params == ()


def test_replace_temporary_tab_newline_no_text_columns(engine, connection):
    asset_schema = AssetSchema([{"name": "n", "type": "INT"}])
    engine._replace_temporary_tab_newline(connection, "s", "t", asset_schema)
    assert connection.calls == []


def test_calculate_row_hash(config, connection):
    config.row_hash_column_name = "hash]col"
    engine = PolarsBCP(config=config)
    engine._calculate_row_hash(connection, "s", "t", ["a b", "c]"])
    sql, _ = connection.calls[0]
    assert squash(sql) == (
        "UPDATE [stg]]db].[s].[t] SET [hash]]col] = CONVERT(NVARCHAR(32), HASHBYTES('MD5', "
        "COALESCE(CAST([a b] AS NVARCHAR(MAX)), '') + COALESCE(CAST([c]]] AS NVARCHAR(MAX)), '')), 2)"
    )


def test_insert_and_drop_bcp_table(engine, connection):
    asset_schema = AssetSchema(
        [
            {"name": "id", "type": "BIGINT", "identity": True},
            {"name": "src", "alias": "my col", "type": "INT"},
            {"name": "x", "type": "XML"},
            {"name": "g", "type": "GEOGRAPHY", "srid": 4269},
        ]
    )
    engine._insert_and_drop_bcp_table(connection, "a]b", HOSTILE, "stg", asset_schema)
    insert_sql = squash(connection.calls[0][0])
    assert insert_sql == (
        f"INSERT INTO [target db].[a]]b].[{HOSTILE}] ([my col], [x], [g]) "
        "SELECT [my col] AS [my col], CAST([x] AS XML) AS [x], "
        "GEOGRAPHY::STGeomFromWKB([g], 4269) AS [g] FROM [stg]]db].[a]]b].[stg]"
    )
    assert connection.calls[1] == ("DROP TABLE [stg]]db].[a]]b].[stg]", ())


class TestAddMetaToAssetSchema:
    def test_adds_meta_columns(self, engine):
        schema = AssetSchema([{"name": "a", "type": "INT"}])
        engine._add_meta_to_asset_schema(schema, True, True, True)
        assert schema.get_columns() == ["a", "row_hash", "load_uuid", "load_datetime"]

    def test_custom_load_datetime_column_name(self, config):
        # regression: the datetime check used to look for load_uuid_column_name
        config.load_datetime_column_name = "loaded_at"
        engine = PolarsBCP(config=config)

        schema = AssetSchema(
            [{"name": "a", "type": "INT"}, {"name": "loaded_at", "type": "DATETIME2"}]
        )
        engine._add_meta_to_asset_schema(schema, False, True, False)
        assert schema.get_columns() == ["a", "loaded_at"]

        schema = AssetSchema(
            [{"name": "a", "type": "INT"}, {"name": "load_uuid", "type": "NVARCHAR"}]
        )
        engine._add_meta_to_asset_schema(schema, False, True, True)
        assert schema.get_columns() == ["a", "load_uuid", "loaded_at"]

    def test_meta_columns_compared_ignoring_case(self, engine):
        schema = AssetSchema(
            [
                {"name": "a", "type": "INT"},
                {"name": "ROW_HASH", "type": "NVARCHAR", "length": 200},
                {"name": "Load_UUID", "type": "NVARCHAR", "length": 200},
            ]
        )
        engine._add_meta_to_asset_schema(schema, True, True, True)
        assert schema.get_columns() == ["a", "ROW_HASH", "Load_UUID", "load_datetime"]


class TestLoadBcpValidation:
    """Invalid input raises before anything is sent to the database."""

    @pytest.fixture
    def no_database(self, monkeypatch):
        from dagster_mssql_bcp.bcp_core import bcp_core

        def fail(*args, **kwargs):
            raise AssertionError("connected to the database")

        monkeypatch.setattr(bcp_core, "connect_mssql", fail)

    def test_invalid_uuid(self, engine, no_database):
        with pytest.raises(ValueError, match="Invalid uuid"):
            engine.load_bcp(
                data=None,
                schema="s",
                table="t",
                asset_schema=[{"name": "a", "type": "INT"}],
                uuid=123,  # type: ignore[arg-type]
            )

    @pytest.mark.parametrize(
        "uuid, staging_suffix",
        [
            ("nightly-2024-01-01", "11111111_1111_4111_8111_111111111111"),
            ("1; DROP TABLE dbo.canary", "11111111_1111_4111_8111_111111111111"),
            (
                "ABCDEF00-0000-4000-8000-000000000001",
                "abcdef00_0000_4000_8000_000000000001",
            ),
        ],
    )
    def test_any_string_uuid_is_kept(self, engine, monkeypatch, uuid, staging_suffix):
        """The caller's uuid is stored as given; only the staging table name
        uses a canonical UUID, the caller's when it parses as one."""
        from dagster_mssql_bcp.bcp_core import bcp_core

        monkeypatch.setattr(
            bcp_core, "uuid4", lambda: "11111111-1111-4111-8111-111111111111"
        )
        from contextlib import nullcontext

        import polars as pl

        monkeypatch.setattr(bcp_core, "connect_mssql", lambda *a, **k: nullcontext())
        seen = {}

        def stop(**kwargs):
            seen.update(kwargs)
            raise RuntimeError("stop")

        monkeypatch.setattr(engine, "_pre_bcp_stage", stop)
        with pytest.raises(RuntimeError, match="stop"):
            engine.load_bcp(
                data=pl.DataFrame({"a": [1]}),
                schema="s",
                table="t",
                asset_schema=[{"name": "a", "type": "INT"}],
                uuid=uuid,
            )
        assert seen["uuid"] == uuid
        assert seen["staging_table"] == f"t_staging_{staging_suffix}"

    @pytest.mark.parametrize(
        "schema, table, match",
        [
            ("s", "a\tb", "Invalid table name"),
            ("", "t", "Invalid schema name"),
            ("s", "t" * 128, "Invalid staging table name"),
        ],
    )
    def test_invalid_names(self, engine, no_database, schema, table, match):
        with pytest.raises(ValueError, match=match):
            engine.load_bcp(
                data=None,
                schema=schema,
                table=table,
                asset_schema=[{"name": "a", "type": "INT"}],
            )


def test_replace_format_file_column_names(tmp_path):
    format_file = tmp_path / "format.fmt"
    format_file.write_text(
        "14.0\n"
        "3\n"
        '1       SQLCHAR             0       20      "\\t"   1     my col                       SQL_Latin1_General_CP1_CI_AS\n'
        '2       SQLCHAR             0       12      "\\t"   2     a  b c                       ""\n'
        '3       SQLCHAR             0       12      "\\n"   3     ünï                        ""\n',
        encoding="utf-8",
    )
    PolarsBCP._replace_format_file_column_names(format_file)
    lines = format_file.read_text(encoding="utf-8").splitlines()
    assert lines[:2] == ["14.0", "3"]
    assert [line.split() for line in lines[2:]] == [
        ["1", "SQLCHAR", "0", "20", '"\\t"', "1", "c1", "SQL_Latin1_General_CP1_CI_AS"],
        ["2", "SQLCHAR", "0", "12", '"\\t"', "2", "c2", '""'],
        ["3", "SQLCHAR", "0", "12", '"\\n"', "3", "c3", '""'],
    ]


def test_replace_format_file_column_names_code_page(tmp_path):
    # bcp on Windows writes the file in the system code page, not UTF-8
    format_file = tmp_path / "format.fmt"
    format_file.write_bytes(
        b"14.0\n1\n"
        b'1       SQLCHAR             0       12      "\\n"   1     \xfcn\xef      ""\n'
    )
    PolarsBCP._replace_format_file_column_names(format_file)
    assert format_file.read_bytes().splitlines()[2].split() == [
        b"1", b"SQLCHAR", b"0", b"12", b'"\\n"', b"1", b"c1", b'""'
    ]


class TestMetaColumnNames:
    @pytest.fixture
    def asset_schema(self):
        return AssetSchema(
            [
                {"name": "id", "type": "INT"},
                {"name": "ROW_HASH", "type": "NVARCHAR", "length": 32},
                {"name": "Load_UUID", "type": "NVARCHAR", "length": 200},
            ]
        )

    def test_configured_names(self, engine):
        assert engine._meta_column_names() == {
            "hash": "row_hash",
            "uuid": "load_uuid",
            "datetime": "load_datetime",
        }

    def test_spelled_as_asset_schema(self, engine, asset_schema):
        assert engine._meta_column_names(asset_schema) == {
            "hash": "ROW_HASH",
            "uuid": "Load_UUID",
            "datetime": "load_datetime",
        }

    @pytest.mark.parametrize("framework", ["polars", "pandas"])
    def test_frame_columns_match_asset_schema(self, config, asset_schema, framework):
        import pandas as pd
        import polars as pl

        from dagster_mssql_bcp.bcp_pandas import PandasBCP

        if framework == "polars":
            engine = PolarsBCP(config=config)
            data = pl.LazyFrame({"id": [1]})
        else:
            engine = PandasBCP(config=config)
            data = pd.DataFrame({"id": [1]})

        engine._add_meta_to_asset_schema(asset_schema, True, True, True)
        data = engine._add_meta_columns(
            data,
            uuid_value="u",
            column_names=engine._meta_column_names(asset_schema),
        )
        # failed with KeyError: 'ROW_HASH' when the frame used the config names
        data = engine._filter_columns(data, asset_schema.get_columns(True))
        assert engine._get_frame_columns(data) == [
            "id", "ROW_HASH", "Load_UUID", "load_datetime"
        ]

    def test_row_hash_column_name(self, engine, connection):
        engine._calculate_row_hash(connection, "s", "t", ["id"], "ROW_HASH")
        assert "SET [ROW_HASH] =" in squash(connection.calls[0][0])


class TestMetaColumnsNotHashed:
    def test_matched_meta_columns_left_out_of_hash(self, engine):
        schema = AssetSchema(
            [
                {"name": "id", "type": "BIGINT"},
                {"name": "LOAD_UUID", "type": "NVARCHAR", "length": 200},
                {"name": "load_datetime", "type": "DATETIME2"},
                {"name": "Row_Hash", "type": "NVARCHAR", "length": 32},
            ]
        )
        engine._add_meta_to_asset_schema(schema, True, True, True)
        assert schema.get_hash_columns() == ["id"]

    def test_disabled_meta_column_is_ordinary_data(self, engine):
        # with add_load_uuid off, a load_uuid column is the user's own data
        schema = AssetSchema(
            [
                {"name": "id", "type": "BIGINT"},
                {"name": "load_uuid", "type": "NVARCHAR", "length": 200},
            ]
        )
        engine._add_meta_to_asset_schema(schema, False, False, False)
        assert schema.get_hash_columns() == ["id", "load_uuid"]


class TestBcpErrorReport:
    """When bcp fails, the RuntimeError is raised with the column named, even
    if the platform default encoding cannot decode the files."""

    @pytest.fixture
    def cp1252_default(self, monkeypatch):
        """Make files opened without an encoding decode as cp1252, as on
        Windows."""
        import builtins
        import io
        import pathlib

        real_open = builtins.open

        def open_cp1252(file, mode="r", *args, **kwargs):
            if "b" not in mode and len(args) < 2 and "encoding" not in kwargs:
                kwargs["encoding"] = "cp1252"
            return real_open(file, mode, *args, **kwargs)

        monkeypatch.setattr(builtins, "open", open_cp1252)
        monkeypatch.setattr(io, "open", open_cp1252)
        real_read_text = pathlib.Path.read_text

        def read_text(self, encoding=None, errors=None, *args, **kwargs):
            return real_read_text(self, encoding or "cp1252", errors, *args, **kwargs)

        monkeypatch.setattr(pathlib.Path, "read_text", read_text)

    def run(self, engine, monkeypatch, tmp_path, error_text):
        csv_file = tmp_path / "data.csv"
        # "\u3041" is b"\xe3\x81\x81" in UTF-8; 0x81 is undefined in cp1252
        csv_file.write_bytes("a\t\u3041\n1\tx\n".encode("utf-8"))
        error_file = tmp_path / "error.txt"
        if error_text is not None:
            error_file.write_bytes(error_text.encode("utf-8"))
        from dagster_mssql_bcp.bcp_core import bcp_core

        monkeypatch.setattr(bcp_core, "run_bcp", lambda *a, **k: ("Error", 1))
        with pytest.raises(RuntimeError, match="exit code 1") as error:
            engine._insert_with_bcp(
                "s", "t", csv_file, tmp_path / "format.fmt", error_file
            )
        return str(error.value)

    def test_non_ascii_column_named(
        self, engine, monkeypatch, tmp_path, cp1252_default, caplog
    ):
        import logging

        with caplog.at_level(logging.ERROR):
            message = self.run(
                engine, monkeypatch, tmp_path, "#@ Row 1, Column 2: \u3041\n"
            )
        assert "column name: \u3041" in message
        assert "column name: \u3041" in caplog.text

    def test_missing_error_file(self, engine, monkeypatch, tmp_path):
        self.run(engine, monkeypatch, tmp_path, None)


def test_validate_bcp_load_no_result(engine):
    with pytest.raises(ValueError, match="No result from validation"):
        engine._validate_bcp_load(RecordingConnection(rows=[]), "s", "t", 3)


def test_validate_bcp_load_count_mismatch(engine):
    with pytest.raises(ValueError, match="Validation failed"):
        engine._validate_bcp_load(RecordingConnection(rows=[(2,)]), "s", "t", 3)


def test_validate_bcp_load_matching_count(engine):
    assert engine._validate_bcp_load(RecordingConnection(rows=[(3,)]), "s", "t", 3) == 3


class TestParseAssetSchema:
    def test_unsupported_type(self, engine):
        with pytest.raises(ValueError, match="NOT_A_TYPE"):
            engine._parse_asset_schema("s", "t", [{"name": "a", "type": "NOT_A_TYPE"}])

    def test_not_a_list_or_asset_schema(self, engine):
        """Anything but None, a list or an AssetSchema is rejected without a
        database lookup."""
        with pytest.raises(ValueError, match="No data table"):
            engine._parse_asset_schema("s", "t", {"name": "a", "type": "INT"})

    def test_missing_table_and_no_schema(self, engine, monkeypatch):
        """With no asset schema, a table the lookup doesn't find is an error."""
        from dagster_mssql_bcp.bcp_core import bcp_core

        connection = RecordingConnection(rows=[])

        @contextmanager
        def connect(config, connection_only=False):
            yield connection

        monkeypatch.setattr(bcp_core, "connect_mssql", connect)
        with pytest.raises(ValueError, match="No data table"):
            engine._parse_asset_schema("s", "t", None)
        assert connection.calls[0][1] == ("s", "t")


def test_format_file_with_wrong_bcp_path(tmp_path):
    bcp_path = str(tmp_path / "no_such_bcp")
    engine = make_offline_engine(password="a-secret-password", bcp_path=bcp_path)
    with pytest.raises(FileNotFoundError) as error:
        engine._generate_format_file("s", "t", tmp_path / "f.fmt")
    assert bcp_path in str(error.value)
    assert "a-secret-password" not in str(error.value)
    assert not (tmp_path / "f.fmt").exists()

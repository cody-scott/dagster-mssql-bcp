import os
from contextlib import contextmanager

import pytest
from sqlalchemy import URL, create_engine, text

from dagster_mssql_bcp.bcp_core import asset_schema


class TestAssetSchema:
    @contextmanager
    def connect_mssql(self):
        config = self.get_database_connection()
        connection_url = URL(
            "mssql+pyodbc",
            username=config.get("username"),
            password=config.get("password"),
            host=config.get("host"),
            port=int(config.get("port", "1433")),
            database=config.get("database"),
            query={
                "driver": "ODBC Driver 18 for SQL Server",
                "TrustServerCertificate": "yes",
            },  # type: ignore
        )
        with create_engine(
            connection_url, fast_executemany=True, hide_parameters=True
        ).begin() as conn:
            yield conn

    def get_database_connection(self) -> dict[str, str]:
        db_config = {
            "host": os.getenv("TARGET_DB__HOST", ""),
            "port": os.getenv("TARGET_DB__PORT", "1433"),
            "database": os.getenv("TARGET_DB__DATABASE", ""),
            "username": os.getenv("TARGET_DB__USERNAME", ""),
            "password": os.getenv("TARGET_DB__PASSWORD", ""),
        }

        return db_config

    @pytest.fixture
    def asset_schema_fixture(self):
        return [
            {"name": "a", "type": "BIGINT"},
            {"name": "b", "type": "BIGINT"},
            {"name": "c", "type": "NVARCHAR"},
            {"name": "d", "type": "DECIMAL"},
            {"name": "e", "type": "DATETIME"},
            {"name": "f", "type": "DATETIME2"},
            {"name": "g", "type": "NVARCHAR", "length": 10},
            {"name": "h", "type": "NVARCHAR", "length": 10, "hash": False},
        ]

    def test_get_numeric_column(self, asset_schema_fixture):
        schema = asset_schema.AssetSchema(asset_schema_fixture)
        assert schema.get_numeric_columns() == ["a", "b", "d"]
        schema = asset_schema.AssetSchema(
            [
                {"name": "c", "type": "NVARCHAR"},
            ]
        )

        assert schema.get_numeric_columns() == []

    def test_get_datetime_columns(self, asset_schema_fixture):
        schema = asset_schema.AssetSchema(asset_schema_fixture)
        assert schema.get_datetime_columns() == ["e", "f"]

    def test_columns(self, asset_schema_fixture):
        schema = asset_schema.AssetSchema(asset_schema_fixture)

        result = [
            '[a] BIGINT',
            '[b] BIGINT',
            '[c] NVARCHAR(MAX)',
            '[d] DECIMAL(18, 0)',
            '[e] DATETIME',
            '[f] DATETIME2',
            '[g] NVARCHAR(10)',
            '[h] NVARCHAR(10)',
        ]

        assert schema.get_sql_columns() == result

        schema.add_column({"name": "i", "type": "INT", "identity": True})
        assert schema.get_sql_columns() == result + ['[i] INT IDENTITY(1,1)']

    def test_get_columns(self, asset_schema_fixture):
        schema = asset_schema.AssetSchema(asset_schema_fixture)
        assert schema.get_columns() == ["a", "b", "c", "d", "e", "f", "g", "h"]

        schema = asset_schema.AssetSchema(
            [
                {"name": "a", "type": "BIGINT", "identity": True},
                {"name": "b", "type": "NVARCHAR", "length": 10},
            ]
        )
        assert schema.get_columns() == ["b"]
        assert schema.get_columns(True) == ["a", "b"]

        schema = asset_schema.AssetSchema(
            [
                {"name": "intersection_id", "type": "NVARCHAR", "length": 200},
                {
                    "name": "timestamp",
                    "alias": "data_timestamp",
                    "type": "DATETIME2",
                },
                {
                    "name": "data_timestamp_with_offset",
                    "type": "DATETIMEOFFSET",
                },
                {
                    "name": "class",
                    "type": "NVARCHAR",
                    "length": 100,
                },
                {
                    "name": "crosswalkSide",
                    "type": "NVARCHAR",
                    "length": 100,
                },
                {"name": "direction", "type": "NVARCHAR", "length": 100},
                {"name": "qty", "type": "BIGINT"},
            ]
        )
        assert schema.get_columns() == [
            "intersection_id",
            "data_timestamp",
            "data_timestamp_with_offset",
            "class",
            "crosswalkSide",
            "direction",
            "qty",
        ]

    def test_get_hash_columns(self, asset_schema_fixture):
        schema = asset_schema.AssetSchema(asset_schema_fixture)
        assert schema.get_hash_columns() == ["a", "b", "c", "d", "e", "f", "g"]

        schema = asset_schema.AssetSchema(
            [
                {"name": "a", "type": "BIGINT"},
                {"name": "b", "type": "NVARCHAR", "length": 10, "hash": False},
                {"name": "c", "type": "NVARCHAR", "length": 10, "hash": True},
            ]
        )
        assert schema.get_hash_columns() == ["a", "c"]

    def test_resolve_name(self):
        assert (
            asset_schema.AssetSchema._resolve_name(
                {"name": "a"},
            )
            == "a"
        )
        assert (
            asset_schema.AssetSchema._resolve_name(
                {"name": "b", "alias": "c"},
            )
            == "c"
        )

    def test_rename_columns(self):
        schema = asset_schema.AssetSchema(
            [
                {"name": "a", "alias": "b", "type": "NVARCHAR"},
                {"name": "c", "alias": "d", "type": "NVARCHAR"},
                {"name": "e", "type": "NVARCHAR"},
            ]
        )
        result = schema.get_rename_dict()

        assert result == {"a": "b", "c": "d", "e": "e"}

    def test_eq(self):
        a = asset_schema.AssetSchema([{"name": "a", "type": "BIGINT"}])
        b = asset_schema.AssetSchema([{"name": "a", "type": "BIGINT"}])
        assert a == b

        a = asset_schema.AssetSchema(
            [
                {"name": "a", "type": "BIGINT"},
                {"name": "b", "type": "BIGINT"},
            ]
        )
        b = asset_schema.AssetSchema(
            [
                {"name": "b", "type": "BIGINT"},
                {"name": "a", "type": "BIGINT"},
            ]
        )
        assert a == b

        a = asset_schema.AssetSchema([{"name": "a", "type": "BIGINT"}])
        b = asset_schema.AssetSchema(
            [
                {"name": "b", "type": "BIGINT"},
                {"name": "a", "type": "BIGINT"},
            ]
        )
        assert a != b

    def test_asset_schema_from_db(self):
        expected_schema = asset_schema.AssetSchema(
            [
                {"name": "a", "type": "BIGINT"},
                {"name": "b_1", "type": "NVARCHAR"},
                {"name": "b_2", "type": "NVARCHAR", "length": 10},
                {"name": "b_3", "type": "VARCHAR"},
                {"name": "b_4", "type": "VARCHAR", "length": 10},
                {"name": "c_1", "type": "DECIMAL", "precision": 18, "scale": 0},
                {"name": "c_2", "type": "DECIMAL", "precision": 20, "scale": 0},
                {"name": "c_3", "type": "DECIMAL", "precision": 18, "scale": 1},
                {"name": "c_4", "type": "DECIMAL", "precision": 20, "scale": 1},
                {"name": "d_1", "type": "DATETIME"},
                {"name": "d_2", "type": "DATETIME2"},
                {"name": "d_3", "type": "DATETIMEOFFSET"},
                {"name": "e", "type": "BIT"},
                {"name": "f_1", "type": "NUMERIC", "precision": 18, "scale": 0},
                {"name": "f_2", "type": "NUMERIC", "precision": 20, "scale": 0},
                {"name": "f_3", "type": "NUMERIC", "precision": 18, "scale": 1},
                {"name": "f_4", "type": "NUMERIC", "precision": 20, "scale": 1},
                {"name": "g", "type": "BIT"},
            ]
        )
        schema = "test_asset_schema"
        table = "test_asset_table"

        with self.connect_mssql() as connection:
            create_schema = f"""
            IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = '{schema}')
            BEGIN
                EXEC('CREATE SCHEMA {schema}')
            END
            """

            drop_sql = f"DROP TABLE IF EXISTS {schema}.{table}"

            create_sql = f"""
            CREATE TABLE {schema}.{table} (
                a BIGINT,
                b_1 NVARCHAR(MAX),
                b_2 NVARCHAR(10),
                b_3 VARCHAR(MAX),
                b_4 VARCHAR(10),
                c_1 DECIMAL(18, 0),
                c_2 DECIMAL(20, 0),
                c_3 DECIMAL(18, 1),
                c_4 DECIMAL(20, 1),
                d_1 DATETIME,
                d_2 DATETIME2,
                d_3 DATETIMEOFFSET,
                e BIT,
                f_1 NUMERIC(18, 0),
                f_2 NUMERIC(20, 0),
                f_3 NUMERIC(18, 1),
                f_4 NUMERIC(20, 1),
                g BIT
            )
            """

            connection.execute(text(create_schema))
            connection.execute(text(drop_sql))
            connection.execute(text(create_sql))

        with self.connect_mssql() as connection:
            asset_schema_obj = asset_schema.AssetSchema.get_asset_schema_from_db(
                connection, schema, table
            )
            drop_sql = f"DROP TABLE IF EXISTS {schema}.{table}"
            connection.execute(text(drop_sql))

        assert asset_schema_obj == expected_schema

    def test_get_asset_schema_from_db_binds_values(self):
        # a quote in the name must not break or inject into the lookup
        with self.connect_mssql() as connection:
            result = asset_schema.AssetSchema.get_asset_schema_from_db(
                connection, "dbo", "x' OR 1=1 --"
            )
        assert result is None

    def test_add_column(self):
        schema = asset_schema.AssetSchema(
            [
                {"name": "a", "type": "BIGINT"},
                {"name": "b", "type": "BIGINT"},
                {"name": "c", "type": "NVARCHAR"},
                {"name": "d", "type": "DECIMAL"},
                {"name": "e", "type": "DATETIME"},
                {"name": "f", "type": "DATETIME2"},
                {"name": "g", "type": "NVARCHAR", "length": 10},
                {"name": "h", "type": "NVARCHAR", "length": 10, "hash": False},
            ]
        )

        schema.add_column({"name": "i", "type": "BIGINT"})

        result = [
            '[a] BIGINT',
            '[b] BIGINT',
            '[c] NVARCHAR(MAX)',
            '[d] DECIMAL(18, 0)',
            '[e] DATETIME',
            '[f] DATETIME2',
            '[g] NVARCHAR(10)',
            '[h] NVARCHAR(10)',
            '[i] BIGINT',
        ]

        assert schema.get_sql_columns() == result

    def test_get_identity_columns(self):
        schema = asset_schema.AssetSchema(
            [
                {"name": "a", "type": "BIGINT"},
                {"name": "b", "type": "BIGINT", "identity": True},
            ]
        )

        assert schema.get_identity_columns() == ["b"]

    def test_validate_schema(self):
        good = [
            {"name": "a", "type": "bigint"},
            # {"name": "a", "type": "BIGINT"},
            {"name": "b", "type": "BIGINT", "identity": True},
        ]
        asset_schema.AssetSchema(good)

        duplicate_columns = [
            {"name": "a", "type": "BIGINT"},
            {"name": "a", "type": "BIGINT"},
        ]
        with pytest.raises(ValueError) as ae:
            asset_schema.AssetSchema(duplicate_columns)
        assert "Duplicate column name: a" in str(ae.value)

        duplicate_columns = [
            {"name": "a", "type": "BIGINT"},
            {"name": "b", 'alias': 'a', "type": "BIGINT"},
        ]
        with pytest.raises(ValueError) as ae:
            asset_schema.AssetSchema(duplicate_columns)
        assert "Duplicate column name: b alias as a" in str(ae.value)

        missing_name = [
            {"type": "BIGINT"},
        ]
        with pytest.raises(ValueError) as ae:
            asset_schema.AssetSchema(missing_name)
        assert "Column name not provided for column: {'type': 'BIGINT'}" in str(ae.value)

        missing_type = [
            {"name": "a"},
        ]
        with pytest.raises(ValueError) as ae:
            asset_schema.AssetSchema(missing_type)
        assert "Column type not provided for column: a" in str(ae.value)

        invalid_type = [
            {"name": "a", "type": "INVALID"},
        ]
        with pytest.raises(ValueError) as ae:
            asset_schema.AssetSchema(invalid_type)
        assert "Invalid data type: INVALID" in str(ae.value)


    def test_staging_types(self):
        schema = [
            {'name': 'a', 'type': 'NVARCHAR', 'length': 100},
            {'name': 'b', 'type': 'XML'},
        ]

        asset_schema_obj = asset_schema.AssetSchema(schema)

        assert asset_schema_obj.get_sql_columns() == [
            '[a] NVARCHAR(100)',
            '[b] XML',
        ]
        assert asset_schema_obj.get_sql_columns(True) == [
            '[a] NVARCHAR(100)',
            '[b] VARBINARY(MAX)',
        ]

class TestAssetSchemaValidation:
    def test_empty_schema_rejected(self):
        with pytest.raises(ValueError, match="asset schema is empty"):
            asset_schema.AssetSchema([])

    def test_unknown_key_rejected(self):
        with pytest.raises(ValueError, match="unknown key 'precison'"):
            asset_schema.AssetSchema(
                [{"name": "amount", "type": "DECIMAL", "precison": 18}]
            )

    def test_all_known_keys_accepted(self):
        asset_schema.AssetSchema(
            [
                {
                    "name": "a",
                    "alias": "b",
                    "type": "decimal",
                    "precision": 18,
                    "scale": 2,
                    "pk": True,
                    "hash": False,
                    "identity": False,
                },
                {"name": "g", "type": "GEOGRAPHY", "srid": 4326},
                {"name": "s", "type": "NVARCHAR", "length": "MAX"},
                {"name": "d", "type": "DATETIME2", "datetime_format": "%Y-%m-%d"},
            ]
        )

    def test_non_dict_column_rejected(self):
        with pytest.raises(ValueError, match="must be a dict"):
            asset_schema.AssetSchema(["a"])  # type: ignore[list-item]

    @pytest.mark.parametrize(
        "name",
        ["my table", "a]b", "o'neil", "semi;colon", "ünï", "x'; DROP TABLE t; --"],
    )
    def test_hostile_but_legal_names_accepted(self, name):
        asset_schema.AssetSchema([{"name": name, "type": "INT"}])
        asset_schema.AssetSchema([{"name": "a", "alias": name, "type": "INT"}])

    @pytest.mark.parametrize("name", ["", "a\tb", "a\nb", "a\x00", "a" * 129, 5])
    def test_invalid_name_rejected(self, name):
        with pytest.raises(ValueError, match="Invalid column name"):
            asset_schema.AssetSchema([{"name": name, "type": "INT"}])

    @pytest.mark.parametrize("alias", ["", "a\tb", "a" * 129])
    def test_invalid_alias_rejected(self, alias):
        with pytest.raises(ValueError, match="Invalid column alias name"):
            asset_schema.AssetSchema([{"name": "a", "alias": alias, "type": "INT"}])

    @pytest.mark.parametrize("column_type", ["INVALID", 5, "INT; DROP"])
    def test_invalid_type_rejected(self, column_type):
        with pytest.raises(ValueError, match="Invalid data type"):
            asset_schema.AssetSchema([{"name": "a", "type": column_type}])

    @pytest.mark.parametrize("length", [1, 4000, "MAX", "max"])
    def test_valid_length(self, length):
        asset_schema.AssetSchema([{"name": "a", "type": "NVARCHAR", "length": length}])

    @pytest.mark.parametrize("length", [0, -1, "10", "10); DROP TABLE t; --", 1.5, True])
    def test_invalid_length(self, length):
        with pytest.raises(ValueError, match="Invalid length"):
            asset_schema.AssetSchema(
                [{"name": "a", "type": "NVARCHAR", "length": length}]
            )

    @pytest.mark.parametrize("precision", [1, 18, 38])
    def test_valid_precision(self, precision):
        asset_schema.AssetSchema(
            [{"name": "a", "type": "DECIMAL", "precision": precision}]
        )

    @pytest.mark.parametrize("precision", [0, 39, "18", 18.0, True])
    def test_invalid_precision(self, precision):
        with pytest.raises(ValueError, match="Invalid precision"):
            asset_schema.AssetSchema(
                [{"name": "a", "type": "DECIMAL", "precision": precision}]
            )

    @pytest.mark.parametrize("precision, scale", [(10, 0), (10, 10), (None, 18)])
    def test_valid_scale(self, precision, scale):
        column = {"name": "a", "type": "DECIMAL", "scale": scale}
        if precision is not None:
            column["precision"] = precision
        asset_schema.AssetSchema([column])

    @pytest.mark.parametrize(
        "precision, scale", [(10, 11), (10, -1), (10, "2"), (None, 19), (10, False)]
    )
    def test_invalid_scale(self, precision, scale):
        column = {"name": "a", "type": "DECIMAL", "scale": scale}
        if precision is not None:
            column["precision"] = precision
        with pytest.raises(ValueError, match="Invalid scale"):
            asset_schema.AssetSchema([column])

    def test_srid(self):
        asset_schema.AssetSchema([{"name": "a", "type": "GEOMETRY", "srid": 0}])
        with pytest.raises(ValueError, match="Invalid srid"):
            asset_schema.AssetSchema(
                [{"name": "a", "type": "GEOMETRY", "srid": "4326) --"}]
            )

    @pytest.mark.parametrize("key", ["pk", "hash", "identity"])
    def test_bool_keys(self, key):
        asset_schema.AssetSchema([{"name": "a", "type": "INT", key: True}])
        asset_schema.AssetSchema([{"name": "a", "type": "INT", key: False}])
        with pytest.raises(ValueError, match=f"Invalid {key}"):
            asset_schema.AssetSchema([{"name": "a", "type": "INT", key: "yes"}])
        with pytest.raises(ValueError, match=f"Invalid {key}"):
            asset_schema.AssetSchema([{"name": "a", "type": "INT", key: 1}])

    def test_datetime_format_must_be_string(self):
        with pytest.raises(ValueError, match="Invalid datetime_format"):
            asset_schema.AssetSchema(
                [{"name": "a", "type": "DATETIME2", "datetime_format": 5}]
            )

    def test_add_column_validates(self):
        schema = asset_schema.AssetSchema([{"name": "a", "type": "INT"}])
        with pytest.raises(ValueError, match="Invalid column name"):
            schema.add_column({"name": "b\n", "type": "INT"})
        # the rejected column is not kept
        assert schema.schema == [{"name": "a", "type": "INT"}]
        schema.validate_asset_schema()

    @pytest.mark.parametrize(
        "key", ["alias", "length", "precision", "scale", "srid", "pk", "hash",
                "identity", "datetime_format"],
    )
    def test_optional_key_set_to_none_is_unset(self, key):
        schema = asset_schema.AssetSchema([{"name": "a", "type": "DECIMAL", key: None}])
        assert schema.schema == [{"name": "a", "type": "DECIMAL"}]
        assert schema.get_columns() == ["a"]
        assert schema.get_sql_columns() == ['[a] DECIMAL(18, 0)']

    def test_add_column_drops_unset_keys(self):
        schema = asset_schema.AssetSchema([{"name": "a", "type": "INT"}])
        schema.add_column({"name": "b", "alias": None, "type": "NVARCHAR", "length": None})
        assert schema.get_columns() == ["a", "b"]
        assert schema.get_sql_columns() == ['[a] INT', '[b] NVARCHAR(MAX)']

    @pytest.mark.parametrize("column_type", ["VARCHAR", "NVARCHAR"])
    @pytest.mark.parametrize(
        "length_key",
        [{}, {"length": None}],
        ids=["length_missing", "length_none"],
    )
    def test_text_length_defaults_to_max(self, column_type, length_key):
        schema = asset_schema.AssetSchema(
            [{"name": "a", "type": column_type, **length_key}]
        )
        expected = [f"[a] {column_type}(MAX)"]
        assert schema.get_sql_columns() == expected
        assert schema.get_sql_columns(staging=True) == expected

    @pytest.mark.parametrize(
        "column",
        [
            {"name": "a", "type": "FLOAT", "precision": 53},
            {"name": "a", "type": "DATETIME2", "precision": 7, "scale": 99},
            {"name": "a", "type": "INT", "length": 0},
            {"name": "a", "type": "INT", "srid": "x"},
        ],
    )
    def test_attributes_ignored_for_types_that_do_not_use_them(self, column):
        schema = asset_schema.AssetSchema([column])
        assert schema.get_sql_columns() == [f'[a] {column["type"]}']

    def test_invalid_length_rejected_for_binary(self):
        with pytest.raises(ValueError, match="Invalid length"):
            asset_schema.AssetSchema([{"name": "a", "type": "VARBINARY", "length": 0}])

    def test_sql_columns_with_cast_ignores_type_case(self):
        schema = asset_schema.AssetSchema(
            [
                {"name": "x", "type": "xml"},
                {"name": "g", "type": "geography", "srid": 4326},
            ]
        )
        xml_sql, geo_sql = schema.get_sql_columns_with_cast()
        assert "CAST(" in xml_sql and "AS XML" in xml_sql
        assert geo_sql == "GEOGRAPHY::STGeomFromWKB([g], 4326) AS [g]"


class TestCaseInsensitiveNames:
    def test_names_that_differ_only_in_case_raise(self):
        with pytest.raises(ValueError) as ae:
            asset_schema.AssetSchema(
                [{"name": "A", "type": "INT"}, {"name": "a", "type": "INT"}]
            )
        assert "'A' and 'a' differ only in case" in str(ae.value)

    def test_aliases_are_compared_ignoring_case(self):
        with pytest.raises(ValueError, match="'Col' and 'COL' differ only in case"):
            asset_schema.AssetSchema(
                [
                    {"name": "Col", "type": "INT"},
                    {"name": "other", "alias": "COL", "type": "INT"},
                ]
            )

    def test_casefold_not_just_lower(self):
        # names are compared with str.casefold(), so "ß" matches "SS"
        with pytest.raises(ValueError, match="differ only in case"):
            asset_schema.AssetSchema(
                [{"name": "straße", "type": "INT"}, {"name": "STRASSE", "type": "INT"}]
            )

    def test_add_column_rejects_case_duplicate(self):
        schema = asset_schema.AssetSchema([{"name": "id", "type": "INT"}])
        with pytest.raises(ValueError, match="differ only in case"):
            schema.add_column({"name": "ID", "type": "BIGINT", "identity": True})
        assert schema.get_columns(True) == ["id"]

    def test_distinct_names_still_pass(self):
        schema = asset_schema.AssetSchema(
            [{"name": "a", "type": "INT"}, {"name": "ab", "type": "INT"}]
        )
        assert schema.get_columns() == ["a", "ab"]


class TestQuotedSql:
    def test_sql_columns_are_quoted(self):
        schema = asset_schema.AssetSchema(
            [
                {"name": "my col", "type": "NVARCHAR", "length": 5},
                {"name": "a]b", "type": "DECIMAL", "precision": 10, "scale": 2},
                {"name": "x'; DROP TABLE dbo.canary; --", "type": "VARBINARY"},
            ]
        )
        assert schema.get_sql_columns() == [
            "[my col] NVARCHAR(5)",
            "[a]]b] DECIMAL(10, 2)",
            "[x'; DROP TABLE dbo.canary; --] VARBINARY(MAX)",
        ]
        assert schema.get_sql_columns_with_cast() == [
            "[my col] AS [my col]",
            "[a]]b] AS [a]]b]",
            "[x'; DROP TABLE dbo.canary; --] AS [x'; DROP TABLE dbo.canary; --]",
        ]

    def test_attributes_changed_after_validation_are_rejected(self):
        # the SQL is built from validated values only, even if the schema
        # list is changed after it was checked
        schema = asset_schema.AssetSchema([{"name": "a", "type": "NVARCHAR"}])
        schema.schema[0]["length"] = "10); DROP TABLE dbo.canary; --"
        with pytest.raises(ValueError, match="Invalid length"):
            schema.get_sql_columns()

        schema = asset_schema.AssetSchema([{"name": "a", "type": "INT"}])
        schema.schema[0]["type"] = "INT; DROP TABLE dbo.canary"
        with pytest.raises(ValueError, match="Invalid data type"):
            schema.get_sql_columns()

        schema = asset_schema.AssetSchema([{"name": "g", "type": "GEOGRAPHY"}])
        schema.schema[0]["srid"] = "4326) --"
        with pytest.raises(ValueError, match="Invalid srid"):
            schema.get_sql_columns_with_cast()

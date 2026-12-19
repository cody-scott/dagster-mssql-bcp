import copy
from typing import ClassVar

from sqlalchemy import Connection

from .mssql_connection import execute_sql
from .sql_safety import quote_identifier, validate_identifier


class AssetSchema:
    datetime_column_types: ClassVar[list[str]] = [
        "DATETIME2",
        "DATETIME",
        "DATETIMEOFFSET",
        "DATE",
        "TIME",
    ]
    text_column_types: ClassVar[list[str]] = ["VARCHAR", "NVARCHAR"]
    bool_column_types: ClassVar[list[str]] = ["BIT"]
    int_column_types: ClassVar[list[str]] = ["BIGINT", "INT", "SMALLINT"]
    float_column_types: ClassVar[list[str]] = ["FLOAT"]
    decimal_column_types: ClassVar[list[str]] = ["NUMERIC", "DECIMAL"]
    money_column_types: ClassVar[list[str]] = ["MONEY"]
    xml_column_types: ClassVar[list[str]] = ["XML"]
    binary_column_types: ClassVar[list[str]] = ['BINARY', 'VARBINARY']
    geography_column_types: ClassVar[list[str]] = ['GEOGRAPHY']
    geometry_column_types: ClassVar[list[str]] = ['GEOMETRY']

    number_column_types = (
        int_column_types
        + float_column_types
        + decimal_column_types
        + money_column_types
        + bool_column_types
    )

    geo_columns = (
        geometry_column_types +
        geography_column_types
    )

    _recastable_columns = (
        xml_column_types
    )

    allowed_types = (
        text_column_types
        + datetime_column_types
        + bool_column_types
        + int_column_types
        + float_column_types
        + decimal_column_types
        + money_column_types
        + xml_column_types
        + binary_column_types
        + geography_column_types
        + geometry_column_types
    )

    _stage_as_binary = (
        xml_column_types +
        geography_column_types +
        geometry_column_types
    )

    def __init__(self, schema: list[dict]):
        self.schema = [self._drop_unset_keys(copy.deepcopy(_)) for _ in schema]
        self.validate_asset_schema()

    @classmethod
    def _drop_unset_keys(cls, column):
        """An optional key set to None means the same as leaving it out."""
        if not isinstance(column, dict):
            return column  # rejected by _validate_column
        return {
            k: v
            for k, v in column.items()
            if not (v is None and k in cls._optional_keys)
        }

    def __eq__(self, value: "AssetSchema") -> bool:
        for _ in self.schema:
            if _ not in value.schema:
                return False

        for _ in value.schema:
            if _ not in self.schema:
                return False
        return True

    allowed_keys: ClassVar[frozenset[str]] = frozenset(
        {
            "name",
            "alias",
            "type",
            "length",
            "precision",
            "scale",
            "srid",
            "pk",
            "hash",
            "identity",
            "datetime_format",
        }
    )
    _optional_keys: ClassVar[frozenset[str]] = allowed_keys - {"name", "type"}
    _bool_keys: ClassVar[tuple[str, ...]] = ("pk", "hash", "identity")

    @staticmethod
    def _is_int(value) -> bool:
        # bool is a subclass of int, but True is not a valid length
        return isinstance(value, int) and not isinstance(value, bool)

    @classmethod
    def _validate_column(cls, column) -> None:
        if not isinstance(column, dict):
            # ValueError, not TypeError: every asset schema error is a ValueError
            raise ValueError(f"Asset schema column must be a dict, got: {column!r}")  # noqa: TRY004

        unknown = sorted(str(k) for k in column if k not in cls.allowed_keys)
        if unknown:
            raise ValueError(
                f"Asset schema column {column.get('name')!r} has unknown key "
                + ", ".join(repr(k) for k in unknown)
            )

        if column.get("name") is None:
            raise ValueError(f"Column name not provided for column: {column}")
        name = validate_identifier(column["name"], "column")

        if "alias" in column:
            validate_identifier(column["alias"], "column alias")

        column_type = column.get("type")
        if column_type is None:
            raise ValueError(f"Column type not provided for column: {name}")
        if not isinstance(column_type, str) or column_type.upper() not in cls.allowed_types:
            raise ValueError(f"Invalid data type: {column_type}")
        column_type = column_type.upper()

        # length, precision, scale and srid are only checked for the types
        # that use them; for any other type they are ignored, as documented
        if "length" in column and column_type in (
            cls.text_column_types + cls.binary_column_types
        ):
            length = column["length"]
            is_max = isinstance(length, str) and length.upper() == "MAX"
            if not is_max and not (cls._is_int(length) and length > 0):
                raise ValueError(
                    f"Invalid length {length!r} for column {name!r}: "
                    "must be an int greater than 0 or 'MAX'"
                )

        if column_type in cls.decimal_column_types:
            cls._validate_precision_and_scale(column, name)

        if (
            "srid" in column
            and column_type in cls.geo_columns
            and not cls._is_int(column["srid"])
        ):
            raise ValueError(
                f"Invalid srid {column['srid']!r} for column {name!r}: must be an int"
            )

        for key in cls._bool_keys:
            if key in column and not isinstance(column[key], bool):
                raise ValueError(
                    f"Invalid {key} {column[key]!r} for column {name!r}: must be a bool"
                )

        if "datetime_format" in column and not isinstance(column["datetime_format"], str):
            raise ValueError(
                f"Invalid datetime_format {column['datetime_format']!r} "
                f"for column {name!r}: must be a string"
            )

    @classmethod
    def _validate_precision_and_scale(cls, column: dict, name: str) -> None:
        precision = column.get("precision")
        if "precision" in column and not (
            cls._is_int(precision) and 1 <= precision <= 38
        ):
            raise ValueError(
                f"Invalid precision {precision!r} for column {name!r}: "
                "must be an int from 1 to 38"
            )

        if "scale" in column:
            scale = column["scale"]
            # default precision is 18, see get_sql_columns_as_dict
            max_scale = precision if precision is not None else 18
            if not (cls._is_int(scale) and 0 <= scale <= max_scale):
                raise ValueError(
                    f"Invalid scale {scale!r} for column {name!r}: "
                    f"must be an int from 0 to precision ({max_scale})"
                )

    def validate_asset_schema(self):
        """Validates the asset schema:

        the schema is not empty
        every column only uses known keys, with values of the right type
        every column has a valid name (and alias) and a supported type
        all columns have a unique name (after aliasing), ignoring case
        """
        if len(self.schema) == 0:
            raise ValueError("asset schema is empty")

        # keyed by casefolded name: SQL Server's default collation is case
        # insensitive, so "A" and "a" are the same column there
        columns: dict[str, str] = {}
        for column in self.schema:
            self._validate_column(column)
            alias_name = column.get("alias")
            column_name = self._resolve_name(column)
            folded = column_name.casefold()

            if folded in columns:
                existing = columns[folded]
                if existing == column_name:
                    msg = f"Duplicate column name: {column['name']}"
                    if alias_name:
                        msg += f" alias as {alias_name}"
                else:
                    msg = (
                        f"Duplicate column name: {existing!r} and {column_name!r} "
                        "differ only in case, and SQL Server treats them as the "
                        "same column"
                    )
                raise ValueError(msg)

            columns[folded] = column_name

    @staticmethod
    def _resolve_name(column: dict) -> str:
        """Resolve a columns name as either the alias or name, if no alias provided"""
        return column.get("alias", column["name"])

    @staticmethod
    def _resolve_type(column: dict) -> str:
        """Returns the SQL type of column"""
        return column["type"].upper()
    
    def get_datetime_format(self, column):
        for _ in self.schema:
            if _.get('name') == column:
                return _.get('datetime_format')


    def get_source_columns(self):
        """Returns a list of columns by their source names."""
        return [column["name"] for column in self.schema]

    def get_columns(self, include_identity=False):
        """Return the columns from the schema. Default does not include columns flagged as `identity`"""
        result = []
        for column in self.schema:
            if column.get("identity", False) is True and not include_identity:
                continue
            column_name = self._resolve_name(column)
            result.append(f"{column_name}")
        return result

    def get_hash_columns(self):
        results = [
            self._resolve_name(column)
            for column in self.schema
            if column.get("hash", True) is True and column.get('identity', False) is False
        ]
        return results

    def get_text_columns(self):
        return [
            self._resolve_name(column)
            for column in self.schema
            if self._resolve_type(column) in self.text_column_types
        ]

    def get_datetime_columns(self):
        return [
            self._resolve_name(column)
            for column in self.schema
            if self._resolve_type(column) in self.datetime_column_types
        ]

    def get_datetime_columns_as_source(self):
        return [
            column["name"]
            for column in self.schema
            if self._resolve_type(column) in self.datetime_column_types
        ]
        

    def get_numeric_columns(self) -> list[str]:
        ident_cols = self.get_identity_columns()
        return [
            self._resolve_name(column)
            for column in self.schema
            if self._resolve_type(column) in self.number_column_types
            and self._resolve_name(column) not in ident_cols
        ]

    def get_identity_columns(self) -> list[str]:
        return [
            self._resolve_name(column)
            for column in self.schema
            if column.get("identity", False) is True
        ]

    def get_sql_columns_with_cast(self, include_identity=False) -> list[str]:
        result = []
        for column in self.schema:
            if column.get("identity", False) is True and not include_identity:
                continue

            column_name = quote_identifier(self._resolve_name(column), "column")
            column_type = self._checked_type(column)
            if column_type in self._recastable_columns:
                result.append(f"CAST({column_name} AS {column_type}) AS {column_name}")
            elif column_type in self.geo_columns:
                srid = self._checked_int(column.get("srid", 4326), "srid")
                result.append(
                    f"{column_type}::STGeomFromWKB({column_name}, {srid}) AS {column_name}"
                )
            else:
                result.append(f"{column_name} AS {column_name}")
        return result

    def _checked_type(self, column: dict) -> str:
        """The column's SQL type, from the allowlist only."""
        column_type = self._resolve_type(column)
        if column_type not in self.allowed_types:
            raise ValueError(f"Invalid data type: {column_type}")
        return column_type

    @classmethod
    def _checked_int(cls, value, key: str) -> int:
        """``value`` as an int, for the numbers put into type declarations."""
        if not cls._is_int(value):
            raise ValueError(f"Invalid {key} {value!r}: must be an int")
        return int(value)

    @classmethod
    def _checked_length(cls, value) -> str:
        if isinstance(value, str) and value.upper() == "MAX":
            return "MAX"
        length = cls._checked_int(value, "length")
        if length <= 0:
            raise ValueError(f"Invalid length {value!r}: must be greater than 0")
        return str(length)

    def get_sql_columns_as_dict(self, staging: bool | None = None) -> list[dict[str, str]]:
        if staging is None:
            staging = False

        columns = []
        for column in self.schema:
            column_name = self._resolve_name(column)
            data = column
            data_type = self._checked_type(data)

            # for staging override typing
            if staging and data_type in self._stage_as_binary:
                data_type = "VARBINARY"

            if data_type in (self.text_column_types + self.binary_column_types):
                length = self._checked_length(data.get("length", "MAX"))
                to_add_type = f"{data_type}({length})"

            elif data_type in self.decimal_column_types:
                precision = self._checked_int(data.get("precision", 18), "precision")
                scale = self._checked_int(data.get("scale", 0), "scale")
                to_add_type = f"{data_type}({precision}, {scale})"

            else:
                to_add_type = f"{data_type}"

            if data.get("identity", False):
                to_add_type += " IDENTITY(1,1)"

            columns.append({
                'name': column_name,
                'type': to_add_type
            })

        return columns

    def get_sql_columns(self, staging: bool | None = None) -> list[str]:
        """Column definitions for ``CREATE TABLE``, e.g. ``[my col] NVARCHAR(20)``."""
        cols = self.get_sql_columns_as_dict(staging=staging)

        return [f"{quote_identifier(_['name'], 'column')} {_['type']}" for _ in cols]

    def get_rename_dict(self) -> dict[str, str]:
        return {column["name"]: self._resolve_name(column) for column in self.schema}

    @staticmethod
    def get_asset_schema_from_db(
        connection: Connection, schema: str, table: str, exclude_columns: list[str] | None = None
    ) -> "AssetSchema | None":
        validate_identifier(schema, "schema")
        validate_identifier(table, "table")
        excluded = {_.casefold() for _ in (exclude_columns or [])}
        sql_logic = """
        SELECT 
            column_name,
            data_type,
            character_maximum_length,
            numeric_precision,
            numeric_scale
        FROM 
            INFORMATION_SCHEMA.columns
        WHERE table_schema = ? and TABLE_NAME = ?
        ORDER BY ordinal_position
        """

        cursor = execute_sql(connection, sql_logic, (schema, table))
        result = cursor.fetchall()
        if len(result) == 0:
            return None

        result_schema = []

        for column in result:
            column_name, data_type, str_length, precision, scale = column

            if column_name.casefold() in excluded:
                continue

            data_type = data_type.upper()
            base_result = {
                "name": column_name,
                "type": data_type.upper(),
            }

            if data_type in AssetSchema.text_column_types:
                if str_length is not None and str_length != -1:
                    base_result["length"] = str_length
            elif data_type in AssetSchema.decimal_column_types:
                if precision is not None:
                    base_result["precision"] = precision
                if scale is not None:
                    base_result["scale"] = scale
            elif data_type in AssetSchema.binary_column_types:
                if str_length is not None and str_length != -1:
                    base_result["length"] = str_length
                else:
                    base_result["length"] = 'MAX'

            result_schema.append(base_result)

        if len(result_schema) == 0:
            # only excluded columns (or none at all); same as no table
            return None

        return AssetSchema(result_schema)

    def exclude_from_hash(self, name: str) -> None:
        """Set ``hash: False`` on the column named ``name``, compared ignoring case."""
        for column in self.schema:
            if self._resolve_name(column).casefold() == name.casefold():
                column["hash"] = False

    def add_column(self, column: dict):
        # validate before changing self.schema, so a rejected column is not kept
        AssetSchema(self.schema + [column])
        self.schema.append(self._drop_unset_keys(copy.deepcopy(column)))

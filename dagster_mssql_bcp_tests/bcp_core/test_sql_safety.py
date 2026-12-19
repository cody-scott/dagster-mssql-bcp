import uuid
from datetime import date, datetime, timedelta, timezone

import pytest

from dagster_mssql_bcp.bcp_core.sql_safety import (
    naive_datetime,
    quote_identifier,
    quote_qualified,
    quote_string_literal,
    render_literal,
    validate_identifier,
    validate_uuid,
)


@pytest.mark.parametrize(
    "name, expected",
    [
        ("plain", "[plain]"),
        ("a]b", "[a]]b]"),
        ("]]", "[]]]]]"),
        ("[a", "[[a]"),
        ("o'neil", "[o'neil]"),
        ("semi;colon", "[semi;colon]"),
        ("my table", "[my table]"),
        ("ünï", "[ünï]"),
        ("x'; DROP TABLE dbo.t; --", "[x'; DROP TABLE dbo.t; --]"),
        ("a].[b", "[a]].[b]"),
    ],
)
def test_quote_identifier(name, expected):
    assert quote_identifier(name, "table") == expected


@pytest.mark.parametrize(
    "name, reason",
    [
        ("", "is empty"),
        ("a" * 129, "longer than 128 characters"),
        ("a\tb", "contains a control character"),
        ("a\nb", "contains a control character"),
        ("a\rb", "contains a control character"),
        ("a\x7fb", "contains a control character"),
        ("a\x00b", "contains a NUL character"),
        ("a\u2028b", "contains a line separator"),
        ("a\u2029b", "contains a paragraph separator"),
        ("adm\u202ein", "contains an invisible formatting character"),
        ("a\u200bb", "contains an invisible formatting character"),
        ("\ufeffa", "contains an invisible formatting character"),
        ("a\ud800b", "contains a lone surrogate"),
        (None, "must be a string"),
        (1, "must be a string"),
    ],
)
def test_validate_identifier_rejects(name, reason):
    with pytest.raises(ValueError) as exc:
        validate_identifier(name, "table")  # type: ignore[arg-type]
    assert str(exc.value).startswith("Invalid table name")
    assert reason in str(exc.value)


@pytest.mark.parametrize(
    "name",
    [
        "\U0001f468\u200d\U0001f469\u200d\U0001f467",  # family emoji, joined by ZWJ
        "\u0645\u06cc\u200c\u062e\u0648\u0627\u0645",  # Persian word with ZWNJ
        "\U0001f600",
    ],
)
def test_validate_identifier_allows_joiners_and_emoji(name):
    assert validate_identifier(name, "table") == name


def test_validate_identifier_error_message():
    with pytest.raises(ValueError, match=r"^Invalid table name 'a\\tb': contains a control character$"):
        validate_identifier("a\tb", "table")


def test_quote_identifier_rejects_before_quoting():
    with pytest.raises(ValueError, match="Invalid column name"):
        quote_identifier("a\x00", "column")


def test_identifier_length_limit():
    assert validate_identifier("a" * 128, "column") == "a" * 128
    # astral characters are 2 UTF-16 code units, which is how sysname counts
    assert validate_identifier("😀" * 64, "column") == "😀" * 64
    with pytest.raises(ValueError, match="longer than 128"):
        validate_identifier("😀" * 65, "column")


def test_quote_qualified():
    assert quote_qualified("db", "dbo", "t") == "[db].[dbo].[t]"
    assert quote_qualified("dbo", "a]b") == "[dbo].[a]]b]"
    assert quote_qualified(("dbo", "schema"), ("t", "table")) == "[dbo].[t]"


def test_quote_qualified_names_the_bad_part():
    with pytest.raises(ValueError, match="Invalid schema name"):
        quote_qualified(("", "schema"), ("t", "table"))
    with pytest.raises(ValueError):
        quote_qualified()


def test_validate_uuid_accepts():
    value = uuid.uuid4()
    assert validate_uuid(str(value)) == str(value)
    assert validate_uuid(value) == str(value)
    assert validate_uuid(str(value).upper()) == str(value)


@pytest.mark.parametrize("value", ["x'; --", "", "not-a-uuid", None, 123])
def test_validate_uuid_rejects(value):
    with pytest.raises(ValueError, match="Invalid uuid"):
        validate_uuid(value)  # type: ignore[arg-type]


def test_quote_string_literal():
    assert quote_string_literal("abc") == "N'abc'"
    assert quote_string_literal("o'neil") == "N'o''neil'"
    assert quote_string_literal("x'; DROP TABLE dbo.canary; --") == (
        "N'x''; DROP TABLE dbo.canary; --'"
    )
    assert quote_string_literal("") == "N''"
    assert quote_string_literal("ünï") == "N'ünï'"


def test_quote_string_literal_rejects_nul_and_non_strings():
    with pytest.raises(ValueError, match="NUL"):
        quote_string_literal("a\x00b")
    with pytest.raises(TypeError):
        quote_string_literal(1)  # type: ignore


def test_render_literal_datetime():
    assert render_literal(datetime(2020, 1, 2, 3, 4, 5)) == "CAST('2020-01-02T03:04:05' AS DATETIME2)"
    assert render_literal(datetime(2020, 1, 2, 3, 4, 5, 6)) == (
        "CAST('2020-01-02T03:04:05.000006' AS DATETIME2)"
    )


def test_render_literal_datetime_drops_time_zone():
    value = datetime(2020, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=-5)))
    assert render_literal(value) == "CAST('2020-01-02T03:04:05' AS DATETIME2)"


def test_render_literal_string():
    assert render_literal("a_b") == "N'a_b'"
    assert render_literal("it's") == "N'it''s'"


@pytest.mark.parametrize("value", [1, 1.5, None, b"x", date(2020, 1, 1)])
def test_render_literal_rejects_other_types(value):
    with pytest.raises(TypeError):
        render_literal(value)  # type: ignore


def test_naive_datetime():
    value = datetime(2020, 1, 2, 3, tzinfo=timezone.utc)
    assert naive_datetime(value) == datetime(2020, 1, 2, 3)
    assert naive_datetime(value).tzinfo is None

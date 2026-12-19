import uuid

import pytest

from dagster_mssql_bcp.bcp_core.sql_safety import (
    quote_identifier,
    quote_qualified,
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

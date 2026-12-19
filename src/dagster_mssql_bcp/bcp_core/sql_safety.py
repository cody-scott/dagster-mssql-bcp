"""Helpers that make names and values safe to put into SQL Server statements.

Every identifier (database, schema, table, column) is validated and then
bracket-quoted the way T-SQL ``QUOTENAME`` does it: wrapped in ``[`` and ``]``
with any ``]`` inside the name doubled. Any other legal SQL Server name is
accepted, including names with spaces, quotes, semicolons and non-ASCII
characters.
"""

from __future__ import annotations

import unicodedata
import uuid as _uuid

# SQL Server identifiers are ``sysname``, i.e. ``nvarchar(128)``.
MAX_IDENTIFIER_LENGTH = 128

# Unicode categories that are never allowed in a name: control characters,
# line and paragraph separators, lone surrogates, and invisible format
# characters (bidi overrides, zero-width space, byte order mark...).
_REJECTED_CATEGORIES = {
    "Cc": "a control character",
    "Zl": "a line separator",
    "Zp": "a paragraph separator",
    "Cs": "a lone surrogate",
    "Cf": "an invisible formatting character",
}
# Format characters that real names need: zero-width non-joiner (Persian,
# Indic scripts) and zero-width joiner (emoji sequences).
_ALLOWED_FORMAT_CHARACTERS = {"\u200c", "\u200d"}


def _utf16_length(value: str) -> int:
    """Length in UTF-16 code units, which is how ``nvarchar`` counts."""
    return len(value.encode("utf-16-le")) // 2


def validate_identifier(name: str, kind: str = "identifier") -> str:
    """Validate a SQL Server identifier and return it unchanged.

    Raises ``ValueError`` naming ``kind`` (``table``, ``schema``, ``column``...)
    when the name is not a string, is empty, is longer than 128 characters,
    or contains a NUL or any other control character (tab and newline
    included), a line or paragraph separator, a lone surrogate, or an
    invisible formatting character such as a bidi override or zero-width
    space. Zero-width joiner and non-joiner are allowed.
    """
    if not isinstance(name, str):
        # ValueError, not TypeError: pydantic validators only convert ValueError
        raise ValueError(f"Invalid {kind} name {name!r}: must be a string")  # noqa: TRY004
    if name == "":
        raise ValueError(f"Invalid {kind} name {name!r}: is empty")
    # check characters first: a lone surrogate cannot be encoded to UTF-16
    for char in name:
        if char == "\x00":
            raise ValueError(f"Invalid {kind} name {name!r}: contains a NUL character")
        category = unicodedata.category(char)
        if category in _REJECTED_CATEGORIES and char not in _ALLOWED_FORMAT_CHARACTERS:
            raise ValueError(
                f"Invalid {kind} name {name!r}: contains "
                f"{_REJECTED_CATEGORIES[category]}"
            )
    if _utf16_length(name) > MAX_IDENTIFIER_LENGTH:
        raise ValueError(
            f"Invalid {kind} name {name!r}: longer than "
            f"{MAX_IDENTIFIER_LENGTH} characters"
        )
    return name


def quote_identifier(name: str, kind: str = "identifier") -> str:
    """Validate ``name`` and return it bracket-quoted, e.g. ``a]b`` -> ``[a]]b]``."""
    validate_identifier(name, kind)
    return "[" + name.replace("]", "]]") + "]"


def quote_qualified(*parts: str | tuple[str, str]) -> str:
    """Quote and join a multi-part name, e.g. ``[db].[schema].[table]``.

    Each part is either a name or a ``(name, kind)`` tuple; ``kind`` is used
    in the error message when the part is invalid.
    """
    if not parts:
        raise ValueError("quote_qualified needs at least one name part")
    quoted = []
    for part in parts:
        if isinstance(part, tuple):
            name, kind = part
        else:
            name, kind = part, "identifier"
        quoted.append(quote_identifier(name, kind))
    return ".".join(quoted)


def validate_uuid(value: str | _uuid.UUID) -> str:
    """Return ``value`` as a canonical UUID string, or raise ``ValueError``."""
    if isinstance(value, _uuid.UUID):
        return str(value)
    if not isinstance(value, str):
        raise ValueError(f"Invalid uuid {value!r}: must be a string")  # noqa: TRY004
    try:
        return str(_uuid.UUID(value))
    except ValueError:
        raise ValueError(f"Invalid uuid {value!r}: not a valid UUID") from None

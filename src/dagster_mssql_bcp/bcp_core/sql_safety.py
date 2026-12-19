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


def _utf16_length(value: str) -> int:
    """Length in UTF-16 code units, which is how ``nvarchar`` counts."""
    return len(value.encode("utf-16-le")) // 2


def validate_identifier(name: str, kind: str = "identifier") -> str:
    """Validate a SQL Server identifier and return it unchanged.

    Raises ``ValueError`` naming ``kind`` (``table``, ``schema``, ``column``...)
    when the name is not a string, is empty, is longer than 128 characters,
    or contains a NUL or any other control character (tab and newline included).
    """
    if not isinstance(name, str):
        # ValueError, not TypeError: pydantic validators only convert ValueError
        raise ValueError(f"Invalid {kind} name {name!r}: must be a string")  # noqa: TRY004
    if name == "":
        raise ValueError(f"Invalid {kind} name {name!r}: is empty")
    if _utf16_length(name) > MAX_IDENTIFIER_LENGTH:
        raise ValueError(
            f"Invalid {kind} name {name!r}: longer than "
            f"{MAX_IDENTIFIER_LENGTH} characters"
        )
    for char in name:
        if char == "\x00":
            raise ValueError(f"Invalid {kind} name {name!r}: contains a NUL character")
        if unicodedata.category(char) == "Cc":
            raise ValueError(
                f"Invalid {kind} name {name!r}: contains a control character"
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

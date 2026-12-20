"""Hide passwords in text that is logged or raised."""

from __future__ import annotations

import re
from collections.abc import Iterable
from urllib.parse import quote, quote_plus

REDACTED = "*****"

# what SQLAlchemy's URL.render_as_string leaves unquoted in a password
SQLALCHEMY_PASSWORD_SAFE = " +"

_PERCENT_ESCAPE = re.compile(r"%[0-9A-F]{2}")


def usable_secrets(secrets: Iterable[str]) -> list[str]:
    # an empty secret would match everywhere; longest first, so a secret that
    # contains another is replaced whole
    return sorted({s for s in secrets if s}, key=len, reverse=True)


def redact_text(text: str, secrets: Iterable[str]) -> str:
    """Return ``text`` with every occurrence of each secret replaced."""
    for secret in usable_secrets(secrets):
        text = text.replace(secret, REDACTED)
    return text


def password_forms(password: str | None) -> list[str]:
    """``password`` in every form a driver might echo it, so each is redacted.

    The forms are: as written; as SQLAlchemy quotes it in a URI; as
    ``quote`` (``%20`` for a space, with and without ``/`` kept) and
    ``quote_plus`` quote it; each percent-quoted form with lowercase escapes;
    as an ODBC ``PWD={...}`` value, where ``}`` is doubled; and as ``repr``
    escapes it.
    """
    if not password:
        return []
    quoted = [
        quote(password, safe=SQLALCHEMY_PASSWORD_SAFE),
        quote(password),
        quote(password, safe=""),
        quote_plus(password),
    ]
    lowercase = [
        _PERCENT_ESCAPE.sub(lambda match: match.group(0).lower(), form)
        for form in quoted
    ]
    forms = [
        password,
        *quoted,
        *lowercase,
        password.replace("}", "}}"),
        repr(password)[1:-1],
    ]
    return list(dict.fromkeys(forms))

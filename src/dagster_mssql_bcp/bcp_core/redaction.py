"""Hide passwords in text that is logged or raised."""

from __future__ import annotations

import copy
import re
from collections.abc import Iterable, Iterator
from urllib.parse import quote, quote_plus

REDACTED = "*****"

# what SQLAlchemy's URL.render_as_string leaves unquoted in a password
SQLALCHEMY_PASSWORD_SAFE = " +"

_PERCENT_ESCAPE = re.compile(r"%[0-9A-F]{2}")


def usable_secrets(secrets: Iterable[str]) -> list[str]:
    """The non-empty secrets, longest first.

    An empty secret would match everywhere, and longest first means a secret
    that contains another is replaced whole.
    """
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


# how deep exceptions held inside an exception (such as SQLAlchemy's ``orig``)
# are copied; anything deeper falls back to a RuntimeError
_MAX_DEPTH = 5


def redact_exception(error: BaseException, secrets: Iterable[str]) -> BaseException:
    """A copy of ``error`` with each secret replaced in its text.

    The copy keeps the type of ``error``, so code that catches that type still
    does. Its args and attributes are redacted, recursively for exceptions it
    holds, such as the driver error in SQLAlchemy's ``orig``. Its traceback,
    cause and context are not copied. If ``error`` can't be copied, or the
    copy's text still contains a secret (an exception whose message is not
    built from its args and attributes), a ``RuntimeError`` naming the
    original type, with the redacted message, is returned instead.
    """
    secrets = usable_secrets(secrets)
    redacted = _safe_copy(error, secrets)
    if redacted is not None:
        return redacted
    try:
        message = str(error)
    except Exception:  # noqa: BLE001 - an unprintable error still gets raised
        message = "<message could not be read>"
    return RuntimeError(redact_text(f"{type(error).__name__}: {message}", secrets))


def _safe_copy(error: BaseException, secrets: list[str]) -> BaseException | None:
    """The redacted copy, or ``None`` if it can't be made or still leaks."""
    try:
        redacted = _redacted_copy(error, secrets, depth=0)
        leaks = any(secret in text for text in _texts(redacted) for secret in secrets)
    except Exception:  # noqa: BLE001 - any failure to copy falls back
        return None
    return None if leaks else redacted


def _redacted_copy(error: BaseException, secrets: list[str], depth: int) -> BaseException:
    if depth > _MAX_DEPTH:
        raise RecursionError("exceptions nested too deeply to redact")
    redacted = copy.copy(error)
    redacted.args = _redact_value(error.args, secrets, depth)
    for name, value in vars(error).items():
        setattr(redacted, name, _redact_value(value, secrets, depth))
    return redacted


def _redact_value(value, secrets: list[str], depth: int):
    if isinstance(value, str):
        return redact_text(value, secrets)
    if isinstance(value, BaseException):
        return _redacted_copy(value, secrets, depth + 1)
    if isinstance(value, (tuple, list)):
        return type(value)(_redact_value(item, secrets, depth) for item in value)
    if isinstance(value, dict):
        return {key: _redact_value(item, secrets, depth) for key, item in value.items()}
    return value


def _texts(error: BaseException) -> Iterator[str]:
    """``str`` and ``repr`` of ``error`` and of every value it holds."""
    yield str(error)
    yield repr(error)
    for value in (*error.args, *vars(error).values()):
        if isinstance(value, BaseException):
            yield from _texts(value)
        else:
            yield repr(value)

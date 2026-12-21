"""The password forms that read errors are redacted in."""

from urllib.parse import quote, quote_plus

import pytest
from sqlalchemy import URL, make_url

from dagster_mssql_bcp.bcp_core.redaction import (
    REDACTED,
    password_forms,
    redact_exception,
    redact_text,
)

PASSWORD = "p@ss:w/o%rd é+ x}'\\"


@pytest.mark.parametrize("password", [None, ""])
def test_no_password_no_forms(password):
    assert password_forms(password) == []


def test_sqlalchemy_form_matches_rendered_uri():
    """Fails if SQLAlchemy changes how it quotes a password in a URI."""
    rendered = URL.create(
        "mssql+pyodbc", username="u", password=PASSWORD, host="h"
    ).render_as_string(hide_password=False)
    assert make_url(rendered).password == PASSWORD
    in_uri = rendered[rendered.index(":", len("mssql+pyodbc://")) + 1 : rendered.rindex("@")]
    assert in_uri in password_forms(PASSWORD)


@pytest.mark.parametrize(
    "form",
    [
        PASSWORD,
        quote_plus(PASSWORD),
        quote(PASSWORD),
        quote(PASSWORD, safe=""),
        quote(PASSWORD, safe="").lower(),  # lowercase percent-escapes
        PASSWORD.replace("}", "}}"),  # ODBC PWD={...}
        repr(PASSWORD)[1:-1],
    ],
)
def test_each_form_redacted(form):
    message = f"login failed: {form};"
    assert redact_text(message, password_forms(PASSWORD)) == f"login failed: {REDACTED};"


SECRET = "s3cret"


def test_exception_keeps_type_and_redacts_args():
    error = KeyError(f"missing {SECRET}", 42)
    redacted = redact_exception(error, [SECRET])
    assert type(redacted) is KeyError
    assert redacted.args == (f"missing {REDACTED}", 42)
    assert error.args == (f"missing {SECRET}", 42)  # the original is untouched


def test_exception_redacts_attributes_and_held_exceptions():
    class DriverError(Exception):
        pass

    class WrappingError(Exception):
        def __init__(self, message, orig):
            super().__init__(message)
            self.orig = orig
            self.detail = {"dsn": f"PWD={SECRET}"}

        def __reduce__(self):
            return (type(self), (self.args[0], self.orig))

        def __str__(self):
            return f"{self.args[0]} ({self.orig}) {self.detail}"

    error = WrappingError("read failed", DriverError(f"bad login {SECRET}"))
    redacted = redact_exception(error, [SECRET])
    assert type(redacted) is WrappingError
    assert type(redacted.orig) is DriverError
    assert SECRET not in str(redacted)
    assert str(redacted.orig) == f"bad login {REDACTED}"
    assert redacted.detail == {"dsn": f"PWD={REDACTED}"}


def test_exception_drops_traceback_and_chain():
    try:
        try:
            raise ValueError(SECRET)
        except ValueError as inner:
            raise TypeError(f"outer {SECRET}") from inner
    except TypeError as error:
        redacted = redact_exception(error, [SECRET])
    assert redacted.__cause__ is None
    assert redacted.__context__ is None
    assert redacted.__traceback__ is None


def test_exception_that_cannot_be_copied_falls_back():
    class NeedsTwoArgs(Exception):
        def __init__(self, a, b):
            super().__init__(f"{a} {b}")

    redacted = redact_exception(NeedsTwoArgs("login", SECRET), [SECRET])
    assert type(redacted) is RuntimeError
    assert str(redacted) == f"NeedsTwoArgs: login {REDACTED}"


def test_exception_whose_message_still_leaks_falls_back():
    class HiddenState(Exception):
        __slots__ = ()

        def __str__(self):
            return f"connected to {SECRET}"

    redacted = redact_exception(HiddenState("x"), [SECRET])
    assert type(redacted) is RuntimeError
    assert str(redacted) == f"HiddenState: connected to {REDACTED}"


def test_exception_with_no_secrets_is_copied_unchanged():
    redacted = redact_exception(ValueError("plain"), [])
    assert type(redacted) is ValueError
    assert redacted.args == ("plain",)

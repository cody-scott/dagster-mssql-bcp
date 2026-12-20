"""The password forms that read errors are redacted in."""

from urllib.parse import quote, quote_plus

import pytest
from sqlalchemy import URL, make_url

from dagster_mssql_bcp.bcp_core.redaction import (
    REDACTED,
    password_forms,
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

"""Fixed fake settings, for unit tests that never reach a database."""

from dagster_mssql_bcp.bcp_core import BCPConnectionConfig
from dagster_mssql_bcp.bcp_polars import PolarsBCP


def offline_settings(**overrides) -> dict:
    """Connection settings for a server that does not exist; ``overrides``
    replace any of them."""
    settings = {
        "host": "localhost",
        "port": "1433",
        "database": "db",
        "staging_database": "stage",
        "username": "u",
        "password": "pw",
    }
    settings.update(overrides)
    return settings


def make_offline_engine(**overrides) -> PolarsBCP:
    """A ``PolarsBCP`` on ``offline_settings``; ``overrides`` replace any of
    them."""
    return PolarsBCP(config=BCPConnectionConfig(**offline_settings(**overrides)))

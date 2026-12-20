"""An engine on fixed fake settings, for unit tests that never reach a
database."""

from dagster_mssql_bcp.bcp_core import BCPConnectionConfig
from dagster_mssql_bcp.bcp_polars import PolarsBCP


def make_offline_engine(**overrides) -> PolarsBCP:
    """A ``PolarsBCP`` on fake connection settings; ``overrides`` replace
    any of them."""
    settings = {
        "host": "localhost",
        "port": "1433",
        "database": "db",
        "staging_database": "stage",
        "username": "u",
        "password": "pw",
    }
    settings.update(overrides)
    return PolarsBCP(config=BCPConnectionConfig(**settings))

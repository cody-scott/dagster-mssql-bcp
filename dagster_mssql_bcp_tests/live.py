"""Settings for the SQL Server that live tests load into, read from the
``TARGET_DB__*`` environment variables."""

import os


def live_settings(**overrides) -> dict:
    """Resource settings for the test server; ``overrides`` replace any of
    them."""
    settings = {
        "host": os.getenv("TARGET_DB__HOST", ""),
        "port": os.getenv("TARGET_DB__PORT", "1433"),
        "database": os.getenv("TARGET_DB__DATABASE", ""),
        "username": os.getenv("TARGET_DB__USERNAME", ""),
        "password": os.getenv("TARGET_DB__PASSWORD", ""),
        "query_props": {"TrustServerCertificate": "yes"},
        "bcp_arguments": {"-u": ""},
        "bcp_path": "/opt/mssql-tools18/bin/bcp",
    }
    settings.update(overrides)
    return settings

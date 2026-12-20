"""Connection settings shared by the evaluation scripts.

Read from the same ``TARGET_DB__*`` variables as the test suite, with the
CI defaults (``.github/workflows/python-test.yml``).
"""

import os
import shutil

HOST = os.environ.get("TARGET_DB__HOST", "localhost")
PORT = os.environ.get("TARGET_DB__PORT", "1433")
USER = os.environ.get("TARGET_DB__USERNAME", "SA")
PWD = os.environ.get("TARGET_DB__PASSWORD", "yourStrong_Password")
DATABASE = os.environ.get("EVAL_DATABASE", "eval")
BCP = os.environ.get("BCP_PATH") or shutil.which("bcp") or "/opt/mssql-tools18/bin/bcp"


def conn_str(database: str = DATABASE, password: str = PWD) -> str:
    return (
        f"Server={HOST},{PORT};Database={database};UID={USER};PWD={password};"
        "Encrypt=yes;TrustServerCertificate=yes"
    )


def bcp_login_args(database: str = DATABASE) -> list[str]:
    return ["-U", USER, "-P", PWD, "-d", database, "-S", f"{HOST},{PORT}", "-u"]


def ensure_database(cursor, name: str = DATABASE) -> None:
    cursor.execute(f"IF DB_ID(N'{name}') IS NULL CREATE DATABASE [{name}]")

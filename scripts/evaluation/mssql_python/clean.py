"""Smoke test for a clean install: run inside a container with only
``libltdl7 libkrb5-3 libgssapi-krb5-2`` and ``pip install mssql-python polars pyarrow``
(no msodbcsql18, no mssql-tools18). Expects the ``eval`` database to exist."""
import os

import mssql_python
import polars as pl

PWD = os.environ.get("TARGET_DB__PASSWORD", "yourStrong_Password")
c = mssql_python.connect(f"Server=localhost,1433;Database=eval;UID=SA;PWD={PWD};Encrypt=yes;TrustServerCertificate=yes", autocommit=True).cursor()
c.execute("DROP TABLE IF EXISTS dbo.clean_t; CREATE TABLE dbo.clean_t (a INT, b NVARCHAR(20))")
print(c.bulkcopy_arrow("dbo.clean_t", pl.DataFrame({"a": [1, 2], "b": ["x", "ü😀"]}, schema={"a": pl.Int32, "b": pl.String})))

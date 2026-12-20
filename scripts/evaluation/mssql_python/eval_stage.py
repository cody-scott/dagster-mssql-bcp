"""End-to-end staging strategies: copy into staging, then INSERT ... SELECT into a typed target.

A   today's flow: CSV + format file + bcp into a typed staging table
B   strings into NVARCHAR(MAX) staging, CAST in the INSERT
B2  strings into NVARCHAR(4000) staging, CAST in the INSERT
B3  strings into tightly sized VARCHAR/NVARCHAR staging, CAST in the INSERT
C   typed Arrow into a typed staging table

Set ROWS to change the row count (default 1,000,000).
"""

import datetime as dt
import os
import subprocess
import tempfile
import time
from pathlib import Path

import mssql_python
import polars as pl
from _conn import BCP, bcp_login_args, conn_str, ensure_database

N = int(os.environ.get("ROWS", "1000000"))

ensure_database(mssql_python.connect(conn_str("master"), autocommit=True).cursor())
cur = mssql_python.connect(conn_str(), autocommit=True).cursor()

r = pl.int_range(0, N, eager=True)
df = pl.DataFrame(
    {
        "id": r,
        "amount": (r * 1.37).round(2),
        "name": r.cast(pl.String).map_elements(lambda x: f"name ünï {x}", return_dtype=pl.String),
        "ts": pl.datetime_range(
            dt.datetime(2020, 1, 1), dt.datetime(2020, 1, 1) + dt.timedelta(seconds=N - 1), "1s", eager=True
        ),
        "flag": (r % 2).cast(pl.Int8),
        "hexv": pl.Series(["deadbeef"] * N),
    }
)
TYPED = "id BIGINT, amount DECIMAL(18,2), name NVARCHAR(100), ts DATETIME2, flag BIT, hexv VARBINARY(MAX)"
COLS = "id, amount, name, ts, flag, hexv"
CAST_SELECT = (
    "CAST(id AS BIGINT), CAST(amount AS DECIMAL(18,2)), CAST(name AS NVARCHAR(100)), "
    "CAST(ts AS DATETIME2), CAST(flag AS BIT), CONVERT(VARBINARY(MAX), hexv, 2)"
)


def count():
    cur.execute("SELECT COUNT(*) FROM dbo.tgt")
    return cur.fetchone()[0]


def reset(staging_ddl):
    cur.execute(f"DROP TABLE IF EXISTS dbo.tgt; CREATE TABLE dbo.tgt ({TYPED})")
    cur.execute(f"DROP TABLE IF EXISTS dbo.stg; CREATE TABLE dbo.stg ({staging_ddl})")


def as_strings():
    return df.with_columns(
        pl.col("ts").dt.strftime("%Y-%m-%d %H:%M:%S%.f"), pl.all().exclude("ts").cast(pl.String)
    )


def as_typed():
    return df.with_columns(
        pl.col("amount").cast(pl.Decimal(18, 2)), pl.col("flag").cast(pl.Boolean), pl.col("hexv").str.decode("hex")
    )


def bulk(title, staging_ddl, frame, select, **kw):
    reset(staging_ddl)
    t0 = time.perf_counter()
    cur.bulkcopy_arrow("dbo.stg", frame(), timeout=0, **kw)
    t1 = time.perf_counter()
    cur.execute(f"INSERT INTO dbo.tgt ({COLS}) SELECT {select} FROM dbo.stg")
    print(f"{title}: copy {t1 - t0:.2f}s, total {time.perf_counter() - t0:.2f}s rows={count()}")


def bcp_today():
    reset(TYPED)
    with tempfile.TemporaryDirectory() as d:
        d = Path(d)
        t0 = time.perf_counter()
        df.write_csv(d / "x.csv", separator="\t", datetime_format="%Y-%m-%d %H:%M:%S%.f")
        common = [*bcp_login_args(), "-c", "-C", "65001", "-t", "\t", "-r", "\n"]
        fmt = str(d / "f.fmt")
        subprocess.run([BCP, "dbo.stg", "format", "nul", *common, "-f", fmt], cwd=d, check=True, capture_output=True)
        subprocess.run(
            [BCP, "dbo.stg", "in", str(d / "x.csv"), *common, "-f", fmt, "-F", "2", "-b", "5000"],
            cwd=d, check=True, capture_output=True,
        )
        t1 = time.perf_counter()
        cur.execute(f"INSERT INTO dbo.tgt ({COLS}) SELECT {COLS} FROM dbo.stg")
        print(f"A bcp typed staging -b 5000: copy {t1 - t0:.2f}s, total {time.perf_counter() - t0:.2f}s rows={count()}")


def nvarchar(size):
    return ", ".join(f"{c} NVARCHAR({size})" for c in COLS.split(", "))


SIZED = "id VARCHAR(40), amount VARCHAR(40), name NVARCHAR(100), ts VARCHAR(40), flag VARCHAR(5), hexv VARCHAR(MAX)"

print(f"{N} rows")
bcp_today()
for bs, lock in ((5000, False), (100000, True)):
    opts = {"batch_size": bs, "table_lock": lock}
    bulk(f"B  NVARCHAR(MAX) + CAST batch={bs} lock={lock}", nvarchar("MAX"), as_strings, CAST_SELECT, **opts)
    bulk(f"B2 NVARCHAR(4000) + CAST batch={bs} lock={lock}", nvarchar(4000), as_strings, CAST_SELECT, **opts)
    bulk(f"B3 sized VARCHAR/NVARCHAR + CAST batch={bs} lock={lock}", SIZED, as_strings, CAST_SELECT, **opts)
    bulk(f"C  typed Arrow into typed staging batch={bs} lock={lock}", TYPED, as_typed, COLS, **opts)

cur.execute("SELECT TOP 1 * FROM dbo.tgt ORDER BY id DESC")
print("last row:", tuple(cur.fetchone()))

# what a CAST failure looks like
cur.execute("DROP TABLE IF EXISTS dbo.stg_c; CREATE TABLE dbo.stg_c (a NVARCHAR(MAX))")
cur.bulkcopy_arrow("dbo.stg_c", pl.DataFrame({"a": ["1", "x"]}))
try:
    cur.execute("SELECT CAST(a AS INT) FROM dbo.stg_c")
    cur.fetchall()
except Exception as e:  # noqa: BLE001
    print("CAST error:", str(e)[:250])

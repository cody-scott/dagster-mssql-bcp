"""Speed vs bcp, 3-part names, NaN, nvarchar staging + CAST, auth string."""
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
conn = mssql_python.connect(conn_str(), autocommit=True)
cur = conn.cursor()


def try_(title, fn):
    try:
        print(f"{title}: OK", fn())
    except Exception as e:  # noqa: BLE001
        print(f"{title}: FAILED {type(e).__name__}: {str(e)[:300]}")


# 3-part name into another database (staging_database)
cur.execute("IF DB_ID('eval_stage') IS NULL CREATE DATABASE eval_stage")
cur.execute("DROP TABLE IF EXISTS eval_stage.dbo.t3; CREATE TABLE eval_stage.dbo.t3 (a INT)")
try_("3-part name [eval_stage].[dbo].[t3]", lambda: cur.bulkcopy_arrow("[eval_stage].[dbo].[t3]", pl.DataFrame({"a": [1]}, schema={"a": pl.Int32}))["rows_copied"])

# NaN into FLOAT
cur.execute("DROP TABLE IF EXISTS dbo.nan_t; CREATE TABLE dbo.nan_t (f FLOAT)")
try_("NaN into FLOAT", lambda: cur.bulkcopy_arrow("dbo.nan_t", pl.DataFrame({"f": [float("nan")]}))["rows_copied"])

# Int64 into INT (polars default int width) and overflow
cur.execute("DROP TABLE IF EXISTS dbo.w_t; CREATE TABLE dbo.w_t (a INT, b BIT, c DECIMAL(18,2))")
try_("Int64 into INT, Bool into BIT, Float64 into DECIMAL", lambda: cur.bulkcopy_arrow("dbo.w_t", pl.DataFrame({"a": [1], "b": [True], "c": [1.25]}))["rows_copied"])
try_("Int64 overflow into INT", lambda: cur.bulkcopy_arrow("dbo.w_t", pl.DataFrame({"a": [2**40], "b": [True], "c": [1.0]}))["rows_copied"])

# Naive datetime into DATETIMEOFFSET, tz-aware into DATETIME2
cur.execute("DROP TABLE IF EXISTS dbo.tz_t; CREATE TABLE dbo.tz_t (a DATETIMEOFFSET, b DATETIME2)")
try_("naive->DTO, aware->DT2", lambda: cur.bulkcopy_arrow("dbo.tz_t", pl.DataFrame({
    "a": [dt.datetime(2024, 1, 1)], "b": [dt.datetime(2024, 1, 1, tzinfo=dt.timezone.utc)]}))["rows_copied"])

# Option B: all-NVARCHAR staging, then CAST in INSERT..SELECT (mirrors today's design)
cur.execute("DROP TABLE IF EXISTS dbo.stg; CREATE TABLE dbo.stg (i NVARCHAR(MAX), d NVARCHAR(MAX), b NVARCHAR(MAX))")
try_("strings into NVARCHAR staging", lambda: cur.bulkcopy_arrow("dbo.stg", pl.DataFrame({"i": ["1"], "d": ["2024-01-02 03:04:05"], "b": ["1"]}))["rows_copied"])

# Wrong password: what error, does it leak the password?
try:
    mssql_python.connect(conn_str(password="wrongWRONG1!"))
except Exception as e:  # noqa: BLE001
    print("bad password error:", str(e)[:300], "| leaks pwd:", "wrongWRONG1!" in str(e))

# ---------- speed ----------
print(f"\n--- speed, {N} rows")
df = pl.DataFrame({
    "id": pl.int_range(0, N, eager=True).cast(pl.Int64),
    "amount": (pl.int_range(0, N, eager=True) * 1.37).cast(pl.Float64),
    "name": pl.int_range(0, N, eager=True).cast(pl.String).map_elements(lambda x: f"name ünï {x}", return_dtype=pl.String),
    "ts": pl.datetime_range(dt.datetime(2020, 1, 1), dt.datetime(2020, 1, 1) + dt.timedelta(seconds=N - 1), "1s", eager=True),
    "flag": (pl.int_range(0, N, eager=True) % 2 == 0),
    "note": pl.Series(["some longer text value here"] * N),
})
ddl = "id BIGINT, amount FLOAT, name NVARCHAR(100), ts DATETIME2, flag BIT, note NVARCHAR(MAX)"


def reset(t):
    cur.execute(f"DROP TABLE IF EXISTS dbo.{t}; CREATE TABLE dbo.{t} ({ddl})")


def count(t):
    cur.execute(f"SELECT COUNT(*) FROM dbo.{t}")
    return cur.fetchone()[0]


for bs in (0, 5000, 100000):
    reset("speed_mp")
    t0 = time.perf_counter()
    r = cur.bulkcopy_arrow("dbo.speed_mp", df, batch_size=bs, timeout=0)
    print(f"mssql-python bulkcopy_arrow batch={bs}: {time.perf_counter() - t0:.2f}s rows={count('speed_mp')} batches={r['batch_count']}")

reset("speed_mp")
t0 = time.perf_counter()
cur.bulkcopy_arrow("dbo.speed_mp", df, batch_size=100000, timeout=0, table_lock=True)
print(f"mssql-python bulkcopy_arrow batch=100000 table_lock: {time.perf_counter() - t0:.2f}s rows={count('speed_mp')}")

# bcp as the package runs it today: write CSV, generate format file, bcp in -b 5000
with tempfile.TemporaryDirectory() as d:
    d = Path(d)
    for bs in ("5000", "100000"):
        reset("speed_bcp")
        t0 = time.perf_counter()
        df.with_columns(pl.col("flag").cast(pl.Int8)).write_csv(d / "data.csv", separator="\t", include_header=True, datetime_format="%Y-%m-%d %H:%M:%S%.f")
        t_csv = time.perf_counter() - t0
        common = [*bcp_login_args(), "-c", "-C", "65001", "-t", "\t", "-r", "\n"]
        subprocess.run([BCP, "dbo.speed_bcp", "format", "nul", *common, "-f", str(d / "f.fmt")], cwd=d, check=True, capture_output=True)
        p = subprocess.run([BCP, "dbo.speed_bcp", "in", str(d / "data.csv"), *common, "-f", str(d / "f.fmt"), "-F", "2", "-b", bs, "-m1", "-e", str(d / "e.err")], cwd=d, capture_output=True, text=True, check=False)
        tot = time.perf_counter() - t0
        print(f"bcp CLI -b {bs} (csv {t_csv:.2f}s incl.): {tot:.2f}s rows={count('speed_bcp')} rc={p.returncode}")

# pandas -> arrow path
pdf = df.to_pandas()
reset("speed_mp")
t0 = time.perf_counter()
cur.bulkcopy_arrow("dbo.speed_mp", pdf, batch_size=100000, timeout=0)
print(f"mssql-python bulkcopy_arrow pandas(numpy) batch=100000: {time.perf_counter() - t0:.2f}s rows={count('speed_mp')}")

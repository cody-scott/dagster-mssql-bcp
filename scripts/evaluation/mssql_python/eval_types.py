"""Round-trip every asset-schema type through mssql-python bulkcopy_arrow."""
import datetime as dt
import decimal

import mssql_python
import polars as pl
from _conn import conn_str, ensure_database


def q(name):
    return "[" + name.replace("]", "]]") + "]"


def run(cur, sql):
    cur.execute(sql)


def case(cur, title, schema, table, ddl_cols, frame, check_sql=None, **kw):
    full = f"{q(schema)}.{q(table)}"
    print(f"\n=== {title}")
    try:
        run(cur, f"IF SCHEMA_ID(N'{schema.replace(chr(39), chr(39)*2)}') IS NULL EXEC(N'CREATE SCHEMA {q(schema).replace(chr(39), chr(39)*2)}')")
        run(cur, f"DROP TABLE IF EXISTS {full}")
        run(cur, f"CREATE TABLE {full} ({', '.join(f'{q(n)} {t}' for n, t in ddl_cols)})")
        cur.connection.commit()
        res = cur.bulkcopy_arrow(full, frame, **kw)
        print("result:", {k: res[k] for k in ("rows_copied", "batch_count")})
        cur.execute(check_sql or f"SELECT * FROM {full}")
        for row in cur.fetchall():
            print("  ", tuple(row))
        return True
    except Exception as e:  # noqa: BLE001
        print("FAILED:", type(e).__name__, str(e)[:600])
        return False


def main():
    master = mssql_python.connect(conn_str("master"), autocommit=True)
    ensure_database(master.cursor())
    conn = mssql_python.connect(conn_str(), autocommit=True)
    cur = conn.cursor()
    ok = {}

    # 1. All scalar types the asset schema supports, typed target table, polars
    df = pl.DataFrame(
        {
            "i": [1, None, -3],
            "bi": [2**40, None, -(2**40)],
            "si": [1, 2, None],
            "f": [1.5, None, -2.25],
            "d": [decimal.Decimal("123.4567"), None, decimal.Decimal("-0.0001")],
            "m": [decimal.Decimal("12.3456"), decimal.Decimal(0), None],
            "b": [True, False, None],
            "nv": ["tab\there", "new\nline", "emoji 😀 ünï"],
            "v": ["plain", None, ""],
            "dte": [dt.date(2024, 1, 2), None, dt.date(1900, 1, 1)],
            "tm": [dt.time(13, 45, 1, 123456), None, dt.time(0, 0)],
            "dtm": [dt.datetime(2024, 1, 2, 3, 4, 5, 123000), None, dt.datetime(2000, 1, 1)],
            "dt2": [dt.datetime(2024, 1, 2, 3, 4, 5, 123456), None, dt.datetime(1, 1, 1)],
            "dto": [
                dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc),
                None,
                dt.datetime(2024, 6, 1, 12, 0, tzinfo=dt.timezone.utc),
            ],
            "vb": [b"\x00\x01\xff", None, b""],
        },
        schema_overrides={"d": pl.Decimal(18, 4), "m": pl.Decimal(19, 4), "si": pl.Int16, "i": pl.Int32},
    )
    cols = [
        ("i", "INT"), ("bi", "BIGINT"), ("si", "SMALLINT"), ("f", "FLOAT"),
        ("d", "DECIMAL(18,4)"), ("m", "MONEY"), ("b", "BIT"), ("nv", "NVARCHAR(MAX)"),
        ("v", "VARCHAR(50)"), ("dte", "DATE"), ("tm", "TIME"), ("dtm", "DATETIME"),
        ("dt2", "DATETIME2"), ("dto", "DATETIMEOFFSET"), ("vb", "VARBINARY(MAX)"),
    ]
    ok["all types polars"] = case(cur, "all types (polars)", "dbo", "types_pl", cols, df, keep_nulls=True)
    ok["all types pandas"] = case(cur, "all types (pandas)", "dbo", "types_pd", cols, df.to_pandas(use_pyarrow_extension_array=True), keep_nulls=True)
    ok["pandas numpy dtypes (NaN ints as float64) rejected"] = not case(cur, "all types (pandas, numpy dtypes)", "dbo", "types_pd_np", cols, df.to_pandas(), keep_nulls=True)

    # 2. XML and geography: bulk into the typed columns directly
    geo = pl.DataFrame({"x": ["<a><b>1</b></a>", None], "g": ["POINT(-79.4 43.6)", None]})
    ok["xml direct"] = case(cur, "XML string into XML column", "dbo", "xml_t", [("x", "XML")], geo.select("x"))
    ok["geo wkt->varbinary stage"] = case(
        cur, "geography staged as NVARCHAR then STGeomFromText", "dbo", "geo_t",
        [("x", "NVARCHAR(MAX)"), ("g", "NVARCHAR(MAX)")], geo,
        check_sql="SELECT CAST(x AS XML), geography::STGeomFromText(g, 4326).ToString() FROM dbo.geo_t",
    )

    # 3. Hostile identifiers
    odd = pl.DataFrame({"my col": [1], "a]b": ["x"], "o'neil": ["y"], "ünï": ["z"]})
    ok["odd identifiers"] = case(
        cur, "odd schema/table/column names", "my schema", "a]b o'neil;--",
        [("my col", "INT"), ("a]b", "NVARCHAR(10)"), ("o'neil", "NVARCHAR(10)"), ("ünï", "NVARCHAR(10)")],
        odd,
    )

    # 4. Column mapping by name, frame has a different order and an extra column
    m = pl.DataFrame({"b": ["two"], "extra": [9], "a": [1]})
    ok["column mappings"] = case(
        cur, "column_mappings by name (reordered, skip one)", "dbo", "map_t", [("a", "INT"), ("b", "NVARCHAR(10)")],
        m, column_mappings=[(2, "a"), (0, "b")],
    )

    # 5. Identity column in target, not in frame
    ok["identity"] = case(
        cur, "identity column omitted from frame", "dbo", "ident_t", [("id", "BIGINT IDENTITY(1,1)"), ("v", "NVARCHAR(10)")],
        pl.DataFrame({"v": ["a", "b"]}), column_mappings=["v"],
    )

    # 6. Empty frame
    ok["empty frame"] = case(cur, "empty frame", "dbo", "empty_t", [("a", "INT")], pl.DataFrame({"a": []}, schema={"a": pl.Int32}))

    # 7. Errors: what does the user see?
    ok["err string into int (expect fail)"] = not case(cur, "ERROR: string into INT", "dbo", "err1", [("a", "INT")], pl.DataFrame({"a": ["notanint"]}))
    ok["err truncation (expect fail)"] = not case(cur, "ERROR: truncation", "dbo", "err2", [("a", "NVARCHAR(3)")], pl.DataFrame({"a": ["toolong"]}))
    ok["extra frame column silently dropped"] = case(cur, "extra frame column (silently dropped)", "dbo", "err3", [("a", "INT")], pl.DataFrame({"a": [1], "b": [2]}))
    ok["err null into not null (expect fail)"] = not case(cur, "ERROR: NULL into NOT NULL", "dbo", "err4", [("a", "INT NOT NULL")], pl.DataFrame({"a": [None]}, schema={"a": pl.Int32}))
    # string values into typed columns (what the current CSV flow effectively does)
    ok["strings into typed columns rejected (no implicit conversion)"] = not case(
        cur, "string values into typed columns (implicit conversion)", "dbo", "str_typed",
        [("i", "INT"), ("d", "DATETIME2"), ("b", "BIT"), ("m", "MONEY")],
        pl.DataFrame({"i": ["1"], "d": ["2024-01-02 03:04:05.123"], "b": ["1"], "m": ["12.34"]}),
    )

    print("\n=== SUMMARY (AS FOUND = behaves as the 2026-12-20 evaluation recorded)")
    for k, v in ok.items():
        print(f"{'AS FOUND' if v else 'CHANGED'}  {k}")


if __name__ == "__main__":
    main()

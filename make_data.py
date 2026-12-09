"""Generate TPC-H source data (DuckDB's tpch extension, dbgen) at a given scale factor and inject controlled data-quality defects.

Usage: python make_data.py SF
Writes data/sf{SF}/csv/*.tbl ('|' delimited, header) and data/sf{SF}/parquet/*.parquet.

Defects are injected into LINEITEM only, deterministically from (l_orderkey, l_linenumber), so that
every engine must reject exactly the same rows:
  * duplicate rows             key % 199 == 0   (row appended a second time)
  * non-positive quantity      key % 311 == 1   (quantity negated)
  * missing discount           key % 401 == 2   (discount NULL)
  * orphan foreign key         key % 503 == 3   (orderkey shifted beyond the ORDERS key range)
  * receipt before ship date   key % 601 == 4   (ship and receipt dates swapped)
with key = l_orderkey * 8 + l_linenumber.
"""
import os, shutil, sys, time
import duckdb

SF = sys.argv[1]
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "data", f"sf{SF}")
RAW = os.path.join(OUT, "raw")
TABLES = ["region", "nation", "customer", "supplier", "part", "orders", "lineitem"]

t0 = time.time()
shutil.rmtree(OUT, ignore_errors=True); os.makedirs(RAW)
con = duckdb.connect(os.path.join(RAW, "gen.duckdb")); con.execute("SET threads=2; INSTALL tpch; LOAD tpch")
con.execute(f"CALL dbgen(sf={SF})")
# monetary columns DECIMAL(15,2) -> DOUBLE, so that every engine reads the same numeric type
for t, c in con.execute("SELECT table_name, column_name FROM information_schema.columns WHERE data_type LIKE 'DECIMAL%'").fetchall():
    con.execute(f"ALTER TABLE {t} ALTER {c} TYPE DOUBLE")
for d in ("csv", "parquet"): os.makedirs(os.path.join(OUT, d))
for t in TABLES:
    src = t
    if t == "lineitem":
        k = "(l_orderkey * 8 + l_linenumber)"
        q = f"""
        WITH base AS (SELECT * FROM {src}),
        bad AS (
          SELECT * REPLACE (
            CASE WHEN {k} % 503 = 3 THEN l_orderkey + 4000000000 ELSE l_orderkey END AS l_orderkey,
            CASE WHEN {k} % 311 = 1 THEN -l_quantity ELSE l_quantity END AS l_quantity,
            CASE WHEN {k} % 401 = 2 THEN NULL ELSE l_discount END AS l_discount,
            CASE WHEN {k} % 601 = 4 THEN l_receiptdate ELSE l_shipdate END AS l_shipdate,
            CASE WHEN {k} % 601 = 4 THEN l_shipdate ELSE l_receiptdate END AS l_receiptdate)
          FROM base)
        SELECT * FROM bad UNION ALL
        SELECT b.* FROM bad b JOIN base s ON b.l_orderkey = s.l_orderkey AND b.l_linenumber = s.l_linenumber
        WHERE (s.l_orderkey * 8 + s.l_linenumber) % 199 = 0"""
    else:
        q = f"SELECT * FROM {src}"
    con.execute(f"COPY ({q}) TO '{OUT}/parquet/{t}.parquet' (FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE 1000000)")
    con.execute(f"COPY (SELECT * FROM read_parquet('{OUT}/parquet/{t}.parquet')) TO '{OUT}/csv/{t}.tbl' (FORMAT csv, DELIMITER '|', HEADER true)")
con.close(); shutil.rmtree(RAW); con = duckdb.connect()
n = con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/parquet/lineitem.parquet')").fetchone()[0]
sz = {d: sum(os.path.getsize(os.path.join(OUT, d, f)) for f in os.listdir(os.path.join(OUT, d))) / 1e6 for d in ("csv", "parquet")}
print(f"SF{SF}: lineitem rows {n:,}; csv {sz['csv']:.0f} MB; parquet {sz['parquet']:.0f} MB; {time.time() - t0:.0f}s", flush=True)

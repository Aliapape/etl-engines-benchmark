"""One staged ETL pipeline (extract -> transform -> load) implemented on several engines.

Every engine performs the same logical work on the TPC-H tables:
  EXTRACT   read the seven source tables (CSV or Parquet) into engine-managed memory.
  TRANSFORM (a) optional validation of LINEITEM: drop duplicate (orderkey, linenumber) rows and
                quarantine rows with non-positive quantity, missing or out-of-range discount,
                receipt date before ship date, or an order key absent from ORDERS;
            (b) derived measures: revenue = extendedprice * (1 - discount),
                net = revenue * (1 + tax), ship_days = receiptdate - shipdate;
            (c) a denormalised fact table (lineitem x orders x customer x nation) and four
                dimensions (customer, part, supplier, date) of a star schema;
            (d) an aggregate: revenue, quantity, distinct orders and mean ship_days by
                order year x region x market segment.
  LOAD      write fact (Parquet, partitioned by order year), dimensions, aggregate and
            quarantined rows as Parquet.
Each stage is materialised before the next starts, so its time can be measured separately.
run(engine, src_dir, fmt, out_dir, validate, threads) returns stage times and checksums.
"""
import os, time, shutil, datetime as dt

TABLES = ["region", "nation", "customer", "supplier", "part", "orders", "lineitem"]
DATE_COLS = {"orders": ["o_orderdate"], "lineitem": ["l_shipdate", "l_commitdate", "l_receiptdate"]}


def _path(src, fmt, t):
    return os.path.join(src, fmt, f"{t}.{'tbl' if fmt == 'csv' else 'parquet'}")


# ----------------------------------------------------------------------------------------- DuckDB
def run_duckdb(src, fmt, out, validate, threads):
    import duckdb
    con = duckdb.connect()
    con.execute(f"SET threads={threads}; SET preserve_insertion_order=false; SET temp_directory='{out}/.tmp'")
    T = {}
    t0 = time.perf_counter()
    for t in TABLES:
        reader = f"read_csv('{_path(src, fmt, t)}', delim='|', header=true)" if fmt == "csv" else f"read_parquet('{_path(src, fmt, t)}')"
        con.execute(f"CREATE TABLE {t} AS SELECT * FROM {reader}")
    T["extract"] = time.perf_counter() - t0
    t0 = time.perf_counter()
    n_in = con.execute("SELECT count(*) FROM lineitem").fetchone()[0]
    if validate:
        con.execute("""CREATE TABLE li_dedup AS SELECT * FROM lineitem
                       QUALIFY row_number() OVER (PARTITION BY l_orderkey, l_linenumber) = 1""")
        cond = """(l_quantity <= 0 OR l_discount IS NULL OR l_discount < 0 OR l_discount > 0.10
                   OR l_receiptdate < l_shipdate OR l_orderkey NOT IN (SELECT o_orderkey FROM orders))"""
        con.execute(f"CREATE TABLE rejects AS SELECT * FROM li_dedup WHERE {cond}")
        con.execute(f"CREATE TABLE li AS SELECT * FROM li_dedup WHERE NOT {cond}")
        n_dup = n_in - con.execute("SELECT count(*) FROM li_dedup").fetchone()[0]
        con.execute("DROP TABLE li_dedup")
    else:
        con.execute("CREATE VIEW li AS SELECT * FROM lineitem"); n_dup = 0
        con.execute("CREATE TABLE rejects AS SELECT * FROM lineitem LIMIT 0")
    con.execute("""CREATE TABLE fact AS SELECT
        l_orderkey AS orderkey, l_linenumber AS linenumber, o_custkey AS custkey, l_partkey AS partkey,
        l_suppkey AS suppkey, CAST(strftime(o_orderdate, '%Y%m%d') AS INTEGER) AS date_key,
        n_regionkey AS regionkey, c_mktsegment AS mktsegment, year(o_orderdate) AS order_year,
        l_quantity AS quantity, l_extendedprice AS extendedprice, l_discount AS discount,
        l_extendedprice * (1 - l_discount) AS revenue,
        l_extendedprice * (1 - l_discount) * (1 + l_tax) AS net,
        date_diff('day', l_shipdate, l_receiptdate) AS ship_days, l_returnflag AS returnflag, l_shipmode AS shipmode
        FROM li JOIN orders ON l_orderkey = o_orderkey JOIN customer ON o_custkey = c_custkey
        JOIN nation ON c_nationkey = n_nationkey""")
    con.execute("""CREATE TABLE dim_customer AS SELECT c_custkey AS custkey, trim(c_name) AS name, c_mktsegment AS mktsegment,
        n_name AS nation, r_name AS region FROM customer JOIN nation ON c_nationkey = n_nationkey JOIN region ON n_regionkey = r_regionkey""")
    con.execute("""CREATE TABLE dim_supplier AS SELECT s_suppkey AS suppkey, trim(s_name) AS name, n_name AS nation, r_name AS region
        FROM supplier JOIN nation ON s_nationkey = n_nationkey JOIN region ON n_regionkey = r_regionkey""")
    con.execute("""CREATE TABLE dim_part AS SELECT p_partkey AS partkey, trim(p_name) AS name, p_brand AS brand, p_type AS type,
        p_size AS size, p_container AS container, p_retailprice AS retailprice FROM part""")
    con.execute("""CREATE TABLE dim_date AS SELECT DISTINCT CAST(strftime(o_orderdate, '%Y%m%d') AS INTEGER) AS date_key,
        o_orderdate AS date, year(o_orderdate) AS year, quarter(o_orderdate) AS quarter, month(o_orderdate) AS month,
        isodow(o_orderdate) AS dow FROM orders""")
    con.execute("""CREATE TABLE agg AS SELECT order_year, regionkey, mktsegment, sum(revenue) AS revenue, sum(quantity) AS quantity,
        count(DISTINCT orderkey) AS orders, avg(ship_days) AS mean_ship_days FROM fact GROUP BY ALL""")
    T["transform"] = time.perf_counter() - t0
    t0 = time.perf_counter()
    con.execute(f"COPY fact TO '{out}/fact' (FORMAT parquet, PARTITION_BY (order_year), COMPRESSION snappy)")
    for t in ["dim_customer", "dim_supplier", "dim_part", "dim_date", "agg", "rejects"]:
        con.execute(f"COPY {t} TO '{out}/{t}.parquet' (FORMAT parquet, COMPRESSION snappy)")
    T["load"] = time.perf_counter() - t0
    ck = con.execute("SELECT count(*), sum(revenue), (SELECT count(*) FROM rejects) FROM fact").fetchone()
    return T, dict(rows_in=n_in, duplicates=n_dup, fact_rows=ck[0], revenue=float(ck[1] or 0), rejects=ck[2])


# ----------------------------------------------------------------------------------------- Polars
def run_polars(src, fmt, out, validate, threads):
    import polars as pl
    D = {}
    t0 = time.perf_counter()
    for t in TABLES:
        if fmt == "csv":
            D[t] = pl.read_csv(_path(src, fmt, t), separator="|", try_parse_dates=True)
        else:
            D[t] = pl.read_parquet(_path(src, fmt, t))
    T = {"extract": time.perf_counter() - t0}
    t0 = time.perf_counter()
    # transform with the lazy API: the optimiser prunes unused columns and pushes filters down
    raw = D.pop("lineitem"); n_in = raw.height
    if validate:  # de-duplicate once, eagerly, and release the raw table
        raw = raw.unique(subset=["l_orderkey", "l_linenumber"], keep="any", maintain_order=False)
    n_dedup = raw.height
    L = {k: v.lazy() for k, v in D.items()}
    li = raw.lazy(); del raw
    if validate:
        bad = ((pl.col("l_quantity") <= 0) | pl.col("l_discount").is_null() | (pl.col("l_discount") < 0)
               | (pl.col("l_discount") > 0.10) | (pl.col("l_receiptdate") < pl.col("l_shipdate"))
               | ~pl.col("l_orderkey").is_in(L["orders"].select("o_orderkey").collect()["o_orderkey"].implode()))
        li = li.with_columns(bad.fill_null(True).alias("_bad"))
        rejects = li.filter(pl.col("_bad")).drop("_bad"); li = li.filter(~pl.col("_bad")).drop("_bad")
    else:
        rejects = li.head(0)
    nat_reg = L["nation"].join(L["region"], left_on="n_regionkey", right_on="r_regionkey")
    fact = (li.join(L["orders"], left_on="l_orderkey", right_on="o_orderkey")
              .join(L["customer"], left_on="o_custkey", right_on="c_custkey")
              .join(L["nation"], left_on="c_nationkey", right_on="n_nationkey")
              .select(pl.col("l_orderkey").alias("orderkey"), pl.col("l_linenumber").alias("linenumber"),
                      pl.col("o_custkey").alias("custkey"), pl.col("l_partkey").alias("partkey"), pl.col("l_suppkey").alias("suppkey"),
                      pl.col("o_orderdate").dt.strftime("%Y%m%d").cast(pl.Int32).alias("date_key"),
                      pl.col("n_regionkey").alias("regionkey"), pl.col("c_mktsegment").alias("mktsegment"),
                      pl.col("o_orderdate").dt.year().alias("order_year"),
                      pl.col("l_quantity").alias("quantity"), pl.col("l_extendedprice").alias("extendedprice"),
                      pl.col("l_discount").alias("discount"),
                      (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).alias("revenue"),
                      (pl.col("l_extendedprice") * (1 - pl.col("l_discount")) * (1 + pl.col("l_tax"))).alias("net"),
                      (pl.col("l_receiptdate") - pl.col("l_shipdate")).dt.total_days().alias("ship_days"),
                      pl.col("l_returnflag").alias("returnflag"), pl.col("l_shipmode").alias("shipmode")))
    dims = {
        "dim_customer": L["customer"].join(nat_reg, left_on="c_nationkey", right_on="n_nationkey").select(
            pl.col("c_custkey").alias("custkey"), pl.col("c_name").str.strip_chars().alias("name"),
            pl.col("c_mktsegment").alias("mktsegment"), pl.col("n_name").alias("nation"), pl.col("r_name").alias("region")),
        "dim_supplier": L["supplier"].join(nat_reg, left_on="s_nationkey", right_on="n_nationkey").select(
            pl.col("s_suppkey").alias("suppkey"), pl.col("s_name").str.strip_chars().alias("name"),
            pl.col("n_name").alias("nation"), pl.col("r_name").alias("region")),
        "dim_part": L["part"].select(pl.col("p_partkey").alias("partkey"), pl.col("p_name").str.strip_chars().alias("name"),
            pl.col("p_brand").alias("brand"), pl.col("p_type").alias("type"), pl.col("p_size").alias("size"),
            pl.col("p_container").alias("container"), pl.col("p_retailprice").alias("retailprice")),
        "dim_date": L["orders"].select(pl.col("o_orderdate").alias("date")).unique().with_columns(
            pl.col("date").dt.strftime("%Y%m%d").cast(pl.Int32).alias("date_key"), pl.col("date").dt.year().alias("year"),
            pl.col("date").dt.quarter().alias("quarter"), pl.col("date").dt.month().alias("month"), pl.col("date").dt.weekday().alias("dow")),
    }
    fact, rejects = pl.collect_all([fact, rejects])
    rejects = rejects.lazy()
    agg = fact.lazy().group_by("order_year", "regionkey", "mktsegment").agg(
        pl.col("revenue").sum(), pl.col("quantity").sum(), pl.col("orderkey").n_unique().alias("orders"),
        pl.col("ship_days").mean().alias("mean_ship_days"))
    out_l = pl.collect_all([rejects, agg, *dims.values()])
    rejects, agg = out_l[0], out_l[1]
    dims = dict(zip(dims, out_l[2:]))
    n_dup = n_in - n_dedup if validate else 0
    T["transform"] = time.perf_counter() - t0
    t0 = time.perf_counter()
    fact.write_parquet(f"{out}/fact", partition_by="order_year", compression="snappy")
    for k, v in {**dims, "agg": agg, "rejects": rejects}.items():
        v.write_parquet(f"{out}/{k}.parquet", compression="snappy")
    T["load"] = time.perf_counter() - t0
    return T, dict(rows_in=n_in, duplicates=n_dup, fact_rows=fact.height, revenue=float(fact["revenue"].sum() or 0), rejects=rejects.height)


# ----------------------------------------------------------------------------------------- pandas
def run_pandas(src, fmt, out, validate, threads):
    import pandas as pd, numpy as np, pyarrow as pa, pyarrow.parquet as pq
    pa.set_cpu_count(threads); pa.set_io_thread_count(threads)
    D = {}
    t0 = time.perf_counter()
    for t in TABLES:
        if fmt == "csv":
            D[t] = pd.read_csv(_path(src, fmt, t), sep="|", engine="pyarrow", parse_dates=DATE_COLS.get(t))
        else:
            D[t] = pd.read_parquet(_path(src, fmt, t))
            for c in DATE_COLS.get(t, []): D[t][c] = pd.to_datetime(D[t][c])
    T = {"extract": time.perf_counter() - t0}
    t0 = time.perf_counter()
    li = D.pop("lineitem"); n_in = len(li)
    if validate:
        li = li.drop_duplicates(subset=["l_orderkey", "l_linenumber"]); n_dup = n_in - len(li)
        bad = ((li.l_quantity <= 0) | li.l_discount.isna() | (li.l_discount < 0) | (li.l_discount > 0.10)
               | (li.l_receiptdate < li.l_shipdate) | ~li.l_orderkey.isin(D["orders"].o_orderkey))
        rejects = li[bad]; li = li[~bad]
    else:
        n_dup = 0; rejects = li.iloc[:0]
    nat_reg = D["nation"].merge(D["region"], left_on="n_regionkey", right_on="r_regionkey")
    f = (li.merge(D["orders"], left_on="l_orderkey", right_on="o_orderkey")
           .merge(D["customer"], left_on="o_custkey", right_on="c_custkey")
           .merge(D["nation"], left_on="c_nationkey", right_on="n_nationkey"))
    rev = f.l_extendedprice * (1 - f.l_discount)
    fact = pd.DataFrame({
        "orderkey": f.l_orderkey, "linenumber": f.l_linenumber, "custkey": f.o_custkey, "partkey": f.l_partkey,
        "suppkey": f.l_suppkey, "date_key": f.o_orderdate.dt.strftime("%Y%m%d").astype("int32"),
        "regionkey": f.n_regionkey, "mktsegment": f.c_mktsegment, "order_year": f.o_orderdate.dt.year,
        "quantity": f.l_quantity, "extendedprice": f.l_extendedprice, "discount": f.l_discount, "revenue": rev,
        "net": rev * (1 + f.l_tax), "ship_days": (f.l_receiptdate - f.l_shipdate).dt.days,
        "returnflag": f.l_returnflag, "shipmode": f.l_shipmode})
    del f
    c = D["customer"].merge(nat_reg, left_on="c_nationkey", right_on="n_nationkey")
    s = D["supplier"].merge(nat_reg, left_on="s_nationkey", right_on="n_nationkey")
    p = D["part"]; od = pd.Series(D["orders"].o_orderdate.unique())
    dims = {
        "dim_customer": pd.DataFrame({"custkey": c.c_custkey, "name": c.c_name.str.strip(), "mktsegment": c.c_mktsegment, "nation": c.n_name, "region": c.r_name}),
        "dim_supplier": pd.DataFrame({"suppkey": s.s_suppkey, "name": s.s_name.str.strip(), "nation": s.n_name, "region": s.r_name}),
        "dim_part": pd.DataFrame({"partkey": p.p_partkey, "name": p.p_name.str.strip(), "brand": p.p_brand, "type": p.p_type,
                                  "size": p.p_size, "container": p.p_container, "retailprice": p.p_retailprice}),
        "dim_date": pd.DataFrame({"date_key": od.dt.strftime("%Y%m%d").astype("int32"), "date": od, "year": od.dt.year,
                                  "quarter": od.dt.quarter, "month": od.dt.month, "dow": od.dt.dayofweek + 1}),
    }
    agg = fact.groupby(["order_year", "regionkey", "mktsegment"], as_index=False).agg(
        revenue=("revenue", "sum"), quantity=("quantity", "sum"), orders=("orderkey", "nunique"), mean_ship_days=("ship_days", "mean"))
    T["transform"] = time.perf_counter() - t0
    t0 = time.perf_counter()
    pq.write_to_dataset(pa.Table.from_pandas(fact, preserve_index=False), f"{out}/fact", partition_cols=["order_year"], compression="snappy")
    for k, v in {**dims, "agg": agg, "rejects": rejects}.items():
        v.to_parquet(f"{out}/{k}.parquet", index=False, compression="snappy")
    T["load"] = time.perf_counter() - t0
    return T, dict(rows_in=n_in, duplicates=n_dup, fact_rows=len(fact), revenue=float(fact.revenue.sum()), rejects=len(rejects))


# ----------------------------------------------------------------------------------------- Dask (distributed scheduler)
def run_dask(src, fmt, out, validate, threads):
    import dask, dask.dataframe as dd
    from dask.distributed import LocalCluster, Client, wait
    cluster = LocalCluster(n_workers=threads, threads_per_worker=1, processes=True, memory_limit=f"{6.5 / threads:.2f}GB",
                           dashboard_address=None, local_directory=f"{out}/.dask")
    client = Client(cluster)
    try:
        D = {}
        t0 = time.perf_counter()
        for t in TABLES:
            if fmt == "csv":
                D[t] = dd.read_csv(_path(src, fmt, t), sep="|", parse_dates=DATE_COLS.get(t), blocksize="64MB")
            else:
                D[t] = dd.read_parquet(_path(src, fmt, t))
                for c in DATE_COLS.get(t, []): D[t][c] = dd.to_datetime(D[t][c])
            D[t] = D[t].persist()
        wait(list(D.values()))
        T = {"extract": time.perf_counter() - t0}
        t0 = time.perf_counter()
        li = D["lineitem"]; n_in = int(li.shape[0].compute())
        if validate:
            li = li.drop_duplicates(subset=["l_orderkey", "l_linenumber"], split_out=li.npartitions).persist()
            n_dup = n_in - int(li.shape[0].compute())
            keys = D["orders"][["o_orderkey"]].assign(_ok=True)
            li = li.merge(keys, left_on="l_orderkey", right_on="o_orderkey", how="left")
            bad = ((li.l_quantity <= 0) | li.l_discount.isna() | (li.l_discount < 0) | (li.l_discount > 0.10)
                   | (li.l_receiptdate < li.l_shipdate) | li._ok.isna())
            li = li.assign(_bad=bad).persist()
            rejects = li[li._bad].drop(columns=["_bad", "_ok", "o_orderkey"]).persist()
            li = li[~li._bad].drop(columns=["_bad", "_ok", "o_orderkey"])
        else:
            n_dup = 0; rejects = li.head(0, compute=False) if hasattr(li, "head") else li._meta
        nat_reg = D["nation"].merge(D["region"], left_on="n_regionkey", right_on="r_regionkey")
        f = (li.merge(D["orders"], left_on="l_orderkey", right_on="o_orderkey")
               .merge(D["customer"], left_on="o_custkey", right_on="c_custkey")
               .merge(D["nation"], left_on="c_nationkey", right_on="n_nationkey"))
        rev = f.l_extendedprice * (1 - f.l_discount)
        fact = f.assign(revenue=rev, net=rev * (1 + f.l_tax), ship_days=(f.l_receiptdate - f.l_shipdate).dt.days,
                        date_key=f.o_orderdate.dt.strftime("%Y%m%d").astype("int32"), order_year=f.o_orderdate.dt.year)
        fact = fact[["l_orderkey", "l_linenumber", "o_custkey", "l_partkey", "l_suppkey", "date_key", "n_regionkey", "c_mktsegment",
                     "order_year", "l_quantity", "l_extendedprice", "l_discount", "revenue", "net", "ship_days", "l_returnflag", "l_shipmode"]]
        fact.columns = ["orderkey", "linenumber", "custkey", "partkey", "suppkey", "date_key", "regionkey", "mktsegment",
                        "order_year", "quantity", "extendedprice", "discount", "revenue", "net", "ship_days", "returnflag", "shipmode"]
        fact = fact.persist()
        c = D["customer"].merge(nat_reg, left_on="c_nationkey", right_on="n_nationkey")
        s = D["supplier"].merge(nat_reg, left_on="s_nationkey", right_on="n_nationkey")
        p = D["part"]
        od = D["orders"][["o_orderdate"]].drop_duplicates().rename(columns={"o_orderdate": "date"})
        dims = {
            "dim_customer": c.assign(name=c.c_name.str.strip())[["c_custkey", "name", "c_mktsegment", "n_name", "r_name"]]
                .rename(columns={"c_custkey": "custkey", "c_mktsegment": "mktsegment", "n_name": "nation", "r_name": "region"}),
            "dim_supplier": s.assign(name=s.s_name.str.strip())[["s_suppkey", "name", "n_name", "r_name"]]
                .rename(columns={"s_suppkey": "suppkey", "n_name": "nation", "r_name": "region"}),
            "dim_part": p.assign(name=p.p_name.str.strip())[["p_partkey", "name", "p_brand", "p_type", "p_size", "p_container", "p_retailprice"]]
                .rename(columns={"p_partkey": "partkey", "p_brand": "brand", "p_type": "type", "p_size": "size", "p_container": "container", "p_retailprice": "retailprice"}),
            "dim_date": od.assign(date_key=od.date.dt.strftime("%Y%m%d").astype("int32"), year=od.date.dt.year,
                                  quarter=od.date.dt.quarter, month=od.date.dt.month, dow=od.date.dt.dayofweek + 1),
        }
        keys = ["order_year", "regionkey", "mktsegment"]
        import pandas as pd
        a1, a2, a3 = dask.compute(fact.groupby(keys)[["revenue", "quantity"]].sum(), fact.groupby(keys).ship_days.mean(),
                                  fact[keys + ["orderkey"]].drop_duplicates().groupby(keys).size())
        agg = pd.concat([a1, a3.rename("orders"), a2.rename("mean_ship_days")], axis=1).reset_index()  # 175-row result
        dims = dict(zip(dims, dask.persist(*dims.values())))
        wait([fact, *dims.values()])
        T["transform"] = time.perf_counter() - t0
        t0 = time.perf_counter()
        fact.to_parquet(f"{out}/fact", partition_on=["order_year"], compression="snappy", write_index=False)
        agg.to_parquet(f"{out}/agg.parquet", index=False, compression="snappy")
        for k, v in dims.items():
            v.compute().to_parquet(f"{out}/{k}.parquet", index=False, compression="snappy")
        rj = rejects.compute() if hasattr(rejects, "compute") else rejects
        rj.to_parquet(f"{out}/rejects.parquet", index=False, compression="snappy")
        T["load"] = time.perf_counter() - t0
        ck = dask.compute(fact.shape[0], fact.revenue.sum())
        return T, dict(rows_in=n_in, duplicates=n_dup, fact_rows=int(ck[0]), revenue=float(ck[1]), rejects=len(rj))
    finally:
        client.close(); cluster.close()


# ----------------------------------------------------------------------------------------- Spark (local cluster mode)
def run_spark(src, fmt, out, validate, threads):
    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.master(f"local[{threads}]").appName("etl")
             .config("spark.ui.enabled", "false").config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", str(4 * threads)).config("spark.sql.adaptive.enabled", "true")
             .config("spark.local.dir", f"{out}/.spark").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        D = {}
        t0 = time.perf_counter()
        for t in TABLES:
            if fmt == "csv":
                df = spark.read.csv(_path(src, fmt, t), sep="|", header=True, inferSchema=True)
            else:
                df = spark.read.parquet(_path(src, fmt, t))
            for c in DATE_COLS.get(t, []): df = df.withColumn(c, F.to_date(c))
            D[t] = df.cache(); D[t].count()
        T = {"extract": time.perf_counter() - t0}
        t0 = time.perf_counter()
        li = D["lineitem"]; n_in = li.count()
        if validate:
            li = li.dropDuplicates(["l_orderkey", "l_linenumber"]).cache(); n_dup = n_in - li.count()
            keys = D["orders"].select(F.col("o_orderkey").alias("_k")).withColumn("_ok", F.lit(True))
            li = li.join(keys, li.l_orderkey == keys._k, "left")
            bad = ((F.col("l_quantity") <= 0) | F.col("l_discount").isNull() | (F.col("l_discount") < 0) | (F.col("l_discount") > 0.10)
                   | (F.col("l_receiptdate") < F.col("l_shipdate")) | F.col("_ok").isNull())
            li = li.withColumn("_bad", F.coalesce(bad, F.lit(True))).drop("_k", "_ok").cache()
            rejects = li.filter("_bad").drop("_bad").cache(); n_rej = rejects.count()
            li = li.filter(~F.col("_bad")).drop("_bad")
        else:
            n_dup = 0; rejects = li.limit(0); n_rej = 0
        nat_reg = D["nation"].join(D["region"], D["nation"].n_regionkey == D["region"].r_regionkey)
        f = (li.join(D["orders"], li.l_orderkey == D["orders"].o_orderkey)
               .join(D["customer"], F.col("o_custkey") == F.col("c_custkey"))
               .join(D["nation"], F.col("c_nationkey") == F.col("n_nationkey")))
        rev = F.col("l_extendedprice") * (1 - F.col("l_discount"))
        fact = f.select(F.col("l_orderkey").alias("orderkey"), F.col("l_linenumber").alias("linenumber"), F.col("o_custkey").alias("custkey"),
                        F.col("l_partkey").alias("partkey"), F.col("l_suppkey").alias("suppkey"),
                        F.date_format("o_orderdate", "yyyyMMdd").cast("int").alias("date_key"), F.col("n_regionkey").alias("regionkey"),
                        F.col("c_mktsegment").alias("mktsegment"), F.year("o_orderdate").alias("order_year"),
                        F.col("l_quantity").alias("quantity"), F.col("l_extendedprice").alias("extendedprice"), F.col("l_discount").alias("discount"),
                        rev.alias("revenue"), (rev * (1 + F.col("l_tax"))).alias("net"),
                        F.datediff("l_receiptdate", "l_shipdate").alias("ship_days"), F.col("l_returnflag").alias("returnflag"),
                        F.col("l_shipmode").alias("shipmode")).cache()
        n_fact = fact.count()
        c = D["customer"].join(nat_reg, F.col("c_nationkey") == F.col("n_nationkey"))
        s_ = D["supplier"].join(nat_reg, F.col("s_nationkey") == F.col("n_nationkey"))
        od = D["orders"].select(F.col("o_orderdate").alias("date")).distinct()
        dims = {
            "dim_customer": c.select(F.col("c_custkey").alias("custkey"), F.trim("c_name").alias("name"), F.col("c_mktsegment").alias("mktsegment"),
                                     F.col("n_name").alias("nation"), F.col("r_name").alias("region")),
            "dim_supplier": s_.select(F.col("s_suppkey").alias("suppkey"), F.trim("s_name").alias("name"), F.col("n_name").alias("nation"), F.col("r_name").alias("region")),
            "dim_part": D["part"].select(F.col("p_partkey").alias("partkey"), F.trim("p_name").alias("name"), F.col("p_brand").alias("brand"),
                                         F.col("p_type").alias("type"), F.col("p_size").alias("size"), F.col("p_container").alias("container"),
                                         F.col("p_retailprice").alias("retailprice")),
            "dim_date": od.select(F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date", F.year("date").alias("year"),
                                  F.quarter("date").alias("quarter"), F.month("date").alias("month"), F.dayofweek("date").alias("dow")),
        }
        agg = fact.groupBy("order_year", "regionkey", "mktsegment").agg(F.sum("revenue").alias("revenue"), F.sum("quantity").alias("quantity"),
                                                                        F.countDistinct("orderkey").alias("orders"), F.avg("ship_days").alias("mean_ship_days"))
        for k in dims: dims[k] = dims[k].cache(); dims[k].count()
        agg = agg.cache(); agg.count()
        T["transform"] = time.perf_counter() - t0
        t0 = time.perf_counter()
        fact.write.mode("overwrite").partitionBy("order_year").parquet(f"{out}/fact", compression="snappy")
        for k, v in {**dims, "agg": agg, "rejects": rejects}.items():
            v.coalesce(1).write.mode("overwrite").parquet(f"{out}/{k}.parquet", compression="snappy")
        T["load"] = time.perf_counter() - t0
        rev_sum = fact.agg(F.sum("revenue")).first()[0]
        return T, dict(rows_in=n_in, duplicates=n_dup, fact_rows=n_fact, revenue=float(rev_sum or 0), rejects=n_rej)
    finally:
        spark.stop()


ENGINES = {"pandas": run_pandas, "polars": run_polars, "duckdb": run_duckdb, "dask": run_dask, "spark": run_spark}


def run(engine, src, fmt, out, validate, threads):
    shutil.rmtree(out, ignore_errors=True); os.makedirs(out)
    T, ck = ENGINES[engine](src, fmt, out, validate, threads)
    T["total"] = sum(T.values())
    ck["out_MB"] = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(out) for f in fs if not r.startswith(os.path.join(out, ".")) and ".tmp" not in r and ".dask" not in r) / 1e6
    shutil.rmtree(out, ignore_errors=True)
    return T, ck

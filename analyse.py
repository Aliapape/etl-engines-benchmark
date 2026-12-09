"""Summarise the ETL benchmark runs: medians over repetitions, failures, overheads and cross-engine checks."""
import glob, json, os
import numpy as np, pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
rows = []
for f in glob.glob(os.path.join(HERE, "runs", "*.json")):
    d = json.load(open(f)); t = d.get("times", {}); c = d.get("check", {})
    rows.append(dict(engine=d["engine"], sf=d["sf"], fmt=d["fmt"], validate=d["validate"], threads=d["threads"], rep=d["rep"],
                     status=d["status"], extract=t.get("extract"), transform=t.get("transform"), load=t.get("load"),
                     total=t.get("total"), peak_GB=d["peak_GB"], rows_in=c.get("rows_in"), duplicates=c.get("duplicates"),
                     rejects=c.get("rejects"), fact_rows=c.get("fact_rows"), revenue=c.get("revenue"), out_MB=c.get("out_MB")))
R = pd.DataFrame(rows).sort_values(["sf", "fmt", "validate", "threads", "engine", "rep"])
R.to_csv(os.path.join(HERE, "runs_all.csv"), index=False)
K = ["engine", "sf", "fmt", "validate", "threads"]
ok = R[R.status == "ok"]
S = ok.groupby(K).agg(n_ok=("total", "size"), total=("total", "median"), total_min=("total", "min"), total_max=("total", "max"),
                      extract=("extract", "median"), transform=("transform", "median"), load=("load", "median"),
                      peak_GB=("peak_GB", "median"), rows_in=("rows_in", "first"), out_MB=("out_MB", "median")).reset_index()
st = R.groupby(K).status.agg(lambda s: ",".join(sorted(set(s)))).rename("statuses").reset_index()
pk_fail = R[R.status != "ok"].groupby(K).peak_GB.max().rename("peak_fail_GB").reset_index()
S = st.merge(S, on=K, how="left").merge(pk_fail, on=K, how="left")
S["throughput_Mrows_s"] = S.rows_in / S.total / 1e6
S["cv_pct"] = ok.groupby(K).total.agg(lambda x: 100 * x.std() / x.mean()).reindex(pd.MultiIndex.from_frame(S[K])).values
S.to_csv(os.path.join(HERE, "summary.csv"), index=False)
pd.set_option("display.width", 250, "display.max_rows", 200)
print(S.round(2).to_string(index=False))

# cross-engine correctness: identical counts and revenue for each configuration
print("\nCROSS-ENGINE CHECK")
for key, g in ok.groupby(["sf", "fmt", "validate"]):
    agree = {c: g[c].nunique() for c in ["rows_in", "duplicates", "rejects", "fact_rows"]}
    rev = g.revenue; print(key, agree, "max rel. revenue diff %.1e" % ((rev.max() - rev.min()) / rev.mean()))

# validation: overhead and the error it prevents
print("\nVALIDATION (parquet, 2 threads)")
p = S[(S.fmt == "parquet") & (S.threads == 2)].pivot_table(index=["engine", "sf"], columns="validate", values="total")
p["overhead_pct"] = 100 * (p[True] / p[False] - 1); print(p.round(2))
v = ok[(ok.fmt == "parquet") & (ok.threads == 2)].groupby(["sf", "validate"])[["fact_rows", "revenue"]].median().unstack()
print((v["fact_rows"]).astype(int)); print("revenue overstatement without validation %:",
      (100 * (v["revenue"][False] / v["revenue"][True] - 1)).round(3).to_dict(),
      "fact-row excess %:", (100 * (v["fact_rows"][False] / v["fact_rows"][True] - 1)).round(3).to_dict())

print("\nFORMAT csv/parquet total-time ratio (validate, 2 threads)")
q = S[S.validate & (S.threads == 2)].pivot_table(index=["engine", "sf"], columns="fmt", values="total")
q["csv_over_parquet"] = q.csv / q.parquet; print(q.round(2))
e = S[S.validate & (S.threads == 2)].pivot_table(index=["engine", "sf"], columns="fmt", values="extract")
print("extract csv/parquet:\n", (e.csv / e.parquet).round(2))

print("\nTHREADS speed-up 1->2 cores (SF1, parquet, validate)")
t = S[(S.sf == 1) & (S.fmt == "parquet") & S.validate].pivot_table(index="engine", columns="threads", values=["total", "peak_GB"])
t["speedup"] = t[("total", 1)] / t[("total", 2)]; print(t.round(2))

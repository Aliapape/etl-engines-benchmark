# ETL Engines Benchmark: pandas, Polars, DuckDB, Dask and Spark on One Machine

Code and all measurements for the study *"Performance Evaluation of ETL Pipelines for Data Warehouse Loading: An Empirical Comparison of Single-Node and Distributed Dataframe Engines"* (Ali Sahib Radhi, manuscript in preparation).

## What the study does

- **Pipeline:** extract seven TPC-H tables; validate (de-duplication and four quarantine rules); derive measures; build a star schema (fact table, four dimensions, one aggregate); load partitioned Parquet. Identical logic on every engine.
- **Engines (5):** pandas 3.1.2, Polars 2.2.0, DuckDB 2.0.1, Dask 2026.11.0 (distributed scheduler) and Apache Spark 4.2.0 (local mode). Python 3.12, OpenJDK 21.
- **Data:** TPC-H at scale factors 0.5, 1 and 2 (3.0–12.1 million LINEITEM rows), in CSV and Parquet, with deterministic injected defects so that every engine must quarantine exactly the same rows.
- **Design:** 50 configurations × 3 repetitions = 150 runs on a 2-vCPU, 8 GB virtual machine; each run in a separate process; stage times and peak memory recorded.

## Files

| File | Content |
|---|---|
| `make_data.py` | Generates TPC-H data with DuckDB's TPC-H extension, injects the defects, writes CSV and Parquet |
| `etl_engines.py` | The ETL pipeline implemented on the five engines |
| `bench.py` | Runs one configuration in a separate process, measures stage times and peak memory, enforces the memory and time limits |
| `run_all.sh`, `plan_*.json` | The run plans used for the experiment |
| `analyse.py` | Aggregates `runs/` into `summary.csv` and draws the figure |
| `runs/*.json` | One file per run: status, stage times, peak memory and correctness counts (150 runs) |
| `runs_all.csv`, `summary.csv` | All runs, and medians per configuration |
| `etl_results.png` | Figure 1 of the manuscript |
| `bench_log.txt` | Console log of the original runs |

## Reproducing

```bash
pip install -r requirements.txt      # Spark additionally needs a Java runtime (OpenJDK 17 or 21)
bash run_all.sh python               # for each SF: generate data (make_data.py SF), run plan_sfSF.json, delete the data
python bench.py plan_rest.json       # remaining configurations (regenerate the data first with: python make_data.py SF)
python analyse.py
```

Absolute timings depend on the hardware; the relative results are the object of the study.

## Licence

MIT. See `LICENSE`.

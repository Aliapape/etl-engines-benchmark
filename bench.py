"""Benchmark driver: runs each (engine, SF, format, validation, threads, repetition) in a fresh process.

Peak memory is the peak system-wide memory in use (total minus available, which excludes reclaimable page
cache) above the level before the run, sampled every 50 ms; it covers every process of the run (driver, JVM,
Dask workers) without double-counting shared pages. A run is killed and recorded as out-of-memory when available
memory falls below MIN_AVAIL_GB;
a run that exceeds TIMEOUT_S is recorded as a timeout. Results go to runs/<id>.json (resumable).

Usage: python bench.py plan.json      (plan: list of config dicts)
       python bench.py --one '<json>' (internal: execute one config and print its result)
"""
import json, os, sys, time, subprocess, threading
HERE = os.path.dirname(os.path.abspath(__file__))
MIN_AVAIL_GB, TIMEOUT_S = 0.6, 600
RUNS = os.path.join(HERE, "runs"); os.makedirs(RUNS, exist_ok=True)


def rid(c):
    return f"{c['engine']}_sf{c['sf']}_{c['fmt']}_v{int(c['validate'])}_t{c['threads']}_r{c['rep']}"


def one(c):
    sys.path.insert(0, HERE)
    import etl_engines as E
    T, ck = E.run(c["engine"], os.path.join(HERE, "data", f"sf{c['sf']}"), c["fmt"], os.path.join(HERE, "out", rid(c)),
                  c["validate"], c["threads"])
    print("RESULT " + json.dumps({"times": T, "check": ck}), flush=True)


def launch(c):
    import psutil
    env = dict(os.environ, POLARS_MAX_THREADS=str(c["threads"]), OMP_NUM_THREADS=str(c["threads"]),
               ARROW_NUM_THREADS=str(c["threads"]), PYSPARK_PYTHON=sys.executable, PYTHONWARNINGS="ignore")
    vm0 = psutil.virtual_memory(); base = (vm0.total - vm0.available) / 1e9
    t0 = time.perf_counter()
    p = subprocess.Popen([sys.executable, __file__, "--one", json.dumps(c)], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                         text=True, env=env, start_new_session=True)
    peak, peak_rss, status = [0.0], [0.0], ["ok"]

    def watch():
        while p.poll() is None:
            vm = psutil.virtual_memory()
            used = (vm.total - vm.available) / 1e9 - base
            peak[0] = max(peak[0], used)
            try:
                pp = psutil.Process(p.pid)
                peak_rss[0] = max(peak_rss[0], sum(x.memory_info().rss for x in [pp, *pp.children(recursive=True)]) / 1e9)
            except psutil.Error:
                pass
            if vm.available / 1e9 < MIN_AVAIL_GB:
                status[0] = "oom"; os.killpg(p.pid, 9); return
            if time.perf_counter() - t0 > TIMEOUT_S:
                status[0] = "timeout"; os.killpg(p.pid, 9); return
            time.sleep(0.05)
    w = threading.Thread(target=watch); w.start()
    out, err = p.communicate(); w.join()
    try: os.killpg(p.pid, 9)
    except OSError: pass
    subprocess.run(["rm", "-rf", os.path.join(HERE, "out", rid(c))])
    res = dict(c, id=rid(c), status=status[0], wall_s=time.perf_counter() - t0, peak_GB=peak[0], peak_rss_GB=peak_rss[0])
    line = [l for l in out.splitlines() if l.startswith("RESULT ")]
    if line and status[0] == "ok":
        res.update(json.loads(line[-1][7:]))
    elif status[0] == "ok":
        res["status"] = "oom" if p.returncode in (-9, 137) else "error"
        res["error"] = (err or "")[-1500:]
    return res


def main(plan):
    for c in plan:
        f = os.path.join(RUNS, rid(c) + ".json")
        if os.path.exists(f): continue
        r = launch(c)
        json.dump(r, open(f + ".tmp", "w"), indent=1); os.replace(f + ".tmp", f)
        t = r.get("times", {})
        print(f"{r['id']:34s} {r['status']:7s} total={t.get('total', float('nan')):7.1f}s "
              f"E={t.get('extract', 0):6.1f} T={t.get('transform', 0):6.1f} L={t.get('load', 0):6.1f} "
              f"peak={r['peak_GB']:.2f}GB rej={r.get('check', {}).get('rejects')} fact={r.get('check', {}).get('fact_rows')}", flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "--one": one(json.loads(sys.argv[2]))
    else: main(json.load(open(sys.argv[1])))

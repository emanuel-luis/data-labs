# /// script
# requires-python = ">=3.12"
# dependencies = [
#   "delta-spark==4.5.0",
#   "deltalake==1.7.0",
#   "duckdb==2.0.1",
#   "numpy==2.5.5",
#   "polars==2.2.0",
#   "pyarrow==26.0.1",
#   "pyspark==4.3.0",
# ]
# ///
"""One commit or a thousand: small Delta files read by DuckDB, Polars and Spark."""

from __future__ import annotations

import json
import math
import pathlib
import statistics
import time
from datetime import UTC, datetime, timedelta
from importlib import metadata
from pathlib import Path

import duckdb
import numpy as np
import polars as pl
import pyarrow as pa
import pyspark
from deltalake import DeltaTable, write_deltalake
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

try:  # deltalake >= 0.18 writes a checkpoint every 100 commits unless told not to
    from deltalake import PostCommitHookProperties

    NO_HOOKS = {
        "post_commithook_properties": PostCommitHookProperties(
            create_checkpoint=False, cleanup_expired_logs=False
        )
    }
except ImportError:
    NO_HOOKS = {}

ROWS = 1_000_000
BATCHES = 1_000
RUNS = 3
SEED = 42
START = datetime(2026, 1, 1, tzinfo=UTC)
DAYS = 30
DAY_LO = datetime(2026, 1, 15, tzinfo=UTC)
DAY_HI = DAY_LO + timedelta(days=1)
STATUSES = ["created", "paid", "shipped", "delivered", "cancelled"]
BASE = Path("data")
ENGINES = ["DuckDB", "Polars", "Spark"]
QUERIES = ["count", "day_sum", "group_by"]
STATES = ["A 1 commit", "B 1k commits", "B checkpoint", "B compacted"]
KEYS = ["a", "b", "b_ckpt", "b_compact"]


def say(msg: str) -> None:
    print(msg, flush=True)


def start_spark() -> tuple[SparkSession, float]:
    t0 = time.perf_counter()
    builder = (
        SparkSession.builder.master("local[*]")
        .appName("lab")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "8")
    )
    if not list((pathlib.Path(pyspark.__file__).parent / "jars").glob("delta-spark*.jar")):
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    startup = time.perf_counter() - t0
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark, startup


def make_events() -> pa.Table:
    rng = np.random.default_rng(SEED)
    span_us = DAYS * 86_400 * 1_000_000
    ts_us = np.sort(rng.integers(0, span_us, ROWS)) + int(START.timestamp()) * 1_000_000
    pick = rng.choice(len(STATUSES), ROWS, p=[0.10, 0.30, 0.25, 0.30, 0.05])
    return pa.table(
        {
            "id": pa.array(np.arange(ROWS, dtype=np.int64)),
            "customer_id": pa.array(rng.integers(1, 50_001, ROWS, dtype=np.int64)),
            "status": pa.array(np.array(STATUSES)[pick].tolist(), type=pa.string()),
            "amount": pa.array(np.round(rng.gamma(2.0, 40.0, ROWS), 2)),
            "event_ts": pa.array(ts_us, type=pa.int64()).cast(pa.timestamp("us", tz="UTC")),
        }
    )


def write_one(path: Path, events: pa.Table) -> float:
    t0 = time.perf_counter()
    write_deltalake(str(path), events, mode="append", **NO_HOOKS)
    return time.perf_counter() - t0


def write_many(path: Path, events: pa.Table) -> float:
    size = ROWS // BATCHES
    t0 = time.perf_counter()
    write_deltalake(str(path), events.slice(0, size), mode="append", **NO_HOOKS)
    table = DeltaTable(str(path))  # one handle: each append reads only the newest commit
    for i in range(1, BATCHES):
        write_deltalake(table, events.slice(i * size, size), mode="append", **NO_HOOKS)
        if (i + 1) % 200 == 0:
            say(f"  table B: {i + 1:>5,} / {BATCHES:,} commits  {time.perf_counter() - t0:6.1f} s")
    return time.perf_counter() - t0


def table_shape(path: Path) -> dict[str, int]:
    table = DeltaTable(str(path))
    files = table.file_uris() if hasattr(table, "file_uris") else table.files()
    log = path / "_delta_log"
    versions = [int(p.stem) for p in log.glob("*.json") if p.stem.isdigit()]
    last = log / "_last_checkpoint"
    ckpt = json.loads(last.read_text())["version"] if last.exists() else -1
    return {
        "files": len(files),
        "log_entries": len(versions),
        "replay": sum(1 for v in versions if v > ckpt),
    }


DUCK_SQL = {
    "count": "SELECT count(*) FROM delta_scan('{p}')",
    "day_sum": (
        "SELECT sum(amount) FROM delta_scan('{p}') "
        "WHERE event_ts >= TIMESTAMPTZ '2026-01-15 00:00:00+00' "
        "AND event_ts < TIMESTAMPTZ '2026-01-16 00:00:00+00'"
    ),
    "group_by": "SELECT status, count(*), sum(amount) FROM delta_scan('{p}') GROUP BY status ORDER BY status",
}
POLARS_Q = {
    "count": lambda lf: lf.select(pl.len()).collect(),
    "day_sum": lambda lf: (
        lf.filter((pl.col("event_ts") >= DAY_LO) & (pl.col("event_ts") < DAY_HI))
        .select(pl.col("amount").sum())
        .collect()
    ),
    "group_by": lambda lf: lf.group_by("status").agg(pl.len(), pl.col("amount").sum()).sort("status").collect(),
}
SPARK_Q = {
    "count": lambda df: df.select(F.count(F.lit(1))).collect(),
    "day_sum": lambda df: (
        df.where("event_ts >= timestamp'2026-01-15 00:00:00' AND event_ts < timestamp'2026-01-16 00:00:00'")
        .select(F.sum("amount"))
        .collect()
    ),
    "group_by": lambda df: df.groupBy("status").agg(F.count(F.lit(1)), F.sum("amount")).orderBy("status").collect(),
}


def duck_connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("LOAD delta")
    return con


def bench_duckdb(path: Path, query: str) -> tuple[float, float, list]:
    sql = DUCK_SQL[query].format(p=path.resolve().as_posix())
    cold = []
    rows = []
    for _ in range(RUNS):  # cold: a fresh connection, no snapshot cached
        con = duck_connect()
        t0 = time.perf_counter()
        rows = con.execute(sql).fetchall()
        cold.append(time.perf_counter() - t0)
        con.close()
    con = duck_connect()
    con.execute(sql).fetchall()  # untimed: first read on the connection that is reused
    warm = []
    for _ in range(RUNS):
        t0 = time.perf_counter()
        rows = con.execute(sql).fetchall()
        warm.append(time.perf_counter() - t0)
    con.close()
    return statistics.median(cold), statistics.median(warm), rows


def bench_polars(path: Path, query: str) -> tuple[float, float, list]:
    uri, run = path.resolve().as_posix(), POLARS_Q[query]
    cold = []
    rows = []
    for _ in range(RUNS):  # cold: scan_delta reads the transaction log again
        t0 = time.perf_counter()
        rows = run(pl.scan_delta(uri)).rows()
        cold.append(time.perf_counter() - t0)
    lf = pl.scan_delta(uri)  # warm: the log is read once and the lazy frame reused
    run(lf)
    warm = []
    for _ in range(RUNS):
        t0 = time.perf_counter()
        rows = run(lf).rows()
        warm.append(time.perf_counter() - t0)
    return statistics.median(cold), statistics.median(warm), rows


def clear_delta_cache(spark: SparkSession) -> None:
    spark.catalog.clearCache()
    try:  # Delta keeps table snapshots in a JVM cache; drop it so the log is replayed
        spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()  # noqa: SLF001
    except Exception:  # noqa: BLE001
        pass


def bench_spark(spark: SparkSession, path: Path, query: str) -> tuple[float, float, list]:
    uri, run = path.resolve().as_uri(), SPARK_Q[query]
    cold = []
    rows = []
    for _ in range(RUNS):  # cold: no cached snapshot, the reader rebuilds table state
        clear_delta_cache(spark)
        t0 = time.perf_counter()
        rows = run(spark.read.format("delta").load(uri))
        cold.append(time.perf_counter() - t0)
    df = spark.read.format("delta").load(uri)  # warm: one DataFrame, snapshot already loaded
    run(df)
    warm = []
    for _ in range(RUNS):
        t0 = time.perf_counter()
        rows = run(df)
        warm.append(time.perf_counter() - t0)
    return statistics.median(cold), statistics.median(warm), rows


def norm(query: str, rows: list) -> object:
    """Plain Python values so the engines' answers can be compared."""
    if query == "group_by":
        return tuple((str(r[0]), int(r[1])) for r in rows)
    return round(float(rows[0][0]), 2)


def warm_up(spark: SparkSession, path: Path) -> None:
    """One untimed pass per engine so JIT and extension loading do not land on table A."""
    con = duck_connect()
    for query in QUERIES:
        con.execute(DUCK_SQL[query].format(p=path.resolve().as_posix())).fetchall()
        POLARS_Q[query](pl.scan_delta(path.resolve().as_posix()))
        SPARK_Q[query](spark.read.format("delta").load(path.resolve().as_uri()))
    con.close()


def measure(spark, state, path, timings, answers, shapes) -> None:
    shape = table_shape(path)
    shapes[state] = shape
    say(f"reading {state}: {shape['files']:,} files, {shape['log_entries']:,} log entries,"
        f" {shape['replay']:,} to replay")
    for engine in ENGINES:
        t0 = time.perf_counter()
        for query in QUERIES:
            if engine == "DuckDB":
                cold, warm, rows = bench_duckdb(path, query)
            elif engine == "Polars":
                cold, warm, rows = bench_polars(path, query)
            else:
                cold, warm, rows = bench_spark(spark, path, query)
            timings[(state, engine, query)] = (cold, warm)
            answers.setdefault(query, []).append((state, engine, norm(query, rows)))
        say(f"  {engine:<7} done in {time.perf_counter() - t0:6.1f} s")


def total(timings, state, engine, kind: int) -> float:
    return sum(timings[(state, engine, q)][kind] for q in QUERIES)


def ratio(a: float, b: float) -> float:
    return round(a / b, 2) if b > 0 else 0.0


def versions() -> dict[str, str]:
    out = {}
    for name in ["duckdb", "polars", "pyarrow", "numpy", "deltalake", "pyspark", "delta-spark"]:
        try:
            out[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            continue
    return out


def fresh_root() -> Path:
    """A new run folder under ./data, so earlier runs never need deleting."""
    BASE.mkdir(exist_ok=True)
    n = 1
    while (BASE / f"run{n}").exists():
        n += 1
    root = BASE / f"run{n}"
    root.mkdir()
    return root


def main() -> None:
    t_all = time.perf_counter()
    root = fresh_root()
    path_a, path_b = root / "orders_a", root / "orders_b"

    say("starting Spark: one local session for the whole run")
    spark, startup = start_spark()
    say(f"  JVM and session start: {startup:.1f} s")
    say(f"generating {ROWS:,} order events (seed {SEED})")
    events = make_events()
    say("writing table A: one append")
    write_a = write_one(path_a, events)
    say(f"  done in {write_a:.1f} s")
    say(f"writing table B: {BATCHES:,} appends of {ROWS // BATCHES:,} rows, no checkpoint")
    write_b = write_many(path_b, events)
    say(f"  done in {write_b:.1f} s")
    say("untimed warm-up of every engine on table A")
    warm_up(spark, path_a)

    timings, answers, shapes = {}, {}, {}
    measure(spark, STATES[0], path_a, timings, answers, shapes)
    measure(spark, STATES[1], path_b, timings, answers, shapes)

    say("checkpoint on table B: log files kept, readers start from the checkpoint")
    t0 = time.perf_counter()
    DeltaTable(str(path_b)).create_checkpoint()
    ckpt_s = time.perf_counter() - t0
    measure(spark, STATES[2], path_b, timings, answers, shapes)

    say("optimize (compact) and vacuum on table B")
    t0 = time.perf_counter()
    table = DeltaTable(str(path_b))
    table.optimize.compact(**NO_HOOKS)
    table.vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False, **NO_HOOKS)
    compact_s = time.perf_counter() - t0
    measure(spark, STATES[3], path_b, timings, answers, shapes)
    spark.stop()

    mismatches = []
    for query, items in answers.items():
        ref = items[0][2]
        for state, engine, value in items:
            same = math.isclose(value, ref, rel_tol=1e-6) if isinstance(ref, float) else value == ref
            if not same:
                mismatches.append(f"{query}/{engine}/{state}")
    say("check: every engine and state returns the same answers" if not mismatches
        else f"check: answers differ for {', '.join(mismatches[:4])}")

    say("")
    say("median seconds per query, cold (fresh handle) / warm (reused handle)")
    say(f"{'State':<13} {'Query':<9}" + "".join(f" {e + ' c':>9} {e + ' w':>9}" for e in ENGINES))
    table_rows = []
    for state in STATES:
        for query in QUERIES:
            cells = [f"{timings[(state, e, query)][k]:.3f} s" for e in ENGINES for k in (0, 1)]
            table_rows.append([state, query, *cells])
            say(f"{state:<13} {query:<9}" + "".join(f" {c:>9}" for c in cells))

    say("")
    say("sum of the 3 query medians in seconds per engine, cold / warm")
    say(f"{'State':<13} {'files':>6} {'log':>6} {'replay':>6}" + "".join(f" {e:>16}" for e in ENGINES))
    for state in STATES:
        s = shapes[state]
        cells = "".join(
            f" {total(timings, state, e, 0):>6.2f} / {total(timings, state, e, 1):>6.2f}" for e in ENGINES
        )
        say(f"{state:<13} {s['files']:>6,} {s['log_entries']:>6,} {s['replay']:>6,}" + cells)

    m = {
        "rows": ROWS,
        "commits_b": BATCHES,
        "spark_startup_s": round(startup, 2),
        "write_a_s": round(write_a, 2),
        "write_b_s": round(write_b, 1),
        "write_b_ms_per_commit": round(1000 * write_b / BATCHES, 1),
        "checkpoint_s": round(ckpt_s, 2),
        "compact_vacuum_s": round(compact_s, 2),
        "answers_agree": 0 if mismatches else 1,
    }
    for state, key in zip(STATES, KEYS, strict=True):
        for field, value in shapes[state].items():
            m[f"{field}_{key}"] = value
        for e in ENGINES:
            for q in QUERIES:
                c, w = timings[(state, e, q)]
                m[f"{e.lower()}_{key}_{q}_cold_s"] = round(c, 3)
                m[f"{e.lower()}_{key}_{q}_warm_s"] = round(w, 3)
            m[f"{e.lower()}_{key}_total_cold_s"] = round(total(timings, state, e, 0), 3)
            m[f"{e.lower()}_{key}_total_warm_s"] = round(total(timings, state, e, 1), 3)
    for e in ENGINES:
        k = e.lower()
        cold = [total(timings, s, e, 0) for s in STATES]
        warm = [total(timings, s, e, 1) for s in STATES]
        m[f"{k}_b_vs_a_cold_x"] = ratio(cold[1], cold[0])
        m[f"{k}_b_vs_a_warm_x"] = ratio(warm[1], warm[0])
        m[f"{k}_checkpoint_speedup_cold_x"] = ratio(cold[1], cold[2])
        m[f"{k}_checkpoint_speedup_warm_x"] = ratio(warm[1], warm[2])
        m[f"{k}_compact_speedup_cold_x"] = ratio(cold[1], cold[3])
        m[f"{k}_compact_speedup_warm_x"] = ratio(warm[1], warm[3])
        m[f"{k}_compacted_vs_a_cold_x"] = ratio(cold[3], cold[0])
        gap = cold[1] - cold[0]
        m[f"{k}_gap_closed_by_checkpoint_pct"] = round(100 * (cold[1] - cold[2]) / gap, 1) if gap > 0 else 0.0
    for e in ("Polars", "Spark"):
        for state, key in zip(STATES, KEYS, strict=True):
            m[f"{e.lower()}_vs_duckdb_{key}_cold_x"] = ratio(
                total(timings, state, e, 0), total(timings, state, "DuckDB", 0)
            )
    m["total_runtime_s"] = round(time.perf_counter() - t_all, 1)

    def bars(kind: int) -> list[dict]:
        return [
            {"label": s, "value": round(total(timings, s, e, kind), 3), "series": e} for s in STATES for e in ENGINES
        ]

    slowdown = [
        {"label": s, "value": ratio(total(timings, s, e, 0), total(timings, STATES[0], e, 0)), "series": e}
        for s in STATES[1:]
        for e in ENGINES
    ]
    results = {
        "versions": versions(),
        "metrics": m,
        "charts": [
            {"title": "Cold read time, sum of 3 query medians", "unit": "s", "bars": bars(0)},
            {"title": "Warm read time, sum of 3 query medians", "unit": "s", "bars": bars(1)},
            {"title": "Cold read slowdown vs the one-commit table A", "unit": "x", "bars": slowdown},
        ],
        "table": {
            "title": "Median read time per query (cold = fresh handle, warm = reused handle)",
            "headers": ["State", "Query"] + [f"{e} {k}" for e in ENGINES for k in ("cold", "warm")],
            "rows": table_rows,
        },
    }
    Path("results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    say("")
    say(f"wrote results.json, total run {m['total_runtime_s']:.0f} s")


if __name__ == "__main__":
    main()

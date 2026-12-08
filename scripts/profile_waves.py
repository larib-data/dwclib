"""Profile one dwclib.read_waves extraction, phase by phase, on the live DWC.

Run it from a machine that can reach the DWC SQL Server (same config.ini as
dwclib), on a patient/window that is known to be slow:

    uv run python scripts/profile_waves.py PATIENT_ID 2026-01-01T08:00 2026-01-01T11:15
    uv run python scripts/profile_waves.py PATIENT_ID BEGIN END --library --numerics --bulk-minutes 10

It splits the time into: connection, table reflection, SQL execution, row
transfer, DataFrame building, the old per-chunk unfold vs dwclib's vectorised
one (checked equal), and parquet writing. It also records
statistics on the wave chunks (sizes, sample periods, overlaps).

dwclib joins each chunk (WaveSample_) to its Wave_ row, and each value
(NumericValue_) to its Numeric_ row, filtering both sides on the window (the
Wave_ side widened by dwclib's WAVE_MARGIN). "wave_row_lag" in the report
measures how far a chunk's Wave_ row is stamped from the chunk itself, so we
know whether that margin is enough; "numeric_row_lag" does the same for
numerics. Both are cheap (one patient, one window).

Options:
  --plan            also capture the SQL Server *actual* execution plan
                    (needs SHOWPLAN permission). The plan reveals which tables
                    and indexes are scanned, server CPU / elapsed time and wait
                    types. It is written to OUT_DIR/plan.sqlplan with the patient
                    id redacted, but still contains the window dates.
  --library         also time a plain dwclib.read_waves() call (a second DB read,
                    so the server cache is warm) with dwclib's timing logs.
  --numerics        also profile dwclib.read_numerics on the same patient/window:
                    SQL execution and transfer, then dwclib's own phases
                    (read_sql, postprocess, pivot), and numeric_row_lag.
  --completeness    also run the exhaustive check that no chunk is lost by the
                    join (looks Wave_ up by id: about 5 minutes on a 6.5 h stay).
  --skip-legacy     skip the old per-chunk unfold (about 2 minutes on 6.5 h)
                    and its equality check.
  --bulk-minutes N  also time the same query for ALL patients over the first N
                    minutes of the window: measures the throughput of a
                    "time slice" export instead of a per-patient one.

The JSON report written to OUT_DIR holds only timings, counts, sizes, label
names and column names: no patient id, no dates, no signal values. Nothing
with patient data is written to disk (parquet is written in memory).
"""

import argparse
import io
import json
import logging
import platform
import re
import time
import xml.etree.ElementTree as ET
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import sqlalchemy as sa

import dwclib
from dwclib.common import db
from dwclib.common.meta import waves_meta
from dwclib.common.numerics import build_numerics_query
from dwclib.common.wave_unfold import unfold_row
from dwclib.common.waves import WAVE_MARGIN, build_waves_query
from dwclib.waves.waves import unfold_pandas_dataframe, unfold_wave_chunks

SHOWPLAN_NS = {"p": "http://schemas.microsoft.com/sqlserver/2004/07/showplan"}


class Report:
    def __init__(self):
        self.phases: list[dict] = []
        self.data: dict = {}

    def timed(self, name: str):
        report = self

        class _Timer:
            def __enter__(self):
                self.info: dict = {}
                self.start = time.perf_counter()
                return self.info

            def __exit__(self, exc_type, exc, tb):
                seconds = time.perf_counter() - self.start
                entry = {"phase": name, "seconds": round(seconds, 3), **self.info}
                if exc is not None:
                    entry["error"] = f"{exc_type.__name__}: {exc}"[:300]
                report.phases.append(entry)
                extra = " ".join(
                    f"{k}={v}"
                    for k, v in entry.items()
                    if k not in ("phase", "seconds")
                )
                print(f"  {name:34s} {seconds:8.3f} s  {extra}", flush=True)
                return exc_type is not None and issubclass(exc_type, Exception)

        return _Timer()


def mib(nbytes: float) -> float:
    return round(nbytes / 2**20, 2)


def records_to_frame(rows, columns) -> pd.DataFrame:
    """What pd.read_sql + run_waves_query do with the fetched rows."""
    df = pd.DataFrame.from_records(rows, columns=columns, coerce_float=True)
    df = df.set_index("TimeStamp")
    df.index = pd.to_datetime(df.index, utc=True)
    return df


def cast_like_dwclib(df: pd.DataFrame, report: Report) -> pd.DataFrame:
    try:
        return df.astype(waves_meta.dtypes.to_dict())
    except (ValueError, TypeError) as e:
        # dwclib's int32 cast of CSU/CSL fails when calibration is NULL.
        report.data["dwclib_astype_error"] = f"{type(e).__name__}: {e}"[:300]
        dtypes = waves_meta.dtypes.to_dict()
        dtypes.update(CSU="float64", CSL="float64")
        return df.astype(dtypes)


def chunk_stats(df: pd.DataFrame) -> dict:
    ts_ns = df.index.as_unit("ns").asi8
    nbytes = df["WaveSamples"].map(len).to_numpy()
    stats = {}
    for label, idx in df.groupby("Label", sort=True).indices.items():
        idx = idx[np.argsort(ts_ns[idx], kind="stable")]
        period = df["SamplePeriod"].to_numpy()[idx]
        nsamp = nbytes[idx] // 2
        chunk_ms = nsamp * period
        gaps_ms = np.diff(ts_ns[idx]) / 1e6
        cal = df[["CAU", "CAL", "CSU", "CSL"]].iloc[idx]
        stats[str(label)] = {
            "chunks": int(len(idx)),
            "sample_periods_ms": sorted(set(int(p) for p in period)),
            "median_samples_per_chunk": float(np.median(nsamp)),
            "median_chunk_ms": float(np.median(chunk_ms)),
            "median_gap_between_chunks_ms": float(np.median(gaps_ms))
            if len(gaps_ms)
            else None,
            "duplicate_chunk_timestamps": int((gaps_ms == 0).sum()),
            "overlapping_chunks": int((gaps_ms < chunk_ms[:-1]).sum()),
            "gaps_over_1s": int((gaps_ms - chunk_ms[:-1] > 1000).sum()),
            "odd_byte_chunks": int((nbytes[idx] % 2).sum()),
            "null_calibration_chunks": int(cal.isna().any(axis=1).sum()),
            "submillisecond_timestamps": int((ts_ns[idx] % 1_000_000 != 0).sum()),
            "distinct_start_phases_mod_period": int(
                len(set(((ts_ns[idx] // 1_000_000) % np.maximum(period, 1)).tolist()))
            ),
            "samples": int(nsamp.sum()),
        }
    return stats


def row_lag(
    conn,
    values: str,
    id_column: str,
    payload: str,
    definitions: str,
    patientid,
    begin,
    end,
    margin: timedelta,
    search: timedelta = timedelta(minutes=10),
) -> dict:
    """How far each value's definition row is stamped from the value itself.

    ``values`` (WaveSample_ / NumericValue_) is joined to ``definitions``
    (Wave_ / Numeric_) by id, the definition side searched ``search`` around
    the window. Only counts and lag statistics are reported.
    """
    v = sa.table(
        values,
        sa.column("TimeStamp"),
        sa.column(id_column),
        sa.column("PatientId"),
        sa.column(payload),
        schema="_Export",
    )
    d = sa.table(definitions, sa.column("Id"), sa.column("TimeStamp"), schema="_Export")
    in_window = sa.and_(
        v.c.PatientId == patientid,
        v.c.TimeStamp >= begin,
        v.c.TimeStamp < end,
        v.c[payload].is_not(None),
    )
    count = sa.select(sa.func.count()).where(in_window)
    n_values = conn.execute(count.with_hint(v, "WITH (NOLOCK)")).scalar_one()
    q = (
        sa.select(v.c.TimeStamp, d.c.TimeStamp)
        .select_from(sa.join(v, d, v.c[id_column] == d.c.Id))
        .where(in_window)
        .where(d.c.TimeStamp >= begin - search, d.c.TimeStamp < end + search)
        .with_hint(v, "WITH (NOLOCK)")
        .with_hint(d, "WITH (NOLOCK)")
    )
    rows = conn.execute(q).fetchall()
    out = {
        "values_in_window": int(n_values),
        f"joined_within_{search}": len(rows),
        f"unmatched_within_{search}": max(int(n_values) - len(rows), 0),
        "duplicated_by_join": max(len(rows) - int(n_values), 0),
        "margin": str(margin),
    }
    if not rows:
        return out
    stamps = pd.DataFrame(rows, columns=["value", "definition"])
    lag = pd.to_datetime(stamps["definition"], utc=True) - pd.to_datetime(
        stamps["value"], utc=True
    )
    lag_ms = lag.dt.total_seconds().to_numpy() * 1000
    out["lag_ms"] = {
        name: round(float(np.quantile(lag_ms, f)), 1)
        for name, f in [
            ("min", 0),
            ("p01", 0.01),
            ("p50", 0.5),
            ("p99", 0.99),
            ("max", 1),
        ]
    }
    if margin:
        out["beyond_margin"] = int(
            (np.abs(lag_ms) >= margin.total_seconds() * 1000).sum()
        )
    return out


def join_completeness(conn, patientid, begin, end) -> dict:
    """Does the Wave_ time filter drop chunks?

    dwclib filters Wave_.TimeStamp to the same window as WaveSample_. If Wave_
    holds one slowly-changing definition row per wave (as in older DWC schemas),
    chunks whose Wave_ row predates the window are silently lost.
    """
    ws = sa.table(
        "WaveSample_",
        sa.column("TimeStamp"),
        sa.column("WaveId"),
        sa.column("PatientId"),
        sa.column("WaveSamples"),
        schema="_Export",
    )
    w = sa.table("Wave_", sa.column("Id"), sa.column("TimeStamp"), schema="_Export")
    in_window = sa.and_(
        ws.c.PatientId == patientid,
        ws.c.TimeStamp >= begin,
        ws.c.TimeStamp < end,
        ws.c.WaveSamples.is_not(None),
    )
    q_chunks = sa.select(sa.func.count(), sa.func.count(sa.distinct(ws.c.WaveId)))
    q_chunks = q_chunks.where(in_window).with_hint(ws, "WITH (NOLOCK)")
    chunks, wave_ids = conn.execute(q_chunks).one()
    ids = sa.select(ws.c.WaveId).where(in_window).with_hint(ws, "WITH (NOLOCK)")
    q_waves = sa.select(
        sa.func.count(),
        sa.func.count(sa.distinct(w.c.Id)),
        sa.func.sum(sa.case((w.c.TimeStamp < begin, 1), else_=0)),
        sa.func.sum(sa.case((w.c.TimeStamp >= end, 1), else_=0)),
    )
    q_waves = q_waves.where(w.c.Id.in_(ids)).with_hint(w, "WITH (NOLOCK)")
    wave_rows, wave_ids_found, before, after = conn.execute(q_waves).one()
    return {
        "chunks_in_window": int(chunks),
        "distinct_wave_ids_in_window": int(wave_ids),
        "wave_rows_for_those_ids": int(wave_rows),
        "wave_ids_found": int(wave_ids_found),
        "wave_rows_before_window": int(before or 0),
        "wave_rows_after_window": int(after or 0),
    }


def unfold_legacy(df: pd.DataFrame) -> pd.DataFrame:
    """read_waves' unfold before vectorisation (dwclib <= 2026.7.11)."""
    buffer = defaultdict(list)
    for _, row in df.iterrows():
        buffer[row["Label"]].append(unfold_row(row))
    for k in buffer:
        buffer[k] = pd.concat(buffer[k], axis=0).groupby(level=0).max()
    return pd.DataFrame(buffer)


def compare(legacy: pd.DataFrame, new: pd.DataFrame) -> dict:
    res = {}
    for label in legacy.columns:
        if label not in new.columns:
            res[label] = "missing in the vectorised output"
            continue
        s, t = legacy[label].dropna(), new[label].dropna()
        if len(s) != len(t):
            res[label] = f"length differs: legacy {len(s)} vs vectorised {len(t)}"
            continue
        if not len(s):
            res[label] = {"max_abs_dt_ns": 0, "max_abs_dvalue": 0.0}
            continue
        si, ti = pd.DatetimeIndex(s.index), pd.DatetimeIndex(t.index)
        dt = np.abs(si.as_unit("ns").asi8 - ti.as_unit("ns").asi8).max()
        dv = np.abs(s.to_numpy(np.float64) - t.to_numpy(np.float64)).max()
        res[label] = {"max_abs_dt_ns": int(dt), "max_abs_dvalue": float(dv)}
    return res


def capture_plan(engine, q, patientid: str, out_dir: Path, report: Report) -> None:
    compiled = q.compile(
        dialect=engine.dialect, compile_kwargs={"render_postcompile": True}
    )
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        cur.execute("SET STATISTICS XML ON")
        with report.timed("plan.query_with_statistics_xml") as info:
            cur.execute(str(compiled), compiled.params)
            info["rows"] = len(cur.fetchall())
        plan_xml = None
        while cur.nextset():
            for row in cur.fetchall():
                if row and isinstance(row[0], str) and "ShowPlanXML" in row[0]:
                    plan_xml = row[0]
        cur.execute("SET STATISTICS XML OFF")
    finally:
        raw.close()
    if plan_xml is None:
        report.data["plan"] = "no plan returned (SHOWPLAN permission?)"
        return
    plan_xml = re.sub(re.escape(patientid), "REDACTED", plan_xml, flags=re.I)
    (out_dir / "plan.sqlplan").write_text(plan_xml, encoding="utf-8")
    report.data["plan"] = summarise_plan(plan_xml)


def summarise_plan(plan_xml: str) -> dict:
    root = ET.fromstring(plan_xml)
    summary: dict = {}
    qts = root.find(".//p:QueryTimeStats", SHOWPLAN_NS)
    if qts is not None:
        summary["server_cpu_ms"] = int(qts.get("CpuTime", 0))
        summary["server_elapsed_ms"] = int(qts.get("ElapsedTime", 0))
    waits = [
        (w.get("WaitType"), int(w.get("WaitTimeMs", 0)))
        for w in root.findall(".//p:WaitStats/p:Wait", SHOWPLAN_NS)
    ]
    summary["top_waits_ms"] = sorted(waits, key=lambda x: -x[1])[:8]
    ops = []
    for relop in root.iter(f"{{{SHOWPLAN_NS['p']}}}RelOp"):
        obj = relop.find("./*/p:Object", SHOWPLAN_NS)
        counters = relop.findall(
            "./p:RunTimeInformation/p:RunTimeCountersPerThread", SHOWPLAN_NS
        )
        ops.append(
            {
                "op": relop.get("PhysicalOp"),
                "object": ".".join(
                    obj.get(k, "").strip("[]") for k in ("Schema", "Table", "Index")
                )
                if obj is not None
                else None,
                "estimated_rows": float(relop.get("EstimateRows", 0)),
                "actual_rows": sum(int(c.get("ActualRows", 0)) for c in counters),
                "logical_reads": sum(
                    int(c.get("ActualLogicalReads", 0)) for c in counters
                ),
                "physical_reads": sum(
                    int(c.get("ActualPhysicalReads", 0)) for c in counters
                ),
                "elapsed_ms": max(
                    (int(c.get("ActualElapsedms", 0)) for c in counters), default=0
                ),
            }
        )
    summary["operators"] = ops
    missing = []
    for grp in root.findall(".//p:MissingIndexGroup", SHOWPLAN_NS):
        for mi in grp.findall("p:MissingIndex", SHOWPLAN_NS):
            cols = {
                cg.get("Usage"): [
                    c.get("Name") for c in cg.findall("p:Column", SHOWPLAN_NS)
                ]
                for cg in mi.findall("p:ColumnGroup", SHOWPLAN_NS)
            }
            missing.append(
                {"impact": grp.get("Impact"), "table": mi.get("Table"), "columns": cols}
            )
    summary["missing_indexes"] = missing
    return summary


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("patientid")
    ap.add_argument("begin", help="ISO datetime, inclusive")
    ap.add_argument("end", help="ISO datetime, exclusive")
    ap.add_argument("--labels", nargs="*", default=[])
    ap.add_argument("--uri", help="SQLAlchemy URI (default: dwclib config.ini)")
    ap.add_argument("--out-dir", type=Path, default=Path("profile_out"))
    ap.add_argument("--plan", action="store_true")
    ap.add_argument("--library", action="store_true")
    ap.add_argument("--numerics", action="store_true")
    ap.add_argument("--completeness", action="store_true")
    ap.add_argument("--skip-legacy", action="store_true")
    ap.add_argument("--bulk-minutes", type=float, default=0)
    args = ap.parse_args()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    report = Report()
    try:
        profile(args, report)
    except BaseException as e:
        report.data["fatal"] = f"{type(e).__name__}: {e}"[:500]
        raise
    finally:
        write_report(report, args.out_dir)


def profile(args, report: Report) -> None:
    begin = pd.Timestamp(args.begin).to_pydatetime()
    end = pd.Timestamp(args.end).to_pydatetime()
    uri = args.uri or db.get_dwcuri()
    report.data.update(
        window_minutes=round((end - begin).total_seconds() / 60, 1),
        labels_requested=args.labels,
        python=platform.python_version(),
        platform=platform.platform(),
        versions={
            "dwclib": getattr(dwclib, "__version__", None),
            "pandas": pd.__version__,
            "numpy": np.__version__,
            "sqlalchemy": sa.__version__,
            "pyarrow": pa.__version__,
        },
    )

    print("SQL side")
    with report.timed("sql.create_engine"):
        # Errors would otherwise quote the bound parameters: the patient id.
        engine = sa.create_engine(uri, hide_parameters=True)
    try:
        import pymssql  # noqa: F401

        report.data["versions"]["pymssql"] = pymssql.__version__
    except ImportError:
        pass
    with report.timed("sql.connect (TCP + login)"):
        conn = engine.connect()
    with report.timed("sql.reflect (build_waves_query)"):
        q = build_waves_query(engine, begin, end, args.patientid, args.labels)
    report.data["sql"] = str(q.compile(dialect=engine.dialect))
    insp = sa.inspect(engine)
    report.data["columns"] = {}
    for table in ("Wave_", "WaveSample_", "Numeric_", "NumericValue_"):
        try:
            cols = insp.get_columns(table, schema="_Export")
            report.data["columns"][table] = [c["name"] for c in cols]
        except Exception as e:  # noqa: BLE001
            report.data["columns"][table] = f"{type(e).__name__}"
    with report.timed("sql.execute (until first rows)"):
        result = conn.execute(q)
    with report.timed("sql.fetchall (transfer)") as info:
        rows = result.fetchall()
        blob_bytes = sum(len(r[3]) for r in rows if r[3] is not None)
        info.update(rows=len(rows), blob_mib=mib(blob_bytes))
    fetch_s = report.phases[-1]["seconds"]
    report.data["transfer_mib_per_s"] = (
        round(mib(blob_bytes) / fetch_s, 1) if fetch_s else None
    )
    columns = list(result.keys())
    if args.labels:
        report.data["wave_row_lag"] = "skipped: --labels filters on Wave_"
    else:
        with report.timed("sql.wave_row_lag") as info:
            lag = row_lag(
                conn, "WaveSample_", "WaveId", "WaveSamples", "Wave_",
                args.patientid, begin, end, WAVE_MARGIN,
            )  # fmt: skip
            lag["chunks_returned_by_dwclib_query"] = len(rows)
            report.data["wave_row_lag"] = lag
            info.update(lag.get("lag_ms", {}), beyond_margin=lag.get("beyond_margin"))
    if args.completeness and not args.labels:
        with report.timed("sql.join_completeness") as info:
            jc = join_completeness(conn, args.patientid, begin, end)
            jc["chunks_returned_by_dwclib_query"] = len(rows)
            jc["chunks_lost_by_dwclib_query"] = jc["chunks_in_window"] - len(rows)
            report.data["join_completeness"] = jc
            info["lost"] = jc["chunks_lost_by_dwclib_query"]
            info["wave_rows_before_window"] = jc["wave_rows_before_window"]
    conn.close()
    if not rows:
        print("no rows: nothing more to profile")
        return
    ts0 = rows[0][0]
    report.data["timestamp_python_type"] = (
        f"{type(ts0).__module__}.{type(ts0).__name__}"
    )
    report.data["timestamp_has_tz"] = getattr(ts0, "tzinfo", None) is not None

    print("Python side")
    with report.timed("py.records_to_frame (read_sql)"):
        df = records_to_frame(rows, columns)
    del rows
    with report.timed("py.astype (dwclib dtypes)"):
        df = cast_like_dwclib(df, report)
    with report.timed("py.chunk_stats"):
        report.data["chunks"] = chunk_stats(df)
    legacy = wide = long = None
    if not args.skip_legacy:
        with report.timed("py.unfold_legacy (per chunk)") as info:
            legacy = unfold_legacy(df)
            info.update(shape=list(legacy.shape))
    with report.timed("py.unfold_dwclib (wide, read_waves)") as info:
        wide = unfold_pandas_dataframe(df)
        info.update(shape=list(wide.shape), ram_mib=mib(wide.memory_usage().sum()))
    with report.timed("py.unfold_wave_chunks (long)") as info:
        long = unfold_wave_chunks(df)
        info["samples"] = len(long)
    if legacy is not None and wide is not None:
        report.data["vectorised_vs_legacy"] = compare(legacy, wide)
    legacy = None
    with report.timed("py.parquet_raw_chunks (in memory)") as info:
        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pandas(df), buf, compression="zstd")
        info["mib"] = mib(buf.tell())
    for name, frame in (("long_decoded", long), ("wide_read_waves", wide)):
        if frame is None:
            continue
        with report.timed(f"py.parquet_{name} (in memory)") as info:
            buf = io.BytesIO()
            frame.to_parquet(buf, compression="zstd")
            info["mib"] = mib(buf.tell())
    wide = long = df = None

    if args.library:
        print("dwclib.read_waves (second read, warm server cache)")
        with timing_logs() as logs, report.timed("library.read_waves"):
            dwclib.read_waves(args.patientid, begin, end, labels=args.labels, uri=uri)
        report.data["library_timing_log"] = logs

    if args.numerics:
        profile_numerics(args, engine, uri, begin, end, report)

    if args.plan:
        print("Execution plan")
        if engine.dialect.name != "mssql":
            report.data["plan"] = f"skipped: dialect {engine.dialect.name}"
            print_plan(report.data["plan"])
        else:
            with report.timed("plan.capture"):
                capture_plan(engine, q, args.patientid, args.out_dir, report)
            print_plan(report.data.get("plan"))

    if args.bulk_minutes:
        print(f"All patients, first {args.bulk_minutes} min of the window")
        bend = begin + pd.Timedelta(minutes=args.bulk_minutes)
        qb = build_waves_query(engine, begin, min(bend, end), None, args.labels)
        with engine.connect() as conn:
            with report.timed("bulk.execute"):
                result = conn.execute(qb)
            with report.timed("bulk.fetchall") as info:
                rows = result.fetchall()
                bb = sum(len(r[3]) for r in rows if r[3] is not None)
                info.update(
                    rows=len(rows),
                    blob_mib=mib(bb),
                    patients=len({r[1] for r in rows}),
                )
        bulk_s = report.phases[-1]["seconds"]
        report.data["bulk_transfer_mib_per_s"] = (
            round(mib(bb) / bulk_s, 1) if bulk_s else None
        )
        rows = None

    engine.dispose()


@contextmanager
def timing_logs():
    """Collect (and print) dwclib's timing log lines emitted in the block."""
    logs: list[str] = []
    handler = logging.Handler()
    handler.emit = lambda rec: logs.append(rec.getMessage())  # type: ignore[method-assign]
    tlog = logging.getLogger("dwclib.timing")
    level = tlog.level
    tlog.addHandler(handler)
    tlog.setLevel(logging.DEBUG)
    try:
        yield logs
    finally:
        tlog.removeHandler(handler)
        tlog.setLevel(level)
        for line in logs:
            print("    " + line)


def profile_numerics(args, engine, uri, begin, end, report: Report) -> None:
    print("Numerics: SQL side")
    q = build_numerics_query(engine, begin, end, args.patientid, [], [])
    with engine.connect() as conn:
        with report.timed("numerics.sql.execute (until first rows)"):
            result = conn.execute(q)
        with report.timed("numerics.sql.fetchall (transfer)") as info:
            rows = result.fetchall()
            info.update(rows=len(rows), labels=len({r[2] for r in rows}))
            info["sublabels"] = len({r[3] for r in rows})
        returned = len(rows)
        rows = None
        with report.timed("numerics.sql.row_lag") as info:
            lag = row_lag(
                conn, "NumericValue_", "NumericId", "Value", "Numeric_",
                args.patientid, begin, end, timedelta(0),
            )  # fmt: skip
            lag["values_returned_by_dwclib_query"] = returned
            lag["values_lost_by_dwclib_query"] = lag["values_in_window"] - returned
            report.data["numeric_row_lag"] = lag
            info["lost"] = lag["values_lost_by_dwclib_query"]
            info.update(lag.get("lag_ms", {}))
    print("dwclib.read_numerics (second read, warm server cache)")
    with timing_logs() as logs, report.timed("library.read_numerics") as info:
        df = dwclib.read_numerics(args.patientid, begin, end, uri=uri)
        info["shape"] = list(df.shape)
    report.data["library_numerics_timing_log"] = logs


def print_plan(plan) -> None:
    if not isinstance(plan, dict):
        print(f"  {plan}")
        return
    print(
        f"  server cpu {plan.get('server_cpu_ms')} ms, elapsed {plan.get('server_elapsed_ms')} ms"
    )
    print(f"  top waits: {plan.get('top_waits_ms')}")
    for op in sorted(plan["operators"], key=lambda o: -o["logical_reads"])[:8]:
        print(
            f"  {op['op']:28s} {str(op['object'])[:60]:60s} rows={op['actual_rows']:>10} "
            f"est={op['estimated_rows']:>10.0f} reads={op['logical_reads']:>10}"
        )
    for mi in plan["missing_indexes"]:
        print(f"  missing index (impact {mi['impact']}): {mi['table']} {mi['columns']}")


def write_report(report: Report, out_dir: Path) -> None:
    path = out_dir / f"profile_{datetime.now():%Y%m%d_%H%M%S}.json"
    path.write_text(
        json.dumps({"phases": report.phases, **report.data}, indent=2, default=str)
    )
    total = sum(p["seconds"] for p in report.phases)
    print(f"\nreport: {path}  (sum of phases {total:.1f} s)")


if __name__ == "__main__":
    main()

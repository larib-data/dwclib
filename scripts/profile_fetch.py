"""Why is fetching numerics slow, and how fast can we copy the DWC tables?

Run it from a machine that can reach the DWC SQL Server (same config.ini as
dwclib), on a patient/window with many numerics:

    python scripts/profile_fetch.py PATIENT_ID BEGIN END --bulk-minutes 10 --parallel 2 4

Every measurement reports wall time and this process's CPU time. When CPU is
close to wall, our side (driver and Python) is the limit, and more processes
help. When CPU is far below wall, we are waiting on the server or the network.

1. Numerics, one patient over BEGIN..END, fetched several ways:
   - dwclib: pd.read_sql of dwclib's query (what read_numerics does)
   - raw: the same SQL through the bare driver cursor (no SQLAlchemy, no pandas)
   - values only: NumericValue_ alone, dwclib's 4 columns, no join
   - all columns: NumericValue_ alone, every column (a faithful copy)
   - all columns, compact (SQL Server only): same, with timestamps sent as
     integers (microseconds since 1970 plus the UTC offset in minutes) and
     uniqueidentifiers as 16 bytes, which the driver converts faster
   - batches: "all columns" fetched 100,000 rows at a time
   - server only: the same rows counted and checksummed on the server,
     nothing sent: the server's own share of the time
   plus the cost of turning fetched rows into an Arrow table (for parquet).

2. --bulk-minutes N: all patients over the first N minutes of the window:
   - copy: each of WaveSample_, Wave_, NumericValue_, Numeric_ alone, every
     column, then into Arrow;
   - joined: dwclib's waves and numerics queries over the same slice (what
     export_dwc.py does today).

3. --parallel 2 4: the "copy" of section 2 run at once in 2 (then 4)
   processes, each on its own N-minute slice, with the combined throughput.
   This is the test of using several cores; each process holds one query.

The JSON report holds timings, row counts, MiB, column names and Python type
names: no patient id, no values, no dates.
"""

import argparse
import json
import multiprocessing as mp
import platform
import time
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import sqlalchemy as sa

from dwclib.common import db
from dwclib.common.numerics import build_numerics_query
from dwclib.common.waves import build_waves_query

TABLES = ("WaveSample_", "Wave_", "NumericValue_", "Numeric_")
BATCH = 100_000


class Clock:
    """Wall and CPU time of a block."""

    def __enter__(self):
        self.wall0, self.cpu0 = time.perf_counter(), time.process_time()
        return self

    def __exit__(self, *exc):
        self.wall = time.perf_counter() - self.wall0
        self.cpu = time.process_time() - self.cpu0


def compile_sql(engine, stmt) -> tuple[str, object]:
    """SQL text and parameters for the bare driver cursor."""
    compiled = stmt.compile(
        dialect=engine.dialect, compile_kwargs={"render_postcompile": True}
    )
    params = compiled.params
    if compiled.positional:
        params = tuple(params[k] for k in compiled.positiontup or [])
    return str(compiled), params


def table(engine, name: str) -> sa.Table:
    return db.reflect_table(engine, name, "_Export")


def type_name(column: sa.Column) -> str:
    return type(column.type).__name__.upper()


def compact_columns(t: sa.Table) -> list:
    """Every column; timestamps as integers, uniqueidentifiers as bytes (MSSQL)."""
    epoch = "CAST('1970-01-01 00:00:00 +00:00' AS datetimeoffset)"
    out = []
    for c in t.columns:
        kind, q = type_name(c), f"[{c.name}]"
        if kind == "DATETIMEOFFSET":
            out.append(sa.literal_column(f"DATEDIFF_BIG(microsecond, {epoch}, {q})"))
            out.append(sa.literal_column(f"DATEPART(TZOFFSET, {q})"))
        elif kind in ("DATETIME", "DATETIME2", "SMALLDATETIME"):
            out.append(sa.literal_column(f"DATEDIFF_BIG(microsecond, {epoch}, {q})"))
        elif kind == "UNIQUEIDENTIFIER":
            out.append(sa.literal_column(f"CAST({q} AS binary(16))"))
        else:
            out.append(c)
    return out


def in_window(t: sa.Table, begin, end, patientid=None) -> list:
    where = [t.c.TimeStamp >= begin, t.c.TimeStamp < end]
    if patientid is not None:
        where.append(t.c.PatientId == patientid)
    return where


def select_all(engine, t: sa.Table, begin, end, patientid=None, compact=False):
    cols = compact_columns(t) if compact else list(t.columns)
    q = sa.select(*cols).where(*in_window(t, begin, end, patientid))
    return q.with_hint(t, "WITH (NOLOCK)")


def raw_fetch(engine, stmt, batch: int = 0) -> dict:
    """Run on the bare driver cursor; time execute and fetch separately."""
    sql, params = compile_sql(engine, stmt)
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        with Clock() as ex:
            cur.execute(sql, params)
        with Clock() as fe:
            if batch:
                rows = []
                while chunk := cur.fetchmany(batch):
                    rows.extend(chunk)
            else:
                rows = cur.fetchall()
        names = [d[0] for d in cur.description or []]
    finally:
        raw.close()
    return {
        "rows": rows,
        "names": names,
        "execute_s": round(ex.wall, 3),
        "fetch_wall_s": round(fe.wall, 3),
        "fetch_cpu_s": round(fe.cpu, 3),
    }


def to_arrow(rows: list, names: list[str]) -> pa.Table:
    columns = list(zip(*rows)) if rows else [[] for _ in names]
    return pa.table({n: pa.array(col) for n, col in zip(names, columns)})


def summarise(res: dict, arrow: bool = False) -> dict:
    rows, names = res.pop("rows"), res.pop("names")
    res["n_rows"] = len(rows)
    res["columns"] = names
    res["python_types"] = [type(v).__name__ for v in rows[0]] if rows else []
    if res["fetch_wall_s"]:
        res["rows_per_s"] = round(len(rows) / res["fetch_wall_s"])
    res["cpu_share"] = (
        round(res["fetch_cpu_s"] / res["fetch_wall_s"], 2)
        if res["fetch_wall_s"]
        else None
    )
    if arrow:
        with Clock() as c:
            tbl = to_arrow(rows, names)
        res["to_arrow_s"] = round(c.wall, 3)
        res["arrow_mib"] = round(tbl.nbytes / 2**20, 1)
    return res


def show(name: str, r: dict) -> None:
    if "error" in r:
        print(f"  {name:28s} ERROR {r['error']}", flush=True)
        return
    keys = ("execute_s", "fetch_wall_s", "fetch_cpu_s", "cpu_share", "n_rows",
            "rows_per_s", "to_arrow_s", "arrow_mib", "wall_s", "cpu_s")  # fmt: skip
    extra = " ".join(f"{k}={r[k]}" for k in keys if k in r)
    print(f"  {name:28s} {extra}", flush=True)


def guarded(fn):
    try:
        return fn()
    except Exception as e:  # noqa: BLE001 - one failing variant must not stop the rest
        return {"error": f"{type(e).__name__}: {e}"[:300]}


def numerics_one_patient(engine, patientid, begin, end) -> dict:
    out: dict = {}
    nvt = table(engine, "NumericValue_")
    mssql = engine.dialect.name == "mssql"
    q_dwclib = build_numerics_query(engine, begin, end, patientid, [], [])

    def dwclib_read_sql():
        with Clock() as c, engine.connect() as conn:
            df = pd.read_sql(q_dwclib, conn, index_col="TimeStamp")
        return {"wall_s": round(c.wall, 3), "cpu_s": round(c.cpu, 3), "n_rows": len(df)}

    def values_only():
        cols = [nvt.c.TimeStamp, nvt.c.NumericId, nvt.c.Value, nvt.c.PatientId]
        q = sa.select(*cols).where(*in_window(nvt, begin, end, patientid))
        return summarise(raw_fetch(engine, q.with_hint(nvt, "WITH (NOLOCK)")))

    def server_only():
        checksum = "CHECKSUM_AGG(CHECKSUM(*))" if mssql else "SUM(LENGTH(Value))"
        q = (
            sa.select(sa.func.count(), sa.literal_column(checksum))
            .select_from(nvt)
            .where(*in_window(nvt, begin, end, patientid))
            .with_hint(nvt, "WITH (NOLOCK)")
        )
        with Clock() as c:
            res = raw_fetch(engine, q)
        return {"wall_s": round(c.wall, 3), "n_rows": res["rows"][0][0]}

    variants = {
        "dwclib (pd.read_sql)": dwclib_read_sql,
        "raw (same SQL)": lambda: summarise(raw_fetch(engine, q_dwclib)),
        "values only (4 columns)": values_only,
        "all columns": lambda: summarise(
            raw_fetch(engine, select_all(engine, nvt, begin, end, patientid)),
            arrow=True,
        ),
        "all columns, compact": (
            lambda: summarise(
                raw_fetch(
                    engine, select_all(engine, nvt, begin, end, patientid, compact=True)
                ),
                arrow=True,
            )
        )
        if mssql
        else (lambda: {"error": "SQL Server only"}),
        "all columns, batches": lambda: summarise(
            raw_fetch(engine, select_all(engine, nvt, begin, end, patientid), BATCH)
        ),
        "server only (no transfer)": server_only,
    }
    for name, fn in variants.items():
        out[name] = guarded(fn)
        show(name, out[name])
    return out


def copy_slice(uri, begin: datetime, end: datetime, compact: bool = False) -> dict:
    """Copy the four tables, all patients, over [begin, end): fetch + Arrow."""
    engine = sa.create_engine(uri, hide_parameters=True)
    out: dict = {}
    try:
        with Clock() as total:
            for name in TABLES:
                t = table(engine, name)
                out[name] = guarded(
                    lambda t=t: summarise(
                        raw_fetch(
                            engine, select_all(engine, t, begin, end, compact=compact)
                        ),
                        arrow=True,
                    )
                )
        out["total"] = {"wall_s": round(total.wall, 3), "cpu_s": round(total.cpu, 3)}
    finally:
        engine.dispose()
    return out


def joined_slice(engine, begin, end) -> dict:
    """What export_dwc.py does today: dwclib's joined queries, all patients."""
    out = {}
    for kind, q in (
        ("waves", build_waves_query(engine, begin, end, None, [])),
        ("numerics", build_numerics_query(engine, begin, end, None, [], [])),
    ):
        out[kind] = guarded(lambda q=q: summarise(raw_fetch(engine, q), arrow=True))
        show(f"joined {kind}", out[kind])
    return out


def mib_rows(copy: dict) -> tuple[float, int]:
    mib = sum(v.get("arrow_mib", 0) for k, v in copy.items() if k in TABLES)
    rows = sum(v.get("n_rows", 0) for k, v in copy.items() if k in TABLES)
    return mib, rows


def parallel_copy(uri, begin: datetime, minutes: int, n: int) -> dict:
    step = timedelta(minutes=minutes)
    slices = [(begin + i * step, begin + (i + 1) * step) for i in range(n)]
    ctx = mp.get_context("spawn")
    with Clock() as c, ctx.Pool(n) as pool:
        results = pool.starmap(copy_slice, [(uri, b, e) for b, e in slices])
    mib = sum(mib_rows(r)[0] for r in results)
    rows = sum(mib_rows(r)[1] for r in results)
    numeric_rows = sum(r.get("NumericValue_", {}).get("n_rows", 0) for r in results)
    out = {
        "processes": n,
        "wall_s": round(c.wall, 3),
        "arrow_mib": round(mib, 1),
        "rows": rows,
        "mib_per_s": round(mib / c.wall, 1),
        "numeric_values_per_s": round(numeric_rows / c.wall),
        "per_process": [r.get("total") for r in results],
    }
    print(
        f"  {n} processes: {out['wall_s']} s, {out['mib_per_s']} MiB/s, "
        f"{out['numeric_values_per_s']} numeric values/s",
        flush=True,
    )
    return out


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("patientid")
    ap.add_argument("begin", help="ISO datetime, inclusive (UTC if naive)")
    ap.add_argument("end", help="ISO datetime, exclusive (UTC if naive)")
    ap.add_argument("--bulk-minutes", type=int, default=10)
    ap.add_argument("--parallel", type=int, nargs="*", default=[])
    ap.add_argument("--skip-patient", action="store_true", help="skip section 1")
    ap.add_argument("--uri", help="SQLAlchemy URI (default: dwclib config.ini)")
    ap.add_argument("--out-dir", type=Path, default=Path("profile_out"))
    args = ap.parse_args()

    uri = args.uri or db.get_dwcuri()
    begin, end = db.naive_utc(args.begin), db.naive_utc(args.end)
    # Errors would otherwise quote the bound parameters: the patient id.
    engine = sa.create_engine(uri, hide_parameters=True)
    report: dict = {
        "window_minutes": round((end - begin).total_seconds() / 60, 1),
        "bulk_minutes": args.bulk_minutes,
        "python": platform.python_version(),
        "cpus": mp.cpu_count(),
        "columns": {
            name: {c.name: type_name(c) for c in table(engine, name).columns}
            for name in TABLES
        },
    }
    args.out_dir.mkdir(parents=True, exist_ok=True)
    path = args.out_dir / f"fetch_{datetime.now():%Y%m%d_%H%M%S}.json"
    try:
        if not args.skip_patient:
            print("1. Numerics, one patient")
            report["numerics_one_patient"] = numerics_one_patient(
                engine, args.patientid, begin, end
            )
        if args.bulk_minutes:
            bend = begin + timedelta(minutes=args.bulk_minutes)
            print(f"2. All patients, {args.bulk_minutes} min: copy the four tables")
            copy = copy_slice(uri, begin, bend)
            for name in TABLES:
                show(name, copy[name])
            show("total", copy["total"])
            report["copy_slice"] = copy
            if engine.dialect.name == "mssql":
                print("   same, compact columns")
                compact = copy_slice(uri, begin, bend, compact=True)
                for name in TABLES:
                    show(name, compact[name])
                show("total", compact["total"])
                report["copy_slice_compact"] = compact
            print("   joined queries, as export_dwc.py does today")
            report["joined_slice"] = joined_slice(engine, begin, bend)
        for n in args.parallel:
            print(f"3. Copy in {n} processes, {args.bulk_minutes} min each")
            report.setdefault("parallel", []).append(
                parallel_copy(uri, begin, args.bulk_minutes, n)
            )
    except BaseException as e:
        report["fatal"] = f"{type(e).__name__}: {e}"[:500]
        raise
    finally:
        engine.dispose()
        path.write_text(json.dumps(report, indent=2, default=str))
        print(f"\nreport: {path}")


if __name__ == "__main__":
    main()

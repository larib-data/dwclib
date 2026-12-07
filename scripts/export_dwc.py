"""Bulk-export DWC waves (raw chunks) and numerics to parquet files.

Waves are copied as stored, without decoding: one row per chunk with the packed
int16 ``WaveSamples`` and their calibration (``read_wave_chunks``' columns).
That is the smallest lossless form and the cheapest to extract; decode later
with ``dwclib.unfold_wave_chunks``. Numerics are written as long rows.

Two ways to cut the work, to compare on the live server:

  --by time      one query per time slice, all patients at once:
      uv run python scripts/export_dwc.py OUT --begin 2024-01-01 --end 2024-02-01
  With --patients, each slice is restricted to the stays overlapping it.

  --by patient   one query per patient and time slice, from a CSV of stays with
                 columns patientid, data_begin, data_end (e.g. the output of
                 ``read_patients(...).to_csv("stays.csv")``):
      uv run python scripts/export_dwc.py OUT --by patient --patients stays.csv

Slices are aligned on a fixed UTC grid (--slice-minutes, default 60). Size them
for memory: about 17 MB of samples per patient-hour of 13 waves at 250 Hz.

Output: OUT/<kind>/<slice start>.parquet (--by time) or
OUT/<kind>/<patient id>/<slice start>.parquet (--by patient), written atomically.
Existing files are skipped, so rerunning the same command resumes an interrupted
export. OUT/manifest.csv logs every task: rows, MiB, seconds, errors.

Be gentle with the DWC server: --workers sets the number of concurrent queries
(default 1). Naive dates and times are UTC.
"""

import argparse
import csv
import logging
import os
import sys
import time
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from dwclib.common import db
from dwclib.common.numerics import run_numerics_query
from dwclib.common.waves import run_waves_query

SCHEMAS = {
    "waves": pa.schema(
        [
            ("TimeStamp", pa.timestamp("ns", tz="UTC")),
            ("PatientId", pa.string()),
            ("Label", pa.string()),
            ("WaveSamples", pa.binary()),
            ("SamplePeriod", pa.int32()),
            ("CAU", pa.float64()),
            ("CAL", pa.float64()),
            ("CSU", pa.int32()),
            ("CSL", pa.int32()),
        ]
    ),
    "numerics": pa.schema(
        [
            ("TimeStamp", pa.timestamp("ns", tz="UTC")),
            ("PatientId", pa.string()),
            ("Label", pa.string()),
            ("SubLabel", pa.string()),
            ("Value", pa.float32()),
        ]
    ),
}

MANIFEST_FIELDS = [
    "finished_at",
    "kind",
    "patient",
    "slice_start",
    "status",
    "rows",
    "mib",
    "seconds",
    "attempts",
    "error",
]


@dataclass(frozen=True)
class Task:
    kind: str  # "waves" or "numerics"
    start: pd.Timestamp  # UTC
    end: pd.Timestamp
    patient: str | None = None  # --by patient
    cohort: tuple[str, ...] | None = None  # --by time with --patients

    def path(self, out: Path) -> Path:
        name = f"{self.start:%Y%m%dT%H%M}.parquet"
        if self.patient is None:
            return out / self.kind / name
        return out / self.kind / self.patient / name


def utc(value) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    return ts.tz_localize("UTC") if ts.tz is None else ts.tz_convert("UTC")


def grid(begin: pd.Timestamp, end: pd.Timestamp, step: pd.Timedelta):
    """Aligned slice starts covering [begin, end)."""
    return pd.date_range(begin.floor(step), end, freq=step, inclusive="left")


def read_stays(path: Path) -> pd.DataFrame:
    stays = pd.read_csv(path, dtype={"patientid": str})
    missing = {"patientid", "data_begin", "data_end"} - set(stays.columns)
    if missing:
        sys.exit(f"{path}: missing columns {sorted(missing)}")
    stays = stays.dropna(subset=["patientid", "data_begin", "data_end"])
    stays["data_begin"] = pd.to_datetime(
        stays["data_begin"], utc=True, format="ISO8601"
    )
    stays["data_end"] = pd.to_datetime(stays["data_end"], utc=True, format="ISO8601")
    return stays


def build_tasks(args) -> list[Task]:
    step = pd.Timedelta(minutes=args.slice_minutes)
    stays = read_stays(args.patients) if args.patients else None
    tasks = []
    if args.by == "patient":
        if stays is None:
            sys.exit("--by patient needs --patients")
        for pid, begin, end in stays[
            ["patientid", "data_begin", "data_end"]
        ].itertuples(index=False):
            # data_end is the last sample: include the slice holding it.
            for start in grid(begin, end + pd.Timedelta(microseconds=1), step):
                for kind in args.kinds:
                    tasks.append(Task(kind, start, start + step, patient=pid))
    else:
        if args.begin is None or args.end is None:
            sys.exit("--by time needs --begin and --end")
        for start in grid(utc(args.begin), utc(args.end), step):
            cohort = None
            if stays is not None:
                live = (stays["data_begin"] < start + step) & (
                    stays["data_end"] >= start
                )
                cohort = tuple(sorted(set(stays.loc[live, "patientid"])))
                if not cohort:
                    continue
            for kind in args.kinds:
                tasks.append(Task(kind, start, start + step, cohort=cohort))
    # Chronological, so a partial export covers a contiguous period.
    tasks = sorted(set(tasks), key=lambda t: (t.start, t.patient or "", t.kind))
    return tasks


def query(task: Task, uri, labels: list[str]) -> pd.DataFrame:
    # Naive UTC bounds: SQL Server compares them to datetimeoffset as UTC.
    begin = task.start.tz_convert(None).to_pydatetime()
    end = task.end.tz_convert(None).to_pydatetime()
    who = task.patient if task.patient is not None else task.cohort
    if task.kind == "waves":
        return run_waves_query(uri, begin, end, who, labels)
    return run_numerics_query(uri, begin, end, who, [], [])


def write_parquet(df: pd.DataFrame, path: Path, schema: pa.Schema) -> None:
    table = df.reset_index()
    keys = [c for c in ("PatientId", "Label", "SubLabel", "TimeStamp") if c in table]
    table = table.sort_values(keys, kind="stable")
    path.parent.mkdir(parents=True, exist_ok=True)
    # Hidden name: parquet dataset readers skip files starting with "." so a
    # leftover from an interrupted run never pollutes pd.read_parquet(dir).
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        pq.write_table(
            pa.Table.from_pandas(table, schema=schema, preserve_index=False),
            tmp,
            compression="zstd",
        )
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def task_stats(task: Task, **values) -> dict:
    stats = {
        "kind": task.kind,
        "patient": task.patient or "",
        "slice_start": task.start.isoformat(),
        "rows": 0,
        "mib": 0.0,
        "attempts": 0,
        "error": "",
        "seconds": 0.0,
    }
    return {**stats, **values}


def run_task(task: Task, out: Path, uri, labels: list[str], retries: int) -> dict:
    """Export one slice. Runs in a worker process: returns stats, never raises."""
    stats = task_stats(task)
    path = task.path(out)
    if path.exists():
        return {**stats, "status": "exists"}
    t0 = time.perf_counter()
    for attempt in range(1, retries + 2):
        stats["attempts"] = attempt
        try:
            df = query(task, uri, labels)
            write_parquet(df, path, SCHEMAS[task.kind])
        except Exception as e:  # noqa: BLE001  (logged in the manifest)
            stats["error"] = f"{type(e).__name__}: {e}"[:500]
            if attempt <= retries:
                time.sleep(10 * attempt)
            continue
        stats["error"] = ""
        stats["rows"] = len(df)
        if task.kind == "waves" and len(df):
            stats["mib"] = round(df["WaveSamples"].map(len).sum() / 2**20, 2)
        status = "ok"
        break
    else:
        status = "error"
    return {**stats, "status": status, "seconds": round(time.perf_counter() - t0, 2)}


def init_worker(timings: bool) -> None:
    if timings:
        logging.basicConfig(format="%(process)d %(message)s")
        logging.getLogger("dwclib.timing").setLevel(logging.DEBUG)


def run_all(todo: list[Task], args, uri, record) -> None:
    """Run the tasks in worker processes, one in flight per worker.

    A worker that dies (out of memory, a crash in the driver) breaks the pool:
    the tasks in flight are logged as errors, a new pool is started and the
    export goes on. Rerunning the command retries them.
    """
    pending = list(reversed(todo))
    while pending:
        with ProcessPoolExecutor(
            args.workers, initializer=init_worker, initargs=(args.timings,)
        ) as pool:
            inflight: dict = {}
            broken = False
            try:
                while pending or inflight:
                    while pending and not broken and len(inflight) < args.workers:
                        task = pending.pop()
                        future = pool.submit(
                            run_task, task, args.out, uri, args.labels, args.retries
                        )
                        inflight[future] = task
                    done, _ = wait(inflight, return_when=FIRST_COMPLETED)
                    for future in done:
                        task = inflight.pop(future)
                        try:
                            record(future.result())
                        except BrokenProcessPool:
                            broken = True
                            error = "worker process died (out of memory?)"
                            record(task_stats(task, status="error", error=error))
                        except Exception as e:  # noqa: BLE001
                            error = f"{type(e).__name__}: {e}"[:500]
                            record(task_stats(task, status="error", error=error))
                    if broken and not inflight:
                        break  # start a new pool for the remaining tasks
            except KeyboardInterrupt:
                pool.shutdown(cancel_futures=True)
                raise


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("out", type=Path, help="output directory")
    ap.add_argument("--by", choices=["time", "patient"], default="time")
    ap.add_argument("--begin", help="--by time: start, inclusive (UTC if naive)")
    ap.add_argument("--end", help="--by time: end, exclusive (UTC if naive)")
    ap.add_argument("--patients", type=Path, help="CSV: patientid,data_begin,data_end")
    ap.add_argument(
        "--kinds", nargs="+", choices=["waves", "numerics"], default=["waves"]
    )
    ap.add_argument("--labels", nargs="*", default=[], help="wave labels (default all)")
    ap.add_argument("--slice-minutes", type=int, default=60, help="whole minutes")
    ap.add_argument("--workers", type=int, default=1)
    ap.add_argument("--retries", type=int, default=2)
    ap.add_argument("--uri", help="SQLAlchemy URI (default: dwclib config.ini)")
    ap.add_argument("--timings", action="store_true", help="log dwclib phase timings")
    ap.add_argument("--dry-run", action="store_true", help="list the tasks and exit")
    args = ap.parse_args()
    if args.slice_minutes < 1 or args.workers < 1:
        ap.error("--slice-minutes and --workers must be at least 1")

    tasks = build_tasks(args)
    todo = [t for t in tasks if not t.path(args.out).exists()]
    print(f"{len(tasks)} tasks, {len(tasks) - len(todo)} already exported")
    if args.dry_run:
        for t in todo[:20]:
            print(f"  {t.kind:8s} {t.start:%Y-%m-%d %H:%M} {t.patient or ''}")
        return
    if not todo:
        return
    uri = args.uri or db.get_dwcuri()
    args.out.mkdir(parents=True, exist_ok=True)
    manifest = args.out / "manifest.csv"
    new_manifest = not manifest.exists()

    started = time.perf_counter()
    done = mib = errors = 0
    with open(manifest, "a", newline="") as fd:
        writer = csv.DictWriter(fd, fieldnames=MANIFEST_FIELDS)
        if new_manifest:
            writer.writeheader()

        def record(stats: dict) -> None:
            nonlocal done, mib, errors
            done += 1
            mib += stats["mib"]
            errors += stats["status"] == "error"
            stats["finished_at"] = datetime.now(timezone.utc).isoformat(
                timespec="seconds"
            )
            writer.writerow(stats)
            fd.flush()
            elapsed = time.perf_counter() - started
            eta = elapsed / done * (len(todo) - done)
            print(
                f"[{done}/{len(todo)}] {stats['kind']:8s} {stats['slice_start'][:16]} "
                f"{stats['patient'][:12]:12s} {stats['status']:6s} rows={stats['rows']} "
                f"{stats['mib']:.1f} MiB {stats['seconds']:.1f} s | "
                f"{mib / elapsed:.1f} MiB/s, eta {eta / 3600:.1f} h"
                + (f" | {stats['error'][:120]}" if stats["error"] else ""),
                flush=True,
            )

        run_all(todo, args, uri, record)
    total = time.perf_counter() - started
    print(f"done: {done} tasks, {errors} errors, {mib:.0f} MiB in {total / 60:.1f} min")
    if errors:
        print(f"rerun the same command to retry the failed slices (see {manifest})")


if __name__ == "__main__":
    main()

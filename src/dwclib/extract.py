"""Extract a cohort stay by stay to Parquet files, in several processes.

Each (stay, kind) task reads one stay with the public reader of that kind and
writes it to ``OUT_DIR/<kind>/<patientid>_<begin>_<end>.parquet``. Workers read
and write their own files: sending large frames back to the parent would cost
most of the gain. Existing files are skipped, so rerunning the same command
resumes an interrupted extraction.
"""

import argparse
import csv
import logging
import os
import re
import signal
import sys
import time
import uuid
from collections import Counter, deque
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy.engine import URL

from dwclib import read_alerts, read_enumerations, read_numerics, read_waves
from dwclib.common import db, fetch


@dataclass(frozen=True)
class Kind:
    """A public reader the extraction runs, and whether it filters by label."""

    read: Callable[..., pd.DataFrame]
    labels: bool = True


KINDS = {
    "numerics": Kind(read_numerics),
    "waves": Kind(read_waves),
    "enumerations": Kind(read_enumerations),
    "alerts": Kind(read_alerts, labels=False),
}
STATUSES = ("ok", "empty", "skipped", "failed")
MANIFEST_FIELDS = [
    "time",
    "kind",
    "patientid",
    "dtbegin",
    "dtend",
    "status",
    "rows",
    "seconds",
    "mib",
    "attempts",
    "error",
]
GUID = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", re.IGNORECASE)
WORKER_DIED = "worker process died (out of memory?)"

logger = logging.getLogger("dwclib.extract")


@dataclass(frozen=True)
class Task:
    kind: str
    patientid: str
    dtbegin: datetime  # naive UTC
    dtend: datetime
    path: Path


@dataclass(frozen=True)
class ReadOptions:
    """What every task passes to its reader, besides the stay."""

    labels: Mapping[str, list[str]] = field(default_factory=dict)
    uri: str | URL | None = None


def extract(
    stays: pd.DataFrame | str | Path,
    out_dir: str | Path,
    kinds: str | Iterable[str] | None = None,
    workers: int = 1,
    driver: str | None = None,
    labels: dict[str, list[str]] | None = None,
    retries: int = 2,
    uri: str | URL | None = None,
) -> pd.DataFrame:
    """Extracts stays to one Parquet file per stay and kind.

    Args:
        stays: A dataframe, or the path of a CSV file, with columns ``patientid``,
            ``dtbegin`` and ``dtend`` (one DWC patient id and a half-open window
            per row; naive bounds are UTC).
        out_dir: Output directory. Files go to ``<kind>/<name>.parquet`` with
            name ``<patientid>_<begin>_<end>``, bounds as compact UTC
            (``20260101T080000Z``), and a ``manifest.csv`` logs every task.
        kinds: Readers to run, some of ``numerics``, ``waves``,
            ``enumerations``, ``alerts``. None runs all of them.
        workers: Number of processes, each running one query at a time.
        driver: DWC driver for every worker (see
            :func:`dwclib.common.fetch.set_driver`). None keeps the current one.
        labels: Optional labels per kind, e.g. ``{"waves": ["II", "Pleth"]}``
            (not for alerts).
        retries: How many times a failed task is tried again.
        uri: Optional sqlalchemy URI, mainly for tests; defaults to the config.

    Returns:
        This run's manifest: one row per task with its status (``ok``,
        ``empty``, ``skipped`` when the file already existed, ``failed``),
        rows, seconds, MiB written, attempts and error.

    Raises:
        ValueError: If an argument or a row of ``stays`` is invalid.
    """
    if kinds is None:
        kinds = list(KINDS)
    kinds = [kinds] if isinstance(kinds, str) else list(dict.fromkeys(kinds))
    if unknown := set(kinds) - set(KINDS):
        raise ValueError(
            f"unknown kinds {sorted(unknown)}, expected some of {list(KINDS)}"
        )
    labels = labels or {}
    if bad := {k for k in labels if not (k in KINDS and KINDS[k].labels)}:
        raise ValueError(f"no label filter for {sorted(bad)}")
    if workers < 1 or retries < 0:
        raise ValueError("workers must be at least 1 and retries at least 0")
    if driver is not None:
        fetch.check_driver(driver)
    out = Path(out_dir)
    tasks = build_tasks(read_stays(stays), kinds, out)
    for kind in kinds:
        (out / kind).mkdir(parents=True, exist_ok=True)
        # Temporary files of a killed run: never renamed, they would pile up.
        for tmp in (out / kind).glob(".*.parquet.*.tmp"):
            tmp.unlink(missing_ok=True)

    manifest = out / "manifest.csv"
    new = not manifest.exists() or manifest.stat().st_size == 0
    rows: list[dict] = []
    counts: Counter[str] = Counter()
    busy = 0.0  # seconds spent in tasks that ran

    with open(manifest, "a", newline="") as fd:
        writer = csv.DictWriter(fd, fieldnames=MANIFEST_FIELDS)
        if new:
            writer.writeheader()

        def record(stats: dict) -> None:
            nonlocal busy
            stats["time"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            writer.writerow(stats)
            fd.flush()  # so the manifest survives a crash
            rows.append(stats)
            counts[stats["status"]] += 1
            if stats["status"] == "skipped":
                return
            busy += stats["seconds"]
            ran = len(rows) - counts["skipped"]
            eta = busy / ran * (len(tasks) - len(rows)) / workers
            logger.log(
                logging.WARNING if stats["status"] == "failed" else logging.INFO,
                "[%d/%d] %s %s %s %.1f s, eta %s%s",
                len(rows),
                len(tasks),
                stats["kind"],
                stats["patientid"],
                stats["status"],
                stats["seconds"],
                timedelta(seconds=round(eta)),
                f" | {stats['error']}" if stats["error"] else "",
            )

        todo = []
        for task in tasks:
            if task.path.exists():
                record(task_stats(task, status="skipped"))
            else:
                todo.append(task)
        logger.info(
            "%d tasks, %d already extracted, workers=%d",
            len(tasks),
            len(tasks) - len(todo),
            workers,
        )
        options = ReadOptions(labels, uri)
        with fetch.using_driver(driver) if driver else nullcontext():
            if workers == 1:
                run_serial(todo, options, retries, record)
            else:
                # Resolved here: spawned workers do not inherit set_driver.
                driver = fetch.configured_driver()
                run_pool(todo, options, retries, record, workers, driver)
    return pd.DataFrame(rows, columns=MANIFEST_FIELDS)


def read_stays(stays: pd.DataFrame | str | Path) -> pd.DataFrame:
    """The stays as validated ids and naive UTC bounds, without duplicates."""
    if not isinstance(stays, pd.DataFrame):
        stays = pd.read_csv(stays, dtype={"patientid": str})
    if missing := {"patientid", "dtbegin", "dtend"} - set(stays.columns):
        raise ValueError(f"stays: missing columns {sorted(missing)}")
    out, bad = [], []
    for i, (pid, begin, end) in enumerate(
        stays[["patientid", "dtbegin", "dtend"]].itertuples(index=False)
    ):
        try:
            pid = normal_id(pid)
            begin, end = db.naive_utc(begin), db.naive_utc(end)
            if end < begin:
                raise ValueError("dtend before dtbegin")
        except (ValueError, TypeError):
            bad.append(i)
            continue
        out.append((pid, begin, end))
    if bad:
        raise ValueError(
            f"stays: {len(bad)} invalid rows (by position, from 0): {bad[:10]}; "
            "each needs one patient id and dtbegin <= dtend"
        )
    return pd.DataFrame(
        out, columns=["patientid", "dtbegin", "dtend"]
    ).drop_duplicates()


def normal_id(patientid) -> str:
    """A patient id as one string: GUIDs (or uuid.UUID) in lower case.

    Lower case, as the readers return them, so that the same GUID in two cases
    is one stay and one file name.
    """
    if isinstance(patientid, uuid.UUID):
        return str(patientid)
    if not isinstance(patientid, str) or not patientid:
        raise ValueError("patientid must be a single id")
    return patientid.lower() if GUID.fullmatch(patientid) else patientid


def stay_name(patientid: str, begin: datetime, end: datetime) -> str:
    """File name of a stay: ``<patientid>_<begin>_<end>``, bounds in UTC."""
    # DWC ids are GUIDs; anything else is made safe for a file name.
    pid = re.sub(r"[^0-9A-Za-z-]", "_", patientid)
    return f"{pid}_{begin:%Y%m%dT%H%M%SZ}_{end:%Y%m%dT%H%M%SZ}"


def build_tasks(stays: pd.DataFrame, kinds: list[str], out: Path) -> list[Task]:
    tasks = []
    for pid, begin, end in stays.itertuples(index=False):
        name = stay_name(pid, begin, end)
        for kind in kinds:
            path = out / kind / f"{name}.parquet"
            tasks.append(Task(kind, pid, begin, end, path))
    # Case-insensitive, as the file systems of macOS and Windows are.
    if len({str(t.path).casefold() for t in tasks}) < len(tasks):
        raise ValueError("stays: distinct stays map to the same file name")
    return tasks


def read(task: Task, options: ReadOptions) -> pd.DataFrame:
    """Run the public reader of the task's kind."""
    kind = KINDS[task.kind]
    extra = {"labels": options.labels.get(task.kind)} if kind.labels else {}
    return kind.read(task.patientid, task.dtbegin, task.dtend, uri=options.uri, **extra)


def write_parquet(df: pd.DataFrame, path: Path) -> None:
    # Hidden temporary name: Parquet dataset readers skip files starting with
    # ".", and a leftover from a killed run is never taken for a finished file.
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        df.to_parquet(tmp, compression="zstd")
        # On disk before the rename: after a power loss, a file that exists
        # is complete, not empty.
        with open(tmp, "rb+") as fd:
            os.fsync(fd.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    fsync_dir(path.parent)


def fsync_dir(path: Path) -> None:
    """Persist a rename in ``path``, where the platform allows it."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:  # Windows cannot open a directory
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def task_stats(task: Task, **values) -> dict:
    stats = {
        "kind": task.kind,
        "patientid": task.patientid,
        "dtbegin": task.dtbegin.isoformat() + "Z",
        "dtend": task.dtend.isoformat() + "Z",
        "rows": 0,
        "seconds": 0.0,
        "mib": 0.0,
        "attempts": 0,
        "error": "",
    }
    return {**stats, **values}


def run_task(task: Task, options: ReadOptions) -> dict:
    """Read and write one task, once. Runs in a worker: never raises."""
    if task.path.exists():
        return task_stats(task, status="skipped")
    t0 = time.perf_counter()
    try:
        df = read(task, options)
        write_parquet(df, task.path)
    except Exception as e:  # noqa: BLE001  (recorded in the manifest)
        stats = task_stats(task, status="failed", error=error_text(e))
    else:
        mib = round(task.path.stat().st_size / 2**20, 3)
        status = "ok" if len(df) else "empty"
        stats = task_stats(task, status=status, rows=len(df), mib=mib)
    stats["seconds"] = round(time.perf_counter() - t0, 2)
    return stats


def error_text(e: BaseException) -> str:
    # The message comes from the database driver and may quote a value
    # (conversion errors): kept short, on one line.
    return " ".join(f"{type(e).__name__}: {e}".split())[:300]


class Retrier:
    """Counts attempts; records a task once it succeeds or runs out of retries."""

    def __init__(self, retries: int, record):
        self.retries, self.record = retries, record
        self.attempts: Counter[Task] = Counter()

    def should_retry(self, task: Task, stats: dict) -> bool:
        """Count the attempt; True if it failed with retries left, else record it."""
        self.attempts[task] += 1
        stats["attempts"] = self.attempts[task]
        if stats["status"] == "failed" and self.attempts[task] <= self.retries:
            logger.warning(
                "%s %s: retrying after %s",
                stats["kind"],
                stats["patientid"],
                stats["error"],
            )
            return True
        self.record(stats)
        return False


def run_serial(todo: list[Task], options: ReadOptions, retries: int, record):
    # Failed tasks go to the back of the queue: a transient error has time to
    # clear before they are tried again.
    pending, retrier = deque(todo), Retrier(retries, record)
    while pending:
        task = pending.popleft()
        if retrier.should_retry(task, run_task(task, options)):
            pending.append(task)


def init_worker(driver: str | None) -> None:
    # Ctrl-C reaches the whole process group: workers finish their task and
    # the parent stops submitting new ones.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    fetch.set_driver(driver)


def run_pool(
    todo: list[Task],
    options: ReadOptions,
    retries: int,
    record,
    workers: int,
    driver: str | None,
) -> None:
    """Run the tasks in worker processes, one in flight per worker.

    A worker that dies (out of memory, a crash in the driver) breaks the pool
    and every task in flight with it. Those run again one at a time, each in a
    pool of one worker, so that only a task that kills its worker counts a
    failed attempt; then a new pool goes on with the rest.
    """
    pending, retrier = deque(todo), Retrier(retries, record)
    while pending:
        suspects = run_pool_until_broken(
            pending, pending, workers, options, retrier, driver
        )
        for task in suspects:
            alone = deque([task])
            if run_pool_until_broken(alone, pending, 1, options, retrier, driver):
                stats = task_stats(task, status="failed", error=WORKER_DIED)
                if retrier.should_retry(task, stats):
                    pending.append(task)
            pending.extend(alone)  # not started: the new pool broke first


def run_pool_until_broken(
    queue: deque[Task],
    retry_queue: deque[Task],
    workers: int,
    options: ReadOptions,
    retrier: Retrier,
    driver: str | None,
) -> list[Task]:
    """Run tasks from ``queue`` in a new pool until it is empty or the pool breaks.

    Tasks to retry go to the back of ``retry_queue``. Returns the tasks in
    flight when the pool broke, their attempt not counted.
    """
    with ProcessPoolExecutor(
        workers, initializer=init_worker, initargs=(driver,)
    ) as pool:
        inflight: dict = {}
        suspects: list[Task] = []
        broken = False
        try:
            while queue or inflight:
                while queue and not broken and len(inflight) < workers:
                    task = queue.popleft()
                    try:
                        inflight[pool.submit(run_task, task, options)] = task
                    except BrokenProcessPool:
                        # A worker died since the last wait: the futures in
                        # flight fail next, and this task did not start.
                        queue.appendleft(task)
                        broken = True
                if broken and not inflight:
                    break
                finished, _ = wait(inflight, return_when=FIRST_COMPLETED)
                for future in finished:
                    task = inflight.pop(future)
                    try:
                        stats = future.result()
                    except BrokenProcessPool:
                        broken = True
                        suspects.append(task)
                        continue
                    except Exception as e:  # noqa: BLE001
                        stats = task_stats(task, status="failed", error=error_text(e))
                    if retrier.should_retry(task, stats):
                        retry_queue.append(task)
        except KeyboardInterrupt:
            logger.warning("interrupted: finishing %d tasks in flight", len(inflight))
            pool.shutdown(cancel_futures=True)
            for future, task in inflight.items():
                if not future.cancelled() and future.exception() is None:
                    retrier.should_retry(task, future.result())
            raise
    return suspects


def main(argv: list[str] | None = None) -> int:
    """Command line: ``dwclib-extract STAYS.csv OUT_DIR [options]``."""
    ap = argparse.ArgumentParser(
        prog="dwclib-extract",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument(
        "stays", type=Path, metavar="STAYS", help="CSV: patientid, dtbegin, dtend"
    )
    ap.add_argument("out_dir", type=Path, metavar="OUT_DIR", help="output directory")
    ap.add_argument(
        "--workers", type=int, default=1, help="processes (default: 1, try 2 to 4)"
    )
    ap.add_argument(
        "--kinds",
        nargs="+",
        choices=list(KINDS),
        default=list(KINDS),
        metavar="KIND",
        help=f"some of {', '.join(KINDS)} (default: all)",
    )
    ap.add_argument("--driver", choices=fetch.DRIVERS, help="default: config.ini")
    ap.add_argument("--retries", type=int, default=2, help="per task (default: 2)")
    args = ap.parse_args(argv)
    if not args.stays.is_file():
        ap.error(f"{args.stays}: no such file")
    logging.basicConfig(format="%(asctime)s %(message)s")
    logger.setLevel(logging.INFO)

    started = time.perf_counter()
    try:
        manifest = extract(
            args.stays,
            args.out_dir,
            kinds=args.kinds,
            workers=args.workers,
            driver=args.driver,
            retries=args.retries,
        )
    except ValueError as e:  # invalid stays or options
        ap.error(str(e))
    except KeyboardInterrupt:
        print("interrupted: rerun the same command to resume", file=sys.stderr)
        return 130
    counts = manifest["status"].value_counts()
    summary = ", ".join(f"{counts.get(s, 0)} {s}" for s in STATUSES)
    print(f"{len(manifest)} tasks: {summary} in {time.perf_counter() - started:.0f} s")
    if counts.get("failed", 0):
        print(f"failed tasks are in {args.out_dir / 'manifest.csv'}; rerun to retry")
        return 1
    return 0

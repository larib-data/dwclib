"""dwclib.extract on the SQLite copy of the DWC tables (conftest.py)."""

import multiprocessing
import os
import uuid
from concurrent.futures import Future, ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
import sqlalchemy as sa
from conftest import OTHER, PID, T0, attach_export

import dwclib.extract as ex
from dwclib import read_alerts, read_enumerations, read_numerics, read_waves
from dwclib.common import db, fetch
from dwclib.extract import init_worker, run_task

END = T0 + timedelta(minutes=3)
READERS = {
    "numerics": read_numerics,
    "waves": read_waves,
    "enumerations": read_enumerations,
    "alerts": read_alerts,
}


def stays(begin=T0, end=END) -> pd.DataFrame:
    return pd.DataFrame({"patientid": [PID, OTHER], "dtbegin": begin, "dtend": end})


def files(out) -> dict[str, bytes]:
    return {
        str(p.relative_to(out)): p.read_bytes() for p in sorted(out.rglob("*.parquet"))
    }


def spawned_worker(driver):
    # Spawned workers do not inherit the fixture's event listener.
    attach_export(os.environ["DWCLIB_TEST_EXPORT_DB"])
    init_worker(driver)


@pytest.fixture
def spawn_pool(dwc, monkeypatch):
    """Workers started with spawn (as on macOS) that see the SQLite tables."""
    export_db = Path(sa.make_url(dwc).database or "").with_name("export.db")
    monkeypatch.setenv("DWCLIB_TEST_EXPORT_DB", str(export_db))
    monkeypatch.setattr(ex, "init_worker", spawned_worker)
    ctx = multiprocessing.get_context("spawn")
    pool = partial(ProcessPoolExecutor, mp_context=ctx)
    monkeypatch.setattr(ex, "ProcessPoolExecutor", pool)


def test_writes_what_the_readers_return(dwc, tmp_path):
    out = tmp_path / "out"
    manifest = ex.extract(stays(), out, uri=dwc)
    assert len(manifest) == 8
    assert (out / "waves" / f"{PID}_20260101T080000Z_20260101T080300Z.parquet").exists()
    for kind, pid in manifest[["kind", "patientid"]].itertuples(index=False):
        path = out / kind / f"{ex.stay_name(pid, T0, END)}.parquet"
        expected = READERS[kind](pid, T0, END, uri=dwc)
        got = pd.read_parquet(path)
        if expected.empty:
            # Parquet has no second resolution: the empty index comes back in ms.
            assert got.empty and list(got.columns) == list(expected.columns)
            continue
        # Parquet keeps column names, not the dtype of the columns index.
        pd.testing.assert_frame_equal(got, expected, check_column_type=False)
    ok = manifest.set_index(["kind", "patientid"])["status"]
    assert set(ok.xs(PID, level="patientid")) == {"ok"}
    # The other patient only has numerics: the rest are empty files.
    assert ok[("numerics", OTHER)] == "ok"
    assert ok[("waves", OTHER)] == ok[("alerts", OTHER)] == "empty"
    assert pd.read_parquet(
        out / "waves" / f"{ex.stay_name(OTHER, T0, END)}.parquet"
    ).empty
    assert (manifest["attempts"] == 1).all()
    assert len(pd.read_csv(out / "manifest.csv")) == 8
    assert not list(out.rglob(".*"))


def test_labels_are_passed_to_the_readers(dwc, tmp_path):
    out = tmp_path / "out"
    ex.extract(stays(), out, kinds=["numerics"], labels={"numerics": ["ART"]}, uri=dwc)
    df = pd.read_parquet(out / "numerics" / f"{ex.stay_name(PID, T0, END)}.parquet")
    assert list(df.columns) == ["ARTm"]
    with pytest.raises(ValueError, match="alerts"):
        ex.extract(stays(), out, labels={"alerts": ["x"]}, uri=dwc)


def test_two_workers_write_the_same_files(dwc, tmp_path, spawn_pool):
    one = ex.extract(stays(), tmp_path / "one", uri=dwc)
    two = ex.extract(stays(), tmp_path / "two", workers=2, uri=dwc)
    assert files(tmp_path / "one") == files(tmp_path / "two")
    assert sorted(one["status"]) == sorted(two["status"])
    assert not list((tmp_path / "two").rglob(".*"))


def dies_once(task, *args):
    # Runs in a worker: the first attempt at PID's alerts kills it.
    marker = Path(os.environ["DWCLIB_TEST_EXPORT_DB"]).with_name("died")
    if task.kind == "alerts" and task.patientid == PID and not marker.exists():
        marker.touch()
        os._exit(1)
    return run_task(task, *args)


def test_a_dead_worker_is_replaced(dwc, tmp_path, spawn_pool, monkeypatch):
    monkeypatch.setattr(ex, "run_task", dies_once)
    manifest = ex.extract(stays(), tmp_path / "out", workers=2, uri=dwc)
    assert set(manifest["status"]) == {"ok", "empty"}
    # Run again alone, it did not die: no task counts a failed attempt.
    assert (manifest["attempts"] == 1).all()


def test_rerun_skips_everything(dwc, tmp_path):
    out = tmp_path / "out"
    ex.extract(stays(), out, uri=dwc)
    before = {p: p.stat().st_mtime_ns for p in out.rglob("*.parquet")}
    again = ex.extract(stays(), out, uri=dwc)
    assert set(again["status"]) == {"skipped"}
    assert {p: p.stat().st_mtime_ns for p in out.rglob("*.parquet")} == before
    assert len(pd.read_csv(out / "manifest.csv")) == 16


def test_failed_task_is_retried_then_recorded(dwc, tmp_path, monkeypatch):
    calls = []

    def broken(patientid, *args, **kwargs):
        if patientid == PID:
            calls.append(patientid)
            raise RuntimeError("connection reset")
        return read_alerts(patientid, *args, **kwargs)

    monkeypatch.setitem(ex.KINDS, "alerts", ex.Kind(broken, labels=False))
    out = tmp_path / "out"
    manifest = ex.extract(stays(), out, retries=2, uri=dwc).set_index(
        ["kind", "patientid"]
    )
    failed = manifest.loc[("alerts", PID)]
    assert failed["status"] == "failed"
    assert failed["attempts"] == 3 and len(calls) == 3
    assert failed["error"] == "RuntimeError: connection reset"
    assert not (out / "alerts" / f"{ex.stay_name(PID, T0, END)}.parquet").exists()
    assert (manifest["status"] == "failed").sum() == 1
    # A rerun tries it again.
    monkeypatch.setitem(ex.KINDS, "alerts", ex.Kind(read_alerts, labels=False))
    again = ex.extract(stays(), out, uri=dwc)
    assert (again["status"] == "ok").sum() == 1


def test_empty_stay(dwc, tmp_path):
    out = tmp_path / "out"
    begin = T0 - timedelta(hours=2)
    manifest = ex.extract(stays(begin, T0), out, uri=dwc)
    assert set(manifest["status"]) == {"empty"}
    assert (manifest["rows"] == 0).all()
    assert len(files(out)) == 8
    path = out / "numerics" / f"{ex.stay_name(PID, begin, T0)}.parquet"
    assert pd.read_parquet(path).empty


def test_paris_bounds_are_the_utc_files(dwc, tmp_path):
    paris = ZoneInfo("Europe/Paris")
    begin = datetime(2026, 1, 1, 9, 0, tzinfo=paris)  # T0 in UTC
    ex.extract(stays(), tmp_path / "utc", uri=dwc)
    ex.extract(stays(begin, begin + (END - T0)), tmp_path / "paris", uri=dwc)
    assert files(tmp_path / "utc") == files(tmp_path / "paris")


def test_invalid_stays(tmp_path):
    with pytest.raises(ValueError, match="missing columns"):
        ex.extract(pd.DataFrame({"patientid": [PID]}), tmp_path)
    bad = pd.DataFrame(
        {
            "patientid": [[PID, OTHER], PID, PID],
            "dtbegin": [T0, END, "not a date"],
            "dtend": [END, T0, END],
        }
    )
    with pytest.raises(ValueError, match=r"3 invalid rows.*\[0, 1, 2\]"):
        ex.extract(bad, tmp_path)
    with pytest.raises(ValueError, match="kinds"):
        ex.extract(stays(), tmp_path, kinds=["vitals"])
    assert ex.stay_name("a/b c", T0, END) == "a_b_c_20260101T080000Z_20260101T080300Z"


def test_cli(dwc, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(db, "dwcuri", sa.make_url(dwc))
    csv = tmp_path / "stays.csv"
    stays("2026-01-01T08:00:00Z", "2026-01-01T09:03:00+01:00").to_csv(csv, index=False)
    out = tmp_path / "out"
    assert ex.main([str(csv), str(out), "--kinds", "numerics", "waves"]) == 0
    assert sorted(files(out)) == sorted(
        f"{kind}/{ex.stay_name(pid, T0, END)}.parquet"
        for kind in ("numerics", "waves")
        for pid in (PID, OTHER)
    )
    assert "4 tasks: 3 ok, 1 empty, 0 skipped, 0 failed" in capsys.readouterr().out

    def fails(*args, **kwargs) -> pd.DataFrame:
        raise ZeroDivisionError

    monkeypatch.setitem(ex.KINDS, "alerts", ex.Kind(fails, labels=False))
    assert ex.main([str(csv), str(out), "--kinds", "alerts", "--retries", "0"]) == 1
    assert "2 failed" in capsys.readouterr().out
    # Validated once, by extract: a usage error.
    with pytest.raises(SystemExit) as usage:
        ex.main([str(csv), str(out), "--workers", "0"])
    assert usage.value.code == 2
    assert "workers must be at least 1" in capsys.readouterr().err


def test_interrupt_keeps_finished_files(dwc, tmp_path, monkeypatch):
    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setitem(ex.KINDS, "enumerations", ex.Kind(interrupted))
    out = tmp_path / "out"
    with pytest.raises(KeyboardInterrupt):
        ex.extract(stays(), out, uri=dwc)
    # Stay by stay, kind by kind: PID's numerics and waves were done.
    assert sorted(files(out)) == sorted(
        f"{kind}/{ex.stay_name(PID, T0, END)}.parquet" for kind in ("numerics", "waves")
    )
    assert len(pd.read_csv(out / "manifest.csv")) == 2
    assert not list(out.rglob(".*"))
    monkeypatch.setattr(db, "dwcuri", sa.make_url(dwc))
    csv = tmp_path / "stays.csv"
    stays().to_csv(csv, index=False)
    assert ex.main([str(csv), str(out)]) == 130


def test_driver_is_restored(dwc, tmp_path):
    with pytest.raises(ValueError, match="driver"):
        ex.extract(stays(), tmp_path, driver="odbc", uri=dwc)
    with fetch.using_driver("mssql-python"):
        ex.extract(stays(), tmp_path, kinds=["numerics"], driver="pymssql", uri=dwc)
        assert fetch.configured_driver() == "mssql-python"
    assert fetch.set_driver(None) is None


DEADLY = "deadly"  # its task kills the worker that runs it, every time


class FakeFuture(Future):
    pool: "FakePool"


class FakePool:
    """A process pool run in the test process, whose workers die on cue.

    With ``race``, the worker of a DEADLY task dies while another task
    finishes: the parent gets that result first, then its next submit raises.
    """

    race = False
    sizes: list[int] = []

    def __init__(self, workers, initializer=None, initargs=()):
        self.inflight: dict[FakeFuture, tuple] = {}
        self.broken = False
        FakePool.sizes.append(workers)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def shutdown(self, cancel_futures=False):
        pass

    def submit(self, fn, task, options):
        if self.broken:
            raise BrokenProcessPool("a worker died")
        future = FakeFuture()
        future.pool = self
        self.inflight[future] = (fn, task, options)
        return future

    def run(self):
        """Settle the futures in flight, as wait() would see them."""
        deadly = any(task.patientid == DEADLY for _, task, _ in self.inflight.values())
        if deadly and not self.broken and self.race:
            self.broken = True
            for future, (fn, task, options) in list(self.inflight.items()):
                if task.patientid != DEADLY:
                    del self.inflight[future]
                    future.set_result(fn(task, options))
                    return
        self.broken = self.broken or deadly
        for future, (fn, task, options) in self.inflight.items():
            if self.broken:
                future.set_exception(BrokenProcessPool("a worker died"))
            else:
                future.set_result(fn(task, options))
        self.inflight.clear()


def fake_wait(futures, return_when):
    next(iter(futures)).pool.run()
    done = {f for f in futures if f.done()}
    return done, set(futures) - done


@pytest.fixture
def fake_pool(monkeypatch):
    monkeypatch.setattr(FakePool, "sizes", [])
    monkeypatch.setattr(ex, "ProcessPoolExecutor", FakePool)
    monkeypatch.setattr(ex, "wait", fake_wait)
    monkeypatch.setattr(
        ex, "run_task", lambda task, _: ex.task_stats(task, status="ok")
    )
    return FakePool


def deadly_stays() -> pd.DataFrame:
    pids = ["a", DEADLY, "b", "c"]
    return pd.DataFrame({"patientid": pids, "dtbegin": T0, "dtend": END})


def attempts(manifest) -> dict[str, tuple[str, int]]:
    return {
        pid: (status, n)
        for pid, status, n in manifest[["patientid", "status", "attempts"]].values
    }


def test_only_the_task_that_kills_its_worker_counts_attempts(tmp_path, fake_pool):
    manifest = ex.extract(
        deadly_stays(), tmp_path, kinds="numerics", workers=2, retries=1
    )
    assert attempts(manifest) == {
        "a": ("ok", 1),  # in flight when the pool broke
        DEADLY: ("failed", 2),
        "b": ("ok", 1),
        "c": ("ok", 1),
    }
    assert manifest.set_index("patientid").loc[DEADLY, "error"] == ex.WORKER_DIED
    assert 1 in fake_pool.sizes  # the suspects ran alone


def test_a_pool_broken_before_submit_loses_no_task(tmp_path, fake_pool, monkeypatch):
    monkeypatch.setattr(fake_pool, "race", True)
    manifest = ex.extract(
        deadly_stays(), tmp_path, kinds="numerics", workers=2, retries=0
    )
    assert attempts(manifest) == {
        "a": ("ok", 1),
        DEADLY: ("failed", 1),
        "b": ("ok", 1),  # its submit raised: run in the next pool
        "c": ("ok", 1),
    }


def test_ids_are_normalised(tmp_path):
    guid = uuid.UUID("8C7E5A0E-3B1A-4F0E-9D2B-0A1B2C3D4E5F")
    found = ex.read_stays(
        pd.DataFrame(
            {
                # pymssql's uuid.UUID, and the same GUID in upper case.
                "patientid": [guid, str(guid).upper(), "Bed-3"],
                "dtbegin": T0,
                "dtend": END,
            }
        )
    )
    assert found["patientid"].tolist() == [str(guid), "Bed-3"]
    # Not GUIDs: kept, but the files of two cases would be one on macOS.
    case_variants = pd.DataFrame(
        {"patientid": ["bed-3", "Bed-3"], "dtbegin": T0, "dtend": END}
    )
    with pytest.raises(ValueError, match="same file name"):
        ex.extract(case_variants, tmp_path)


def test_leftovers_of_a_killed_run(dwc, tmp_path, monkeypatch):
    out = tmp_path / "out"
    tmp = out / "numerics" / f".{ex.stay_name(PID, T0, END)}.parquet.999.tmp"
    tmp.parent.mkdir(parents=True)
    tmp.write_bytes(b"half a file")
    (out / "manifest.csv").touch()  # created, then killed before the header
    synced = []
    real_fsync = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: synced.append(fd) or real_fsync(fd))
    ex.extract(stays(), out, kinds="numerics", uri=dwc)
    assert not tmp.exists()
    assert len(pd.read_csv(out / "manifest.csv")) == 2
    assert len(synced) >= 2  # each file before its rename


def test_error_text_is_one_short_line():
    error = ValueError("Conversion failed\nwhen converting '42x' " + "x" * 400)
    text = ex.error_text(error)
    assert text.startswith("ValueError: Conversion failed when converting")
    assert len(text) == 300 and "\n" not in text

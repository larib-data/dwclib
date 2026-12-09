"""dwclib.extract on the SQLite copy of the DWC tables (conftest.py)."""

import multiprocessing
import os
from concurrent.futures import ProcessPoolExecutor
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
from dwclib.common import db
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
    died = manifest.set_index(["kind", "patientid"]).loc[("alerts", PID)]
    assert died["attempts"] == 2 and died["status"] == "ok"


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

    monkeypatch.setattr(ex, "read_alerts", broken)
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
    monkeypatch.setattr(ex, "read_alerts", read_alerts)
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

    monkeypatch.setattr(ex, "read_alerts", lambda *a, **k: 1 / 0)
    assert ex.main([str(csv), str(out), "--kinds", "alerts", "--retries", "0"]) == 1
    assert "2 failed" in capsys.readouterr().out


def test_interrupt_keeps_finished_files(dwc, tmp_path, monkeypatch):
    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(ex, "read_enumerations", interrupted)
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
    ex.extract(stays(), tmp_path, kinds=["numerics"], driver="pymssql", uri=dwc)
    assert db._driver_override is None

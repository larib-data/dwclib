"""The DWC readers end to end on a SQLite copy of the ``_Export`` tables.

A SQLite database is attached as the ``_Export`` schema on every connection,
so the readers' table reflection and queries run unchanged (the MSSQL
``WITH (NOLOCK)`` hints are not rendered for SQLite).
"""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest
import sqlalchemy as sa
import sqlalchemy.event

from dwclib import (
    read_alerts,
    read_enumerations,
    read_numerics,
    read_patients_dwc_native,
    read_waves,
)
from dwclib.patients.patients import build_query_dwc_native

T0 = datetime(2026, 1, 1, 8, 0)
PID, OTHER = "pid-a", "pid-b"


@pytest.fixture
def dwc(tmp_path):
    """A SQLite URI whose connections see the DWC ``_Export`` tables."""
    export_db = str(tmp_path / "export.db")

    def attach(dbapi_conn, _record):
        dbapi_conn.execute(f"ATTACH DATABASE '{export_db}' AS \"_Export\"")

    sa.event.listen(sa.engine.Engine, "connect", attach)
    try:
        meta = sa.MetaData(schema="_Export")
        sa.Table(
            "Numeric_",
            meta,
            sa.Column("Id", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("Label", sa.String),
            sa.Column("SubLabel", sa.String),
        )
        sa.Table(
            "NumericValue_",
            meta,
            sa.Column("NumericId", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("Value", sa.Float),
        )
        sa.Table(
            "Wave_",
            meta,
            sa.Column("Id", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("Label", sa.String),
            sa.Column("SamplePeriod", sa.Integer),
            sa.Column("CalibrationAbsUpper", sa.Float),
            sa.Column("CalibrationAbsLower", sa.Float),
            sa.Column("CalibrationScaledUpper", sa.Integer),
            sa.Column("CalibrationScaledLower", sa.Integer),
        )
        sa.Table(
            "WaveSample_",
            meta,
            sa.Column("WaveId", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("WaveSamples", sa.LargeBinary),
        )
        sa.Table(
            "Enumeration_",
            meta,
            sa.Column("Id", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("Label", sa.String),
        )
        sa.Table(
            "EnumerationValue_",
            meta,
            sa.Column("EnumerationId", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("Value", sa.String),
        )
        sa.Table(
            "Alert_",
            meta,
            sa.Column("AlertId", sa.String),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("Source", sa.Integer),
            sa.Column("Code", sa.Integer),
            sa.Column("Label", sa.String),
        )
        sa.Table(
            "Patient_",
            meta,
            sa.Column("Id", sa.String),
            sa.Column("Timestamp", sa.DateTime),
            sa.Column("BedLabel", sa.String),
            sa.Column("AdmitState", sa.Integer),
            sa.Column("ClinicalUnit", sa.String),
            sa.Column("Gender", sa.String),
        )
        uri = f"sqlite:///{tmp_path / 'main.db'}"
        engine = sa.create_engine(uri)
        meta.create_all(engine)
        t = meta.tables
        with engine.begin() as conn:
            # Numeric rows: a new Id each minute, as in DWC (values join on Id).
            for minute in range(3):
                ts = T0 + timedelta(minutes=minute)
                conn.execute(
                    t["_Export.Numeric_"].insert(),
                    [
                        {
                            "Id": 10 * minute + 1,
                            "TimeStamp": ts,
                            "Label": "ART",
                            "SubLabel": "ARTm",
                        },
                        {
                            "Id": 10 * minute + 2,
                            "TimeStamp": ts,
                            "Label": "FC",
                            "SubLabel": "FC",
                        },
                    ],
                )
                conn.execute(
                    t["_Export.NumericValue_"].insert(),
                    [
                        {
                            "NumericId": 10 * minute + 1,
                            "TimeStamp": ts,
                            "PatientId": PID,
                            "Value": 70 + minute,
                        },
                        {
                            "NumericId": 10 * minute + 2,
                            "TimeStamp": ts,
                            "PatientId": PID,
                            "Value": 60.0,
                        },
                        {
                            "NumericId": 10 * minute + 1,
                            "TimeStamp": ts,
                            "PatientId": OTHER,
                            "Value": 99.0,
                        },
                        {
                            "NumericId": 10 * minute + 2,
                            "TimeStamp": ts,
                            "PatientId": PID,
                            "Value": None,
                        },
                    ],
                )
            conn.execute(
                t["_Export.Enumeration_"].insert(),
                [
                    {"Id": m, "TimeStamp": T0 + timedelta(minutes=m), "Label": "Mode"}
                    for m in range(3)
                ],
            )
            conn.execute(
                t["_Export.EnumerationValue_"].insert(),
                [
                    {
                        "EnumerationId": m,
                        "TimeStamp": T0 + timedelta(minutes=m),
                        "PatientId": PID,
                        "Value": f"mode-{m}",
                    }
                    for m in range(3)
                ],
            )
            # Two alerts, each seen at two times (one row per alert once read).
            conn.execute(
                t["_Export.Alert_"].insert(),
                [
                    {
                        "AlertId": f"alert-{m // 2}",
                        "TimeStamp": T0 + timedelta(seconds=20 * m),
                        "PatientId": PID,
                        "Source": 1,
                        "Code": 2,
                        "Label": "ART haute",
                    }
                    for m in range(4)
                ],
            )
            conn.execute(
                t["_Export.Wave_"].insert(),
                [
                    {
                        "Id": 7,
                        "TimeStamp": T0,
                        "Label": "II",
                        "SamplePeriod": 4,
                        "CalibrationAbsUpper": 1.0,
                        "CalibrationAbsLower": -1.0,
                        "CalibrationScaledUpper": 1000,
                        "CalibrationScaledLower": 0,
                    }
                ],
            )
            conn.execute(
                t["_Export.WaveSample_"].insert(),
                [
                    {
                        "WaveId": 7,
                        "TimeStamp": T0,
                        "PatientId": PID,
                        "WaveSamples": np.array([0, 500, 1000], "<i2").tobytes(),
                    }
                ],
            )
            conn.execute(
                t["_Export.Patient_"].insert(),
                [
                    {
                        "Id": PID,
                        "Timestamp": T0,
                        "BedLabel": "BLOC3",
                        "ClinicalUnit": "BLOC",
                    },
                    {
                        "Id": PID,
                        "Timestamp": T0 + timedelta(hours=2),
                        "BedLabel": "BLOC3",
                        "ClinicalUnit": "BLOC",
                    },
                ],
            )
        engine.dispose()
        yield uri
    finally:
        sa.event.remove(sa.engine.Engine, "connect", attach)


def test_read_numerics_long(dwc):
    df = read_numerics(PID, T0, T0 + timedelta(minutes=2), pivot=False, uri=dwc)
    # Half-open window: minutes 0 and 1; null values and the other patient dropped.
    assert len(df) == 4
    assert set(df["PatientId"]) == {PID}
    assert str(pd.DatetimeIndex(df.index).tz) == "UTC"
    assert df["Value"].dtype == np.float32
    art = df[df["SubLabel"] == "ARTm"]["Value"].tolist()
    assert art == [70.0, 71.0]


def test_read_numerics_pivot_and_filters(dwc):
    df = read_numerics([PID], T0, T0 + timedelta(minutes=3), labels=["ART"], uri=dwc)
    # A one-element list is a single patient: the PatientId level is dropped.
    assert list(df.columns) == ["ARTm"]
    assert df["ARTm"].tolist() == [70.0, 71.0, 72.0]
    both = read_numerics(
        [PID, OTHER], T0, T0 + timedelta(minutes=1), sublabels=["ARTm"], uri=dwc
    )
    assert set(both.columns) == {(PID, "ARTm"), (OTHER, "ARTm")}


def test_read_numerics_empty_window(dwc):
    df = read_numerics(PID, T0 - timedelta(hours=1), T0, uri=dwc)
    assert df.empty
    assert list(df.columns) == ["PatientId", "Label", "SubLabel", "Value"]


def test_read_waves_unfolds_and_calibrates(dwc):
    df = read_waves(PID, T0, T0 + timedelta(seconds=1), uri=dwc)
    assert list(df.columns) == ["II"]
    np.testing.assert_allclose(df["II"].to_numpy(), [-1.0, 0.0, 1.0])
    start = pd.Timestamp(T0, tz="UTC")
    assert list(df.index) == [
        start + pd.Timedelta(milliseconds=4 * i) for i in range(3)
    ]
    assert read_waves(OTHER, T0, T0 + timedelta(seconds=1), uri=dwc).empty


def test_native_patient_query(dwc):
    q = build_query_dwc_native(dwc, PID, T0, None, "BLOC", None)
    with sa.create_engine(dwc).connect() as conn:
        rows = conn.execute(q).mappings().all()
    assert len(rows) == 1
    row = rows[0]
    assert (row["patientid"], row["bedlabel"], row["clinicalunit"]) == (
        PID,
        "BLOC3",
        "BLOC",
    )
    assert pd.Timestamp(row["data_end"]) - pd.Timestamp(row["data_begin"]) == (
        pd.Timedelta(hours=2)
    )


def test_read_waves_null_calibration_is_identity(dwc):
    later = T0 + timedelta(seconds=10)
    wave = sa.table(
        "Wave_",
        sa.column("Id"),
        sa.column("TimeStamp", sa.DateTime),
        sa.column("Label"),
        sa.column("SamplePeriod"),
        schema="_Export",
    )
    sample = sa.table(
        "WaveSample_",
        sa.column("WaveId"),
        sa.column("TimeStamp", sa.DateTime),
        sa.column("PatientId"),
        sa.column("WaveSamples", sa.LargeBinary),
        schema="_Export",
    )
    with sa.create_engine(dwc).begin() as conn:
        conn.execute(
            wave.insert(),
            {"Id": 8, "TimeStamp": later, "Label": "Pleth", "SamplePeriod": 8},
        )
        conn.execute(
            sample.insert(),
            {
                "WaveId": 8,
                "TimeStamp": later,
                "PatientId": PID,
                "WaveSamples": np.array([7, -3], "<i2").tobytes(),
            },
        )
    df = read_waves(PID, T0, T0 + timedelta(minutes=1), uri=dwc)
    assert df["Pleth"].dropna().tolist() == [7.0, -3.0]
    np.testing.assert_allclose(df["II"].dropna().to_numpy(), [-1.0, 0.0, 1.0])


def test_wave_chunks_for_several_patients(dwc):
    from dwclib.common.waves import run_waves_query

    window = (T0, T0 + timedelta(seconds=1))
    assert len(run_waves_query(dwc, *window, [PID, OTHER], [])) == 1
    assert run_waves_query(dwc, *window, [OTHER], []).empty
    assert len(run_waves_query(dwc, *window, None, [])) == 1


def test_read_waves_refuses_several_patients(dwc):
    window = (T0, T0 + timedelta(seconds=1))
    with pytest.raises(ValueError, match="single patient"):
        read_waves([PID, OTHER], *window, uri=dwc)  # ty: ignore[invalid-argument-type]
    # A one-element list is one patient.
    one = read_waves([PID], *window, uri=dwc)  # ty: ignore[invalid-argument-type]
    assert list(one.columns) == ["II"]


def test_read_waves_keeps_a_chunk_whose_wave_row_is_stamped_after_the_window(dwc):
    # Seen on the server: the Wave_ row of the window's last chunks is stamped
    # a little after the chunk itself, so it falls outside the window.
    end = T0 + timedelta(minutes=1)
    last = end - timedelta(seconds=1)
    wave = sa.table(
        "Wave_",
        sa.column("Id"),
        sa.column("TimeStamp", sa.DateTime),
        sa.column("Label"),
        sa.column("SamplePeriod"),
        schema="_Export",
    )
    sample = sa.table(
        "WaveSample_",
        sa.column("WaveId"),
        sa.column("TimeStamp", sa.DateTime),
        sa.column("PatientId"),
        sa.column("WaveSamples", sa.LargeBinary),
        schema="_Export",
    )
    with sa.create_engine(dwc).begin() as conn:
        conn.execute(
            wave.insert(),
            {
                "Id": 9,
                "TimeStamp": end + timedelta(seconds=5),
                "Label": "Pleth",
                "SamplePeriod": 8,
            },
        )
        conn.execute(
            sample.insert(),
            {
                "WaveId": 9,
                "TimeStamp": last,
                "PatientId": PID,
                "WaveSamples": np.array([7, -3], "<i2").tobytes(),
            },
        )
    df = read_waves(PID, T0, end, uri=dwc)
    assert df["Pleth"].dropna().tolist() == [7.0, -3.0]
    # The window itself is unchanged: samples are still filtered on their time.
    assert "Pleth" not in read_waves(PID, T0, last, uri=dwc).columns


@pytest.mark.parametrize(
    "bound",
    [
        datetime(2026, 1, 1, 8, 0),
        "2026-01-01 08:00",
        "2026-01-01T09:00:00+01:00",
        pd.Timestamp("2026-01-01 08:00", tz="UTC"),
        datetime(2026, 1, 1, 9, 0, tzinfo=ZoneInfo("Europe/Paris")),
    ],
)
def test_query_bounds_are_naive_utc(bound):
    from dwclib.common.db import naive_utc

    assert naive_utc(bound) == datetime(2026, 1, 1, 8, 0)


def test_read_waves_with_bounds_in_a_named_time_zone(dwc):
    # pymssql would send these without their offset: they must reach the
    # query as UTC, on both sides of the join.
    paris = ZoneInfo("Europe/Paris")
    begin = datetime(2026, 1, 1, 9, 0, tzinfo=paris)  # 08:00 UTC
    df = read_waves(PID, begin, begin + timedelta(seconds=1), uri=dwc)
    np.testing.assert_allclose(df["II"].to_numpy(), [-1.0, 0.0, 1.0])
    nums = read_numerics(PID, begin, begin + timedelta(minutes=2), uri=dwc)
    assert nums["ARTm"].tolist() == [70.0, 71.0]


@pytest.mark.parametrize(
    ("read", "length"),
    [
        (
            lambda uri, b, e: read_enumerations(PID, b, e, pivot=False, uri=uri),
            timedelta(minutes=2),
        ),
        (lambda uri, b, e: read_alerts(PID, b, e, uri=uri), timedelta(hours=1)),
        (
            lambda uri, b, e: read_patients_dwc_native(dtbegin=b, dtend=e, uri=uri),
            timedelta(minutes=30),
        ),
    ],
    ids=["enumerations", "alerts", "patients_dwc_native"],
)
def test_other_readers_with_bounds_in_a_named_time_zone(dwc, read, length):
    # The same rows as with the equivalent UTC bounds, not an hour off.
    begin = datetime(2026, 1, 1, 9, 0, tzinfo=ZoneInfo("Europe/Paris"))  # T0
    utc = read(dwc, T0, T0 + length)
    assert len(utc)
    pd.testing.assert_frame_equal(read(dwc, begin, begin + length), utc)

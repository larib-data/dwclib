"""The DWC readers end to end on a SQLite copy of the ``_Export`` tables.

The ``dwc`` fixture and its data are in conftest.py.
"""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest
import sqlalchemy as sa
from conftest import OTHER, PID, T0

from dwclib import (
    read_alerts,
    read_enumerations,
    read_numerics,
    read_patients_dwc_native,
    read_waves,
)
from dwclib.patients.patients import build_query_dwc_native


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
    ("chunk_time", "wave_time"),
    [
        pytest.param(
            T0 + timedelta(seconds=1),
            T0 - timedelta(minutes=6),
            id="wave-row-6-min-before-the-window",
        ),
        pytest.param(
            T0 + timedelta(seconds=59),
            T0 + timedelta(minutes=7),  # The window ends at T0 + 1 min.
            id="wave-row-6-min-after-the-window",
        ),
    ],
)
def test_read_waves_keeps_a_chunk_whose_wave_row_is_minutes_away(
    dwc, chunk_time, wave_time
):
    # Measured on the server in December 2026: a chunk's Wave_ row can be
    # stamped up to about 6 min from the chunk, most often before it. Chunks
    # at the window's edges must still find their Wave_ row.
    end = T0 + timedelta(minutes=1)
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
            {"Id": 11, "TimeStamp": wave_time, "Label": "Resp", "SamplePeriod": 16},
        )
        conn.execute(
            sample.insert(),
            {
                "WaveId": 11,
                "TimeStamp": chunk_time,
                "PatientId": PID,
                "WaveSamples": np.array([4, -2], "<i2").tobytes(),
            },
        )
    df = read_waves(PID, T0, end, uri=dwc)
    assert df["Resp"].dropna().tolist() == [4.0, -2.0]


@pytest.mark.parametrize(
    ("value_time", "definition_time"),
    [
        pytest.param(
            T0 + timedelta(seconds=1),
            T0 - timedelta(minutes=5),
            id="definition-5-min-before-the-window",
        ),
        pytest.param(
            T0 + timedelta(seconds=59),
            T0 + timedelta(minutes=2, seconds=30),  # The window ends at T0 + 1 min.
            id="definition-1.5-min-after-the-window",
        ),
    ],
)
@pytest.mark.parametrize("kind", ["numerics", "enumerations"])
def test_values_keep_a_definition_stamped_minutes_away(
    dwc, kind, value_time, definition_time
):
    # Measured on the server in December 2026: a Numeric_ or Enumeration_ row
    # can be stamped up to 5 min before the values that use it, and about
    # 1.5 min after. Values at the window's edges must still find it.
    end = T0 + timedelta(minutes=1)
    if kind == "numerics":
        definition = sa.table(
            "Numeric_",
            sa.column("Id"),
            sa.column("TimeStamp", sa.DateTime),
            sa.column("Label"),
            sa.column("SubLabel"),
            schema="_Export",
        )
        row = {"Label": "SpO2", "SubLabel": "SpO2"}
        values, id_column, value = "NumericValue_", "NumericId", 97.0
    else:
        definition = sa.table(
            "Enumeration_",
            sa.column("Id"),
            sa.column("TimeStamp", sa.DateTime),
            sa.column("Label"),
            schema="_Export",
        )
        row = {"Label": "rModeV"}
        values, id_column, value = "EnumerationValue_", "EnumerationId", "VAC"
    value_table = sa.table(
        values,
        sa.column(id_column),
        sa.column("TimeStamp", sa.DateTime),
        sa.column("PatientId"),
        sa.column("Value"),
        schema="_Export",
    )
    with sa.create_engine(dwc).begin() as conn:
        conn.execute(
            definition.insert(), {"Id": 500, "TimeStamp": definition_time, **row}
        )
        conn.execute(
            value_table.insert(),
            {id_column: 500, "TimeStamp": value_time, "PatientId": PID, "Value": value},
        )
    read = read_numerics if kind == "numerics" else read_enumerations
    df = read(PID, T0, end, pivot=False, uri=dwc)
    kept = df.loc[df["Label"].eq(row["Label"]), "Value"].tolist()
    assert kept == [value]
    # The window itself is unchanged: values are still filtered on their time.
    later = read(PID, end, end + timedelta(minutes=1), pivot=False, uri=dwc)
    assert not later["Label"].eq(row["Label"]).any()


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


def test_read_alerts_one_row_per_alert_with_device_fields(dwc):
    df = read_alerts(PID, T0, T0 + timedelta(hours=1), uri=dwc)
    utc = pd.to_datetime([T0, T0 + timedelta(seconds=40)], utc=True)
    pd.testing.assert_index_equal(df.index, utc, check_names=False)
    assert df["alert_id"].tolist() == ["alert-0", "alert-1"]
    # Not in the bundled reference, but the device says what it is.
    assert df["alert_kind"].isna().all()
    assert df["kind_code"].tolist() == [0, 0]
    assert df["severity_code"].tolist() == [1, 1]
    assert df[["physioid", "alert_code", "subtype_id"]].iloc[0].tolist() == [
        1,
        2,
        196648,
    ]
    assert df["n_emissions"].tolist() == [2, 2]
    assert df["source_device_id"].tolist() == [77, 77]
    assert df["n_source_devices"].tolist() == [1, 1]
    # Silenced at one of its rows only.
    assert df["silenced"].tolist() == [True, False]

    def at(seconds):
        return pd.Timestamp(T0 + timedelta(seconds=seconds), tz="UTC")

    assert df["announce_time"].tolist() == [at(0), at(40)]
    # 0001-01-01 placeholders: onset unknown, alert still active.
    assert pd.isna(df["onset_time"].iloc[0]) and df["onset_time"].iloc[1] == at(35)
    assert df["end_time"].iloc[0] == at(30) and pd.isna(df["end_time"].iloc[1])
    # The emissions alone say nothing of the real duration.
    assert (df["end"] - df.index).tolist() == [timedelta(seconds=20)] * 2
    for col in ("announce_time", "onset_time", "end_time"):
        assert str(df[col].dtype) == "datetime64[us, UTC]"
    for col in ("kind_code", "severity_code", "n_emissions", "source_device_id"):
        assert str(df[col].dtype) == "Int64"
    assert str(df["silenced"].dtype) == "boolean"

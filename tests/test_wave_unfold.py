"""The vectorised wave unfold against the original per-chunk implementation."""

import io
from collections import defaultdict

import numpy as np
import pandas as pd
import pytest

from dwclib import unfold_wave_chunks
from dwclib.common.meta import waves_meta
from dwclib.common.wave_unfold import align_signals, unfold_row
from dwclib.waves.waves import unfold_pandas_dataframe

T0 = pd.Timestamp("2026-01-01 08:00", tz="UTC")


def legacy_unfold(df: pd.DataFrame) -> pd.DataFrame:
    """read_waves' unfold before vectorisation: one pandas Series per chunk."""
    buffer = defaultdict(list)
    for _, row in df.iterrows():
        buffer[row["Label"]].append(unfold_row(row))
    for k in buffer:
        buffer[k] = pd.concat(buffer[k], axis=0).groupby(level=0).max()
    return pd.DataFrame(buffer)


def chunk(ms, label, samples, period=4, pid="pid-a", cal=(1.0, -1.0, 1000, 0)):
    blob = samples if isinstance(samples, bytes) else np.array(samples, "<i2").tobytes()
    cau, cal_, csu, csl = cal
    return dict(
        TimeStamp=T0 + pd.Timedelta(milliseconds=ms),
        PatientId=pid,
        Label=label,
        WaveSamples=blob,
        SamplePeriod=period,
        CAU=cau,
        CAL=cal_,
        CSU=csu,
        CSL=csl,
    )


def frame(rows) -> pd.DataFrame:
    df = pd.DataFrame(rows).set_index("TimeStamp")
    return df.astype(waves_meta.dtypes.to_dict())


def random_chunks(seed=0, pids=("pid-a",)):
    rng = np.random.default_rng(seed)
    rows = []
    for pid in pids:
        for label, period, phase in [("II", 4, 0), ("ABP", 8, 3), ("Resp", 16, 5)]:
            n = 1000 // period
            for k in range(20):
                samples = rng.integers(-2000, 2000, n, dtype=np.int16)
                rows.append(chunk(phase + 1000 * k, label, samples, period, pid))
    rng.shuffle(rows)  # the database interleaves labels
    return frame(rows)


def test_same_frame_as_legacy_on_interleaved_labels():
    df = random_chunks()
    pd.testing.assert_frame_equal(unfold_pandas_dataframe(df), legacy_unfold(df))


def test_same_frame_as_legacy_on_shared_and_gappy_grids():
    # Like real monitors: two leads on the very same 2 ms grid, an 8 ms signal
    # on that grid with a missing chunk, a 16 ms one off it; chunks unordered.
    rng = np.random.default_rng(3)
    rows = []
    for label, period, phase, skip in [
        ("II", 2, 0, None),
        ("V", 2, 0, None),
        ("ABP", 8, 2, 4),
        ("Resp", 16, 1, None),
    ]:
        for k in range(10):
            if k != skip:
                samples = rng.integers(-2000, 2000, 512 // period, dtype=np.int16)
                rows.append(chunk(phase + 512 * k, label, samples, period))
    rng.shuffle(rows)
    df = frame(rows)
    pd.testing.assert_frame_equal(
        unfold_pandas_dataframe(df), legacy_unfold(df), check_freq=False
    )


def test_align_signals_fills_gaps_with_nan():
    a = (np.array([0, 2, 4, 6]), np.array([1, 2, 3, 4], np.float32))
    b = (np.array([2, 5]), np.array([7, 8], np.float32))
    union, values = align_signals([a, b, a])
    np.testing.assert_array_equal(union, [0, 2, 4, 5, 6])
    nan = np.nan
    expected = [[1, 2, 3, nan, 4], [nan, 7, nan, 8, nan], [1, 2, 3, nan, 4]]
    np.testing.assert_array_equal(values, np.array(expected, np.float32))
    union, values = align_signals([])
    assert union.size == 0 and values.shape == (0, 0)


@pytest.mark.parametrize(
    "rows",
    [
        # odd trailing byte dropped
        [chunk(0, "II", np.array([1, 2, 3], "<i2").tobytes() + b"\x07")],
        # missing calibration: identity
        [chunk(0, "II", [10, 20], cal=(np.nan, -1.0, 1000, 0))],
        # CSU == CSL: identity
        [chunk(0, "II", [10, 20], cal=(1.0, -1.0, 5, 5))],
        # overlapping chunks: duplicated sample times keep the max
        [chunk(0, "II", [1, 9, 3]), chunk(4, "II", [5, 2, 8])],
        # the very same chunk twice, out of order
        [chunk(8, "II", [4, 4]), chunk(0, "II", [1, 2]), chunk(8, "II", [4, 4])],
        # an empty chunk next to a real one
        [chunk(0, "II", b""), chunk(100, "II", [3])],
        # different calibrations per chunk of the same label
        [chunk(0, "II", [100]), chunk(4, "II", [100], cal=(10.0, 0.0, 100, 0))],
    ],
    ids=["odd-byte", "nan-cal", "csu-eq-csl", "overlap", "duplicate", "empty", "cal"],
)
def test_edge_cases_match_legacy(rows):
    df = frame(rows)
    pd.testing.assert_frame_equal(unfold_pandas_dataframe(df), legacy_unfold(df))


def test_empty_input_returns_the_waves_schema():
    out = unfold_pandas_dataframe(waves_meta)
    pd.testing.assert_frame_equal(out, waves_meta)
    assert out is not waves_meta


def test_long_format_matches_legacy_per_patient():
    df = random_chunks(seed=1, pids=("pid-a", "pid-b"))
    long = unfold_wave_chunks(df)
    assert long.index.name == "TimeStamp"
    assert str(pd.DatetimeIndex(long.index).tz) == "UTC"
    assert long["Value"].dtype == np.float32
    assert list(long["PatientId"].cat.categories) == ["pid-a", "pid-b"]
    for pid in ("pid-a", "pid-b"):
        expected = legacy_unfold(df[df["PatientId"] == pid])
        mine = long[long["PatientId"] == pid]
        for label in expected.columns:
            s = mine.loc[mine["Label"] == label, "Value"]
            ref = expected[label].dropna()
            np.testing.assert_array_equal(s.index.asi8, ref.index.asi8)
            np.testing.assert_array_equal(s.to_numpy(), ref.to_numpy())


def test_long_format_from_a_parquet_round_trip():
    df = random_chunks(seed=2, pids=("pid-a", "pid-b"))
    buf = io.BytesIO()
    df.reset_index().to_parquet(buf)  # TimeStamp as a column
    buf.seek(0)
    pd.testing.assert_frame_equal(
        unfold_wave_chunks(pd.read_parquet(buf)), unfold_wave_chunks(df)
    )


def test_long_format_of_no_chunks_is_empty():
    out = unfold_wave_chunks(waves_meta)
    assert out.empty
    assert list(out.columns) == ["PatientId", "Label", "Value"]


def test_submillisecond_chunk_start_is_kept_exactly():
    df = frame([chunk(0, "II", [1, 2])])
    df.index = df.index + pd.Timedelta(microseconds=250)
    out = unfold_pandas_dataframe(df)
    expected = T0 + pd.to_timedelta([250, 4250], unit="us")
    got = pd.DatetimeIndex(out.index).as_unit("ns").asi8
    np.testing.assert_array_equal(got, expected.as_unit("ns").asi8)

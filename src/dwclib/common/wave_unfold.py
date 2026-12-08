from typing import Iterator, cast

import numpy as np
import pandas as pd

CALIBRATION = ["CAU", "CAL", "CSU", "CSL"]


def unfold_row(row: pd.Series) -> pd.Series:
    # XXX unify following line once we use the same unfold_row function for pandas and dask
    begintime = row.name[0] if isinstance(row.name, tuple) else row.name
    begintime = cast(pd.Timestamp, begintime)
    basetime = 1000 * begintime.timestamp()
    msperiod = row["SamplePeriod"]
    bytesamples = row["WaveSamples"]
    calibs = [row[x] for x in CALIBRATION]
    noscale = any(pd.isna(x) for x in calibs)
    if noscale:
        realvals = wave_unfold(bytesamples, 0, 0, 0, 0)
    else:
        realvals = wave_unfold(bytesamples, *calibs)
    # Generate millisecond index
    timestamps = basetime + msperiod * np.arange(len(realvals))
    # Convert to datetime[64]
    timestamps = pd.to_datetime(timestamps, unit="ms", utc=True)
    return pd.Series(realvals, index=timestamps)


def wave_unfold(indata: bytes, cau: float, cal: float, csu: int, csl: int):
    if len(indata) % 2:
        indata = indata[:-1]
    int16le = np.dtype("<i2")
    npindata = np.frombuffer(indata, dtype=int16le)
    if any(np.isnan([cau, cal, csu, csl])) or (csu - csl) == 0:
        m = 1
        b = 0
    else:
        m = (cau - cal) / (csu - csl)
        b = cau - m * csu
    outdata = m * npindata.astype(np.float32) + b
    return outdata


def unfold_chunks(
    chunks: pd.DataFrame, by: list[str]
) -> Iterator[tuple[tuple, np.ndarray, np.ndarray]]:
    """Unfold packed wave chunks, one signal at a time, without a Python loop per chunk.

    Same maths as :func:`wave_unfold` / :func:`unfold_row`: little-endian int16
    samples (a trailing odd byte is dropped), linear calibration (identity when
    a calibration value is missing or ``CSU == CSL``), sample ``i`` of a chunk at
    ``TimeStamp + i * SamplePeriod`` ms. Within a signal, samples are sorted by
    time and duplicated timestamps keep their maximum, like
    ``groupby(level=0).max()``.

    Args:
        chunks: Frame shaped like :func:`dwclib.read_wave_chunks`' output; the
            chunk start time is the ``TimeStamp`` column if present, else the index.
        by: Columns identifying a signal, e.g. ``["Label"]`` or
            ``["PatientId", "Label"]``.

    Yields:
        ``(key, timestamps, values)`` per signal, in order of first appearance:
        the ``by`` values, UTC epoch nanoseconds (int64) and float32 values.
    """
    if "TimeStamp" in chunks.columns:
        start = pd.DatetimeIndex(chunks["TimeStamp"])
    else:
        start = pd.DatetimeIndex(chunks.index)
    start = start.tz_localize("UTC") if start.tz is None else start.tz_convert("UTC")
    ts = start.as_unit("ns").asi8
    blobs = chunks["WaveSamples"].to_numpy()
    period_ns = chunks["SamplePeriod"].to_numpy(np.int64) * 1_000_000
    cau, cal, csu, csl = (
        chunks[c].to_numpy(np.float64, na_value=np.nan) for c in CALIBRATION
    )
    with np.errstate(divide="ignore", invalid="ignore"):
        m = (cau - cal) / (csu - csl)
        b = cau - m * csu
    identity = ~(np.isfinite(m) & np.isfinite(b))
    m[identity], b[identity] = 1.0, 0.0
    m32, b32 = m.astype(np.float32), b.astype(np.float32)

    for key, idx in _group_indices(chunks, by):
        # SQL returns chunks in no particular order: sorting the chunks (thousands)
        # keeps the samples (millions) in order, so they rarely need sorting.
        idx = idx[np.argsort(ts[idx], kind="stable")]
        group_blobs = blobs[idx]
        nbytes = np.fromiter(map(len, group_blobs), np.int64, len(idx))
        if (nbytes & 1).any():  # drop the trailing odd byte of those chunks
            group_blobs = [c[: len(c) & ~1] for c in group_blobs]
        lens = nbytes // 2
        raw = np.frombuffer(b"".join(group_blobs), "<i2")
        first = np.cumsum(lens) - lens
        pos = np.arange(raw.size, dtype=np.int64) - np.repeat(first, lens)
        t = np.repeat(ts[idx], lens) + pos * np.repeat(period_ns[idx], lens)
        v = raw.astype(np.float32) * np.repeat(m32[idx], lens)
        v += np.repeat(b32[idx], lens)
        if not (np.diff(t) > 0).all():
            order = np.lexsort((-v, t))  # by time, largest value first
            t, v = t[order], v[order]
            keep = np.r_[True, np.diff(t) != 0]
            t, v = t[keep], v[keep]
        yield key, t, v


def _group_indices(
    df: pd.DataFrame, by: list[str]
) -> Iterator[tuple[tuple, np.ndarray]]:
    """Row positions of each group of ``by``, groups in order of first appearance."""
    if len(by) == 1:
        codes, uniques = pd.factorize(df[by[0]], use_na_sentinel=False)
        keys = [(u,) for u in uniques]
    else:
        codes, uniques = pd.MultiIndex.from_frame(df[by]).factorize()
        keys = list(uniques)
    order = np.argsort(codes, kind="stable")
    bounds = np.cumsum(np.bincount(codes, minlength=len(keys)))[:-1]
    yield from zip(keys, np.split(order, bounds))


def align_signals(
    signals: list[tuple[np.ndarray, np.ndarray]],
) -> tuple[np.ndarray, np.ndarray]:
    """Put signals on their shared time grid, NaN where a signal has no sample.

    Args:
        signals: ``(timestamps, values)`` per signal, timestamps sorted and unique.

    Returns:
        The union of all timestamps, sorted, and a float32 array of shape
        ``(len(signals), len(union))``.
    """
    if not signals:
        return np.array([], np.int64), np.empty((0, 0), np.float32)
    # Signals mostly share the finest one's grid: start from the longest and add
    # only the timestamps it lacks, instead of sorting every timestamp again.
    union = max((t for t, _ in signals), key=len)
    positions = [_positions(t, union) for t, _ in signals]
    missing = [
        t[~_found(t, union, pos)]
        for (t, _), pos in zip(signals, positions)
        if not isinstance(pos, slice)
    ]
    missing = [m for m in missing if m.size]
    if missing:
        union = np.union1d(union, np.concatenate(missing))
        positions = [_positions(t, union) for t, _ in signals]
    values = np.full((len(signals), union.size), np.nan, np.float32)
    for row, (_, v), pos in zip(values, signals, positions):
        row[pos] = v
    return union, values


def _positions(t: np.ndarray, grid: np.ndarray) -> np.ndarray | slice:
    """Where each of ``t`` falls in ``grid`` (both sorted); a slice if t is grid."""
    if t.size == grid.size and np.array_equal(t, grid):
        return slice(None)
    return np.searchsorted(grid, t)


def _found(t: np.ndarray, grid: np.ndarray, pos: np.ndarray) -> np.ndarray:
    found = pos < grid.size
    found[found] = grid[pos[found]] == t[found]
    return found


def to_utc_index(t: np.ndarray) -> pd.DatetimeIndex:
    """UTC index from epoch nanoseconds, in ms resolution when exact.

    Matches what ``pd.to_datetime(..., unit="ms")`` (used by :func:`unfold_row`)
    infers: millisecond resolution unless a value has a sub-millisecond part.
    """
    index = pd.DatetimeIndex(t.view("datetime64[ns]")).tz_localize("UTC")
    if not (t % 1_000_000).any():
        index = index.as_unit("ms")
    return index

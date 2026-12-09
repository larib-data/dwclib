from datetime import datetime
from typing import List, Optional

import numpy as np
import pandas as pd
from sqlalchemy.engine import URL

from dwclib.common import db
from dwclib.common.meta import waves_meta
from dwclib.common.timing import phase
from dwclib.common.wave_unfold import align_signals, to_utc_index, unfold_chunks
from dwclib.common.waves import run_waves_query, single_patient


def read_waves(
    patientid: str,
    dtbegin: datetime,
    dtend: datetime,
    labels: Optional[List[str]] = None,
    uri: str | URL | None = None,
) -> pd.DataFrame:
    """Reads high-frequency waveforms from the DWC database.

    Retrieves sampled waveform signals (e.g. ECG, arterial pressure,
    plethysmogram) for a single patient and unfolds the packed samples into a
    regularly-sampled frame. A single query can return millions of samples, so
    keep the time window narrow.

    Args:
        patientid: A DWC patient identifier.
        dtbegin: Start of the time window (inclusive), as a datetime.
        dtend: End of the time window (exclusive), as a datetime.
        labels: Optional list of waveform labels to restrict the query
            (e.g. ``["II", "Pleth"]``). Empty or None returns all labels.
        uri: Optional sqlalchemy URI for the database if not provided in the config file.

    Returns:
        A pandas dataframe indexed by UTC timestamp with one column per waveform label,
        each holding the unfolded sample values. Only samples with
        ``dtbegin <= TimeStamp < dtend`` are returned. If no rows match, an empty frame
        with the waves dtypes is returned.

    Examples:
        Fetch the lead II ECG for a single patient over one minute::

            from datetime import datetime
            from dwclib import read_waves

            df = read_waves(
                "abcd1234-ef56-7890-abcd-ef1234567890",
                datetime(2021, 1, 1),
                datetime(2021, 1, 1, 0, 1),
                labels=["II"],
            )
    """
    if not uri:
        uri = db.get_dwcuri()
    if labels is None:
        labels = []
    patientid = single_patient(patientid)
    with phase("waves.total") as info:
        df = run_waves_query(uri, dtbegin, dtend, patientid, labels)
        out = unfold_pandas_dataframe(df)
        info["shape"] = out.shape
    return out


def read_wave_chunks(
    patientid: str,
    dtbegin: datetime,
    dtend: datetime,
    labels: Optional[List[str]] = None,
    uri: str | URL | None = None,
) -> pd.DataFrame:
    """Reads raw waveform chunks from the DWC database without unfolding.

    Returns the waveform rows exactly as stored, one row per chunk with the packed
    ``WaveSamples`` and their calibration metadata, leaving the caller to unfold them.
    Useful when you want to inspect or process the packed representation directly.

    Args:
        patientid: A DWC patient identifier.
        dtbegin: Start of the time window (inclusive), as a datetime.
        dtend: End of the time window (exclusive), as a datetime.
        labels: Optional list of waveform labels to restrict the query
            (e.g. ``["II", "Pleth"]``). Empty or None returns all labels.
        uri: Optional sqlalchemy URI for the database if not provided in the config file.

    Returns:
        A pandas dataframe indexed by UTC timestamp with columns ``PatientId``, ``Label``,
        ``WaveSamples`` (the packed samples), ``SamplePeriod`` and the calibration bounds
        (``CAU``, ``CAL``, ``CSU``, ``CSL``). Only chunks with
        ``dtbegin <= TimeStamp < dtend`` are returned.

    Examples:
        Fetch the raw packed chunks for a single patient::

            from datetime import datetime
            from dwclib import read_wave_chunks

            df = read_wave_chunks(
                "abcd1234-ef56-7890-abcd-ef1234567890",
                datetime(2021, 1, 1),
                datetime(2021, 1, 1, 0, 1),
                labels=["II"],
            )
    """
    if not uri:
        uri = db.get_dwcuri()
    if labels is None:
        labels = []
    return run_waves_query(uri, dtbegin, dtend, patientid, labels)


def unfold_wave_chunks(chunks: pd.DataFrame) -> pd.DataFrame:
    """Decodes raw waveform chunks into one row per sample.

    Turns the output of :func:`read_wave_chunks` (possibly saved to parquet and
    read back, possibly holding several patients) into a long frame, with the
    same decoding as :func:`read_waves` but without aligning the labels on a
    shared index: each signal keeps its own sample times.

    Args:
        chunks: Raw chunks with columns ``PatientId``, ``Label``, ``WaveSamples``,
            ``SamplePeriod``, ``CAU``, ``CAL``, ``CSU``, ``CSL`` and the chunk start
            time as a ``TimeStamp`` column or as the index.

    Returns:
        A pandas dataframe indexed by UTC sample timestamp, with categorical
        ``PatientId`` and ``Label`` columns and a float32 ``Value`` column, sorted by
        patient, label and time. Duplicated sample times within a signal keep
        their maximum value.

    Examples:
        Decode chunks exported to parquet::

            import pandas as pd
            from dwclib import unfold_wave_chunks

            samples = unfold_wave_chunks(pd.read_parquet("chunks.parquet"))
    """
    with phase("waves.unfold") as info:
        parts = list(unfold_chunks(chunks, by=["PatientId", "Label"]))
        info["chunks"] = len(chunks)
    parts.sort(key=lambda part: tuple(map(str, part[0])))
    lengths = [len(t) for _, t, _ in parts]

    def repeated(level: int) -> pd.Categorical:
        cat = pd.Categorical([key[level] for key, _, _ in parts])
        codes = np.repeat(cat.codes, lengths)
        return pd.Categorical.from_codes(codes, categories=cat.categories)

    def concat(arrays: list[np.ndarray], dtype) -> np.ndarray:
        return np.concatenate(arrays) if arrays else np.array([], dtype)

    index = to_utc_index(concat([t for _, t, _ in parts], np.int64))
    return pd.DataFrame(
        {
            "PatientId": repeated(0),
            "Label": repeated(1),
            "Value": concat([v for _, _, v in parts], np.float32),
        },
        index=index.rename("TimeStamp"),
    )


def unfold_pandas_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Decode a single patient's chunks into one column per label (read_waves)."""
    if df.empty:
        return waves_meta.copy()
    with phase("waves.unfold") as info:
        parts = list(unfold_chunks(df, by=["Label"]))
        info["chunks"] = len(df)
    with phase("waves.unfold.assemble"):
        union, values = align_signals([(t, v) for _, t, v in parts])
        return pd.DataFrame(
            values.T,
            index=to_utc_index(union),
            columns=[key[0] for key, _, _ in parts],
            copy=False,
        )

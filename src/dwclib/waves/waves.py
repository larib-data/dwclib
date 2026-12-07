from collections import defaultdict
from datetime import datetime
from multiprocessing.pool import ThreadPool
from typing import Callable, List, Optional

import pandas as pd
from sqlalchemy.engine import URL

from dwclib.common import db
from dwclib.common.meta import waves_meta
from dwclib.common.timing import phase
from dwclib.common.wave_unfold import unfold_row
from dwclib.common.waves import run_waves_query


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


def unfold_pandas_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    # TODO: see if we can efficiently pre-allocate buffer
    databuffer = defaultdict(list)
    with phase("waves.unfold.rows") as info:
        for _, row in df.iterrows():
            srow = unfold_row(row)
            databuffer[row["Label"]].append(srow)
        info["chunks"] = len(df)
    if not databuffer:
        return waves_meta
    with phase("waves.unfold.concat") as info:
        concatter = dictconcatter(databuffer)
        with ThreadPool() as pool:
            pool.map(concatter, databuffer.keys())
        info["labels"] = len(databuffer)
    with phase("waves.unfold.assemble"):
        return pd.DataFrame(databuffer)


def dictconcatter(d) -> Callable[[str], None]:
    def dictconcat_runner(k):
        d[k] = pd.concat(d[k], axis=0).groupby(level=0).max()

    return dictconcat_runner

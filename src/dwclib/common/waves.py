from datetime import timedelta

import pandas as pd
from pandas.api.types import is_list_like
from sqlalchemy import join, select

from dwclib.common import db, fetch
from dwclib.common.ids import squeeze_ids
from dwclib.common.meta import waves_meta
from dwclib.common.timing import phase

# Each chunk has its own Wave_ row, stamped near (not at) the chunk's own time:
# at the window's edges, a chunk's Wave_ row can fall outside it, and the chunk
# would be dropped without notice. Measured on the server in December 2026, the
# gap grows over the years: under 30 s in 2023, up to about 6 min in 2026, most
# often with the Wave_ row before the chunk. A 1 min margin lost chunks at the
# edges of 18 of 104 stays; 10 min lost none, and was as fast, since Wave_ is
# clustered on TimeStamp. Wave_.Id is unique, so looking wider adds no rows.
WAVE_MARGIN = timedelta(minutes=10)


def single_patient(patientid):
    """Unwrap a one-element list; refuse several patients.

    read_waves aligns samples per label, so several patients would be merged
    into the same columns. Use read_wave_chunks and unfold_wave_chunks instead.
    """
    patientid = squeeze_ids(patientid)
    if is_list_like(patientid):
        raise ValueError(
            "read_waves reads a single patient: for several, use "
            "read_wave_chunks then unfold_wave_chunks"
        )
    return patientid


def run_waves_query(uri, dtbegin, dtend, patientid, labels):
    with phase("waves.engine"):
        engine = db.get_engine(uri)
    with phase("waves.reflect"):
        q = build_waves_query(engine, dtbegin, dtend, patientid, labels)

    with phase("waves.read_sql") as info:
        info["driver"] = fetch.driver_for(engine)
        df = fetch.read_frame(q, engine, index_col="TimeStamp")
        info["rows"] = len(df)
    if len(df) == 0:
        return waves_meta.copy()
    with phase("waves.postprocess") as info:
        df.index = pd.to_datetime(df.index, utc=True)
        df = df.astype(waves_meta.dtypes.to_dict())
        info["blob_mib"] = round(df["WaveSamples"].map(len).sum() / 2**20, 1)
    return df


def build_waves_query(engine, dtbegin, dtend, patientid, labels):
    wwt = db.reflect_table(engine, "Wave_", "_Export")
    wst = db.reflect_table(engine, "WaveSample_", "_Export")
    begin, end = db.naive_utc(dtbegin), db.naive_utc(dtend)

    ww = select(
        wwt.c.TimeStamp,
        wwt.c.Id,
        wwt.c.Label,
        wwt.c.SamplePeriod,
        wwt.c.CalibrationAbsUpper.label("CAU"),
        wwt.c.CalibrationAbsLower.label("CAL"),
        wwt.c.CalibrationScaledUpper.label("CSU"),
        wwt.c.CalibrationScaledLower.label("CSL"),
    )
    ww = ww.with_hint(wwt, "WITH (NOLOCK)")
    ww = ww.where(wwt.c.TimeStamp >= begin - WAVE_MARGIN)
    ww = ww.where(wwt.c.TimeStamp < end + WAVE_MARGIN)
    if labels:
        ww = ww.where(wwt.c.Label.in_(labels))
    ww = ww.cte("Wave")

    ws = select(wst.c.TimeStamp, wst.c.WaveId, wst.c.WaveSamples, wst.c.PatientId)
    ws = ws.with_hint(wst, "WITH (NOLOCK)")
    ws = ws.where(wst.c.TimeStamp >= begin)
    ws = ws.where(wst.c.TimeStamp < end)
    ws = ws.where(wst.c.WaveSamples.is_not(None))
    if patientid is not None and is_list_like(patientid):
        ws = ws.where(wst.c.PatientId.in_(list(patientid)))
    elif patientid:
        ws = ws.where(wst.c.PatientId == patientid)
    ws = ws.cte("WaveSample")

    j = join(ws, ww, ws.c.WaveId == ww.c.Id)
    q = select(
        ws.c.TimeStamp,
        ws.c.PatientId,
        ww.c.Label,
        ws.c.WaveSamples,
        ww.c.SamplePeriod,
        ww.c.CAU,
        ww.c.CAL,
        ww.c.CSU,
        ww.c.CSL,
    ).select_from(j)
    return q

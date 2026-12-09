from datetime import datetime
from typing import List, Union

import pandas as pd
from pandas.api.types import is_list_like
from sqlalchemy import join, select
from sqlalchemy.engine import URL

from dwclib.common import db, fetch
from dwclib.common.meta import numerics_meta
from dwclib.common.timing import phase


def run_numerics_query(
    uri: str | URL,
    dtbegin: datetime,
    dtend: datetime,
    patientids: Union[None, str, List[str]],
    labels: List[str],
    sublabels: List[str],
) -> pd.DataFrame:
    with phase("numerics.engine"):
        engine = db.get_engine(uri)
    with phase("numerics.reflect"):
        q = build_numerics_query(engine, dtbegin, dtend, patientids, labels, sublabels)

    with phase("numerics.read_sql") as info:
        info["driver"] = fetch.driver_for(engine)
        df = fetch.read_frame(q, engine, index_col="TimeStamp")
        info["rows"] = len(df)
    if len(df) == 0:
        return numerics_meta
    with phase("numerics.postprocess"):
        df.index = pd.to_datetime(df.index, utc=True)
        return df.astype(numerics_meta.dtypes.to_dict())


def build_numerics_query(engine, dtbegin, dtend, patientids, labels, sublabels):
    nnt = db.reflect_table(engine, "Numeric_", "_Export")
    nvt = db.reflect_table(engine, "NumericValue_", "_Export")
    begin, end = db.naive_utc(dtbegin), db.naive_utc(dtend)

    nn = select(nnt.c.TimeStamp, nnt.c.Id, nnt.c.Label, nnt.c.SubLabel)
    nn = nn.with_hint(nnt, "WITH (NOLOCK)")
    nn = nn.where(nnt.c.TimeStamp >= begin)
    nn = nn.where(nnt.c.TimeStamp < end)
    if labels:
        nn = nn.where(nnt.c.Label.in_(labels))
    if sublabels:
        nn = nn.where(nnt.c.SubLabel.in_(sublabels))
    nn = nn.cte("Numeric")

    nv = select(nvt.c.TimeStamp, nvt.c.NumericId, nvt.c.Value, nvt.c.PatientId)
    nv = nv.with_hint(nvt, "WITH (NOLOCK)")
    nv = nv.where(nvt.c.TimeStamp >= begin)
    nv = nv.where(nvt.c.TimeStamp < end)
    nv = nv.where(nvt.c.Value.is_not(None))
    if patientids:
        if is_list_like(patientids):
            nv = nv.where(nvt.c.PatientId.in_(patientids))
        else:
            nv = nv.where(nvt.c.PatientId == patientids)
    nv = nv.cte("NumericValue")

    j = join(nv, nn, nv.c.NumericId == nn.c.Id)
    q = select(
        nv.c.TimeStamp, nv.c.PatientId, nn.c.Label, nn.c.SubLabel, nv.c.Value
    ).select_from(j)
    return q

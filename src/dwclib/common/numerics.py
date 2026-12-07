from datetime import datetime
from typing import List, Union

import pandas as pd
from pandas.api.types import is_list_like
from sqlalchemy import MetaData, Table, create_engine, join, select
from sqlalchemy.engine import URL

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
        engine = create_engine(uri)
    with phase("numerics.reflect"):
        q = build_numerics_query(engine, dtbegin, dtend, patientids, labels, sublabels)

    with phase("numerics.read_sql") as info:
        with engine.connect() as conn:
            df = pd.read_sql(q, conn, index_col="TimeStamp")
        info["rows"] = len(df)
    engine.dispose()
    if len(df) == 0:
        return numerics_meta
    with phase("numerics.postprocess"):
        df.index = pd.to_datetime(df.index, utc=True)
        return df.astype(numerics_meta.dtypes.to_dict())


def build_numerics_query(engine, dtbegin, dtend, patientids, labels, sublabels):
    dbmeta = MetaData(schema="_Export")
    nnt = Table("Numeric_", dbmeta, autoload_with=engine)
    nvt = Table("NumericValue_", dbmeta, autoload_with=engine)

    nn = select(nnt.c.TimeStamp, nnt.c.Id, nnt.c.Label, nnt.c.SubLabel)
    nn = nn.with_hint(nnt, "WITH (NOLOCK)")
    nn = nn.where(nnt.c.TimeStamp >= dtbegin)
    nn = nn.where(nnt.c.TimeStamp < dtend)
    if labels:
        nn = nn.where(nnt.c.Label.in_(labels))
    if sublabels:
        nn = nn.where(nnt.c.SubLabel.in_(sublabels))
    nn = nn.cte("Numeric")

    nv = select(nvt.c.TimeStamp, nvt.c.NumericId, nvt.c.Value, nvt.c.PatientId)
    nv = nv.with_hint(nvt, "WITH (NOLOCK)")
    nv = nv.where(nvt.c.TimeStamp >= dtbegin)
    nv = nv.where(nvt.c.TimeStamp < dtend)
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

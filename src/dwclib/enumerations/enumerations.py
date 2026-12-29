from datetime import datetime, timedelta
from typing import List, Optional, Union

import pandas as pd
from pandas.api.types import is_list_like
from sqlalchemy import join, select
from sqlalchemy.engine import URL

from dwclib.common import db, fetch
from dwclib.common.ids import squeeze_ids
from dwclib.common.meta import enumerations_meta
from dwclib.common.timing import phase

# Each enumeration value points to a Enumeration_ row, the definition that gives its label.
# Measured on the server in December 2026 (17 pilot stays, 2023 to 2026), the
# definition can be stamped up to 5 min before the values that use it, and up
# to about 1.5 min after: with no margin, the values at the window's edges were
# dropped without notice (0.12 % of values). 10 min lost none, as for
# WAVE_MARGIN. Values themselves are still filtered on the window.
ENUMERATION_MARGIN = timedelta(minutes=10)


def read_enumerations(
    patientids: Union[None, str, List[str]],
    dtbegin: datetime,
    dtend: datetime,
    labels: Optional[List[str]] = None,
    pivot: bool = True,
    uri: str | URL | None = None,
) -> pd.DataFrame:
    """Reads enumerations (categorical parameters) from the DWC database.

    Retrieves categorical / textual monitor parameters (e.g. rhythm labels,
    ventilation modes) for one or several patients over a time window.

    Args:
        patientids: A DWC patient identifier or list of identifiers. Pass None to
            retrieve every patient with data in the window. A single-element list is
            unwrapped and treated as a single patient.
        dtbegin: Start of the time window (inclusive), as a datetime.
        dtend: End of the time window (exclusive), as a datetime.
        labels: Optional list of enumeration labels to restrict the query. Empty or None
            returns all labels.
        pivot: If True (default), return a wide frame indexed by timestamp with one
            column per signal. If False, return the long frame with columns
            ``PatientId``, ``Label`` and ``Value``.
        uri: Optional sqlalchemy URI for the database if not provided in the config file.

    Returns:
        A pandas dataframe indexed by UTC timestamp. When ``pivot`` is True the columns
        are a ``(PatientId, Label)`` MultiIndex, with the ``PatientId`` level dropped when
        a single patient was requested. When ``pivot`` is False the frame is in long form.
        Only samples with ``dtbegin <= TimeStamp < dtend`` are returned. If no rows match,
        an empty frame with the enumerations dtypes is returned.

    Examples:
        Fetch enumerations for a single patient in long form::

            from datetime import datetime
            from dwclib import read_enumerations

            df = read_enumerations(
                "abcd1234-ef56-7890-abcd-ef1234567890",
                datetime(2021, 1, 1),
                datetime(2021, 1, 1, 1),
                pivot=False,
            )
    """
    if not uri:
        uri = db.get_dwcuri()
    if labels is None:
        labels = []
    patientids = squeeze_ids(patientids)
    df = run_enumerations_query(uri, dtbegin, dtend, patientids, labels)
    df = df.dropna(axis=0, how="any", subset=["Value"])
    if not len(df.index):
        return enumerations_meta
    if pivot:
        df = pivot_enumerations(df)
    single_patient = patientids is not None and not is_list_like(patientids)
    if pivot and single_patient:
        df.columns = df.columns.droplevel(0)
    return df


def pivot_enumerations(df: pd.DataFrame) -> pd.DataFrame:
    df = df.pivot_table(
        index=df.index,
        columns=["PatientId", "Label"],
        values="Value",
        aggfunc="max",
    )
    return df


def run_enumerations_query(
    uri: str | URL,
    dtbegin: datetime,
    dtend: datetime,
    patientids: Union[None, str, List[str]],
    labels: List[str],
) -> pd.DataFrame:
    with phase("enumerations.engine"):
        engine = db.get_engine(uri)
    with phase("enumerations.reflect"):
        q = build_enumerations_query(engine, dtbegin, dtend, patientids, labels)

    with phase("enumerations.read_sql") as info:
        info["driver"] = fetch.driver_for(engine)
        df = fetch.read_frame(q, engine, index_col="TimeStamp")
        info["rows"] = len(df)
    if len(df) == 0:
        return enumerations_meta
    with phase("enumerations.postprocess"):
        df.index = pd.to_datetime(df.index, utc=True)
        return df.astype(enumerations_meta.dtypes.to_dict())


def build_enumerations_query(engine, dtbegin, dtend, patientids, labels):
    eet = db.reflect_table(engine, "Enumeration_", "_Export")
    evt = db.reflect_table(engine, "EnumerationValue_", "_Export")
    begin, end = db.naive_utc(dtbegin), db.naive_utc(dtend)

    ee = select(eet.c.TimeStamp, eet.c.Id, eet.c.Label)
    ee = ee.with_hint(eet, "WITH (NOLOCK)")
    ee = ee.where(eet.c.TimeStamp >= begin - ENUMERATION_MARGIN)
    ee = ee.where(eet.c.TimeStamp < end + ENUMERATION_MARGIN)
    if labels:
        ee = ee.where(eet.c.Label.in_(labels))
    ee = ee.cte("Enumeration")

    ev = select(evt.c.TimeStamp, evt.c.EnumerationId, evt.c.Value, evt.c.PatientId)
    ev = ev.with_hint(evt, "WITH (NOLOCK)")
    ev = ev.where(evt.c.TimeStamp >= begin)
    ev = ev.where(evt.c.TimeStamp < end)
    ev = ev.where(evt.c.Value.is_not(None))
    if patientids:
        if is_list_like(patientids):
            ev = ev.where(evt.c.PatientId.in_(patientids))
        else:
            ev = ev.where(evt.c.PatientId == patientids)
    ev = ev.cte("EnumerationValue")

    j = join(ev, ee, ev.c.EnumerationId == ee.c.Id)
    q = select(ev.c.TimeStamp, ev.c.PatientId, ee.c.Label, ev.c.Value).select_from(j)
    return q

from collections.abc import Hashable
from datetime import datetime
from functools import lru_cache
from importlib import resources
from typing import List, Union

import pandas as pd
from pandas.api.types import is_list_like
from sqlalchemy import func, select
from sqlalchemy.engine import URL

from dwclib import assets
from dwclib.common import db, fetch
from dwclib.common.ids import squeeze_ids
from dwclib.common.timing import phase


def read_alerts(
    patientids: Union[None, str, List[str]],
    dtbegin: datetime,
    dtend: datetime,
    uri: str | URL | None = None,
) -> pd.DataFrame:
    """Reads alerts from the DWC database.

    Retrieves patient-monitor alerts (alarms) over a time window, aggregated to one
    row per alert with its begin/end timestamps, and joined against the bundled alert
    reference to add human-readable labels, kind and severity.

    Args:
        patientids: A DWC patient identifier or list of identifiers. Pass None to
            retrieve alerts for every patient in the window. A single-element list is
            unwrapped and treated as a single patient.
        dtbegin: Start of the time window (inclusive), as a datetime.
        dtend: End of the time window (exclusive), as a datetime.
        uri: Optional sqlalchemy URI for the database if not provided in the config file.

    Returns:
        A pandas dataframe indexed by the alert begin timestamp, with columns for the
        alert ``end``, ``alert_label``, and the reference-derived ``source_label``,
        ``mdc_alert``, ``alert_kind`` and ``severity``. Only alerts with
        ``dtbegin <= TimeStamp < dtend`` are returned.

    Examples:
        Fetch all alerts for a patient over one hour::

            from datetime import datetime
            from dwclib import read_alerts

            df = read_alerts(
                "abcd1234-ef56-7890-abcd-ef1234567890",
                datetime(2021, 1, 1),
                datetime(2021, 1, 1, 1),
            )
    """
    if not uri:
        uri = db.get_dwcuri()
    patientids = squeeze_ids(patientids)
    df = run_alerts_query(uri, dtbegin, dtend, patientids)
    return df


def run_alerts_query(
    uri: str | URL,
    dtbegin: datetime,
    dtend: datetime,
    patientids: Union[None, str, List[str]],
) -> pd.DataFrame:
    with phase("alerts.engine"):
        engine = db.get_engine(uri)
    with phase("alerts.reflect"):
        q = build_alerts_query(engine, dtbegin, dtend, patientids)

    with phase("alerts.read_sql") as info:
        info["driver"] = fetch.driver_for(engine)
        df = fetch.read_frame(q, engine, index_col="begin")
        info["rows"] = len(df)
    # pymssql gives each datetimeoffset with its own offset: a mix of offsets
    # would stay object dtype. UTC, as the other readers and mssql-python give.
    df.index = pd.to_datetime(df.index, utc=True)
    df["end"] = pd.to_datetime(df["end"], utc=True)

    metadf = load_alerts_meta()
    metadf = metadf[["source_label", "mdc_alert", "alert_kind", "severity"]]
    dfr = df.join(metadf, on=["Source", "Code"])
    return dfr.drop(columns=["Source", "Code"])


def build_alerts_query(engine, dtbegin, dtend, patientids):
    at = db.reflect_table(engine, "Alert_", "_Export")
    begin, end = db.naive_utc(dtbegin), db.naive_utc(dtend)

    aq = select(
        func.min(at.c.TimeStamp).label("begin"),
        func.max(at.c.TimeStamp).label("end"),
        func.max(at.c.Source).label("Source"),
        func.max(at.c.Code).label("Code"),
        func.max(at.c.Label).label("alert_label"),
    )
    aq = aq.with_hint(at, "WITH (NOLOCK)")
    aq = aq.where(at.c.TimeStamp >= begin)
    aq = aq.where(at.c.TimeStamp < end)
    aq = aq.group_by(at.c.AlertId)

    if patientids:
        if is_list_like(patientids):
            aq = aq.where(at.c.PatientId.in_(patientids))
        else:
            aq = aq.where(at.c.PatientId == patientids)
    return aq


@lru_cache
def load_alerts_meta():
    cols = [
        "physioid",
        "alert_code",
        "mdc_alert",
        "alert_kind",
        "severity",
        "source_label",
    ]
    dtypes: dict[Hashable, str] = {c: "string" for c in cols}
    dtypes["physioid"] = "Int64"
    dtypes["alert_code"] = "Int64"

    with resources.files(assets).joinpath("alert_ref.csv").open() as fd:
        df = pd.read_csv(
            fd, usecols=cols, index_col=["physioid", "alert_code"], dtype=dtypes
        )
    return df

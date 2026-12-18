from collections.abc import Hashable
from datetime import datetime
from functools import lru_cache
from importlib import resources
from typing import List, Union

import pandas as pd
from pandas.api.types import is_list_like
from sqlalchemy import Integer, case, cast, func, select
from sqlalchemy.engine import URL

from dwclib import assets
from dwclib.common import db, fetch
from dwclib.common.ids import squeeze_ids
from dwclib.common.timing import phase

# DWC writes 0001-01-01 in OnsetTime and EndTime when the time is unknown (onset)
# or not reached yet (an alert still active). Earlier values are no times.
VALID_FROM = datetime(1900, 1, 1)
TIME_COLUMNS = ["announce_time", "onset_time", "end_time"]
CODE_COLUMNS = [
    "physioid",
    "alert_code",
    "subtype_id",
    "kind_code",
    "severity_code",
    "n_emissions",
    "source_device_id",
    "n_source_devices",
]
# The columns read_alerts has always returned come first.
COLUMNS = [
    "end",
    "alert_label",
    "source_label",
    "mdc_alert",
    "alert_kind",
    "severity",
    "alert_id",
    *CODE_COLUMNS,
    *TIME_COLUMNS,
    "silenced",
]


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
        A pandas dataframe indexed by ``begin``, the first emission of the alert in
        the window, with one row per alert and columns:

        - ``end``: its last emission in the window. Most alerts are emitted once:
          use ``end_time`` for their duration.
        - ``alert_label``, and from the bundled reference ``source_label``,
          ``mdc_alert``, ``alert_kind`` and ``severity`` (empty for alerts the
          reference does not list).
        - ``alert_id``: the DWC alert id, lower case.
        - ``physioid``, ``alert_code``, ``subtype_id``: the ``Source``, ``Code``
          and ``SubtypeId`` of the alert, as stored.
        - ``kind_code``, ``severity_code``: ``Kind`` and ``Severity`` as the device
          sent them, for every alert, listed in the reference or not.
        - ``announce_time``: when the monitor announced the alert.
        - ``onset_time``: when its condition began, if the device knew it.
        - ``end_time``: when the alert ended, empty while it is still active at
          its last emission in the window.
        - ``silenced``: whether it was silenced at any emission.
        - ``n_emissions``: its rows in the window.
        - ``source_device_id``, ``n_source_devices``: the device that sent it
          (the highest id if several) and how many did.

        Only alerts with ``dtbegin <= TimeStamp < dtend`` are returned. Times are
        UTC; DWC's 0001-01-01 placeholders become NaT.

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
    return to_alert_frame(df)


def to_alert_frame(df: pd.DataFrame) -> pd.DataFrame:
    """The query result with the same dtypes whatever the driver, and the reference."""
    # pymssql gives each datetimeoffset with its own offset: a mix of offsets
    # would stay object dtype. UTC, as the other readers and mssql-python give.
    df.index = pd.to_datetime(df.index, utc=True)
    df["end"] = pd.to_datetime(df["end"], utc=True)
    for col in TIME_COLUMNS:
        df[col] = pd.to_datetime(df[col], utc=True).dt.as_unit("us")
    # Nullable integers: read_sql makes floats of integer columns with NULLs.
    df[CODE_COLUMNS] = df[CODE_COLUMNS].astype("Int64")
    df["silenced"] = df["silenced"].astype("Int64").astype("boolean")
    # pymssql gives uuid.UUID, mssql-python lower case strings.
    df["alert_id"] = df["alert_id"].astype("string").str.lower()

    metadf = load_alerts_meta()
    metadf = metadf[["source_label", "mdc_alert", "alert_kind", "severity"]]
    return df.join(metadf, on=["physioid", "alert_code"])[COLUMNS]


def build_alerts_query(engine, dtbegin, dtend, patientids):
    at = db.reflect_table(engine, "Alert_", "_Export")
    begin, end = db.naive_utc(dtbegin), db.naive_utc(dtend)

    def valid(col):
        return case((col >= VALID_FROM, col))

    aq = select(
        func.min(at.c.TimeStamp).label("begin"),
        func.max(at.c.TimeStamp).label("end"),
        func.max(at.c.Source).label("physioid"),
        func.max(at.c.Code).label("alert_code"),
        func.max(at.c.Label).label("alert_label"),
        # Grouped by AlertId: SQL Server has no MAX of a uniqueidentifier.
        at.c.AlertId.label("alert_id"),
        func.max(at.c.SubtypeId).label("subtype_id"),
        func.max(at.c.Kind).label("kind_code"),
        func.max(at.c.Severity).label("severity_code"),
        func.min(valid(at.c.AnnounceTime)).label("announce_time"),
        func.min(valid(at.c.OnsetTime)).label("onset_time"),
        func.max(valid(at.c.EndTime)).label("end_time"),
        func.max(cast(at.c.IsSilenced, Integer)).label("silenced"),
        func.count().label("n_emissions"),
        func.max(at.c.SourceDeviceId).label("source_device_id"),
        func.count(at.c.SourceDeviceId.distinct()).label("n_source_devices"),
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

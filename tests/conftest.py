"""Shared fixtures: a SQLite copy of the DWC ``_Export`` tables.

A SQLite database is attached as the ``_Export`` schema on every connection,
so the readers' table reflection and queries run unchanged (the MSSQL
``WITH (NOLOCK)`` hints are not rendered for SQLite).
"""

from datetime import datetime, timedelta

import numpy as np
import pytest
import sqlalchemy as sa
import sqlalchemy.event

T0 = datetime(2026, 1, 1, 8, 0)
PID, OTHER = "pid-a", "pid-b"


def attach_export(export_db: str):
    """Attach ``export_db`` as the ``_Export`` schema of every new connection."""

    def attach(dbapi_conn, _record):
        dbapi_conn.execute(f"ATTACH DATABASE '{export_db}' AS \"_Export\"")

    sa.event.listen(sa.engine.Engine, "connect", attach)
    return attach


@pytest.fixture
def dwc(tmp_path):
    """A SQLite URI whose connections see the DWC ``_Export`` tables."""
    attach = attach_export(str(tmp_path / "export.db"))
    try:
        meta = sa.MetaData(schema="_Export")
        sa.Table(
            "Numeric_",
            meta,
            sa.Column("Id", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("Label", sa.String),
            sa.Column("SubLabel", sa.String),
        )
        sa.Table(
            "NumericValue_",
            meta,
            sa.Column("NumericId", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("Value", sa.Float),
        )
        sa.Table(
            "Wave_",
            meta,
            sa.Column("Id", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("Label", sa.String),
            sa.Column("SamplePeriod", sa.Integer),
            sa.Column("CalibrationAbsUpper", sa.Float),
            sa.Column("CalibrationAbsLower", sa.Float),
            sa.Column("CalibrationScaledUpper", sa.Integer),
            sa.Column("CalibrationScaledLower", sa.Integer),
        )
        sa.Table(
            "WaveSample_",
            meta,
            sa.Column("WaveId", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("WaveSamples", sa.LargeBinary),
        )
        sa.Table(
            "Enumeration_",
            meta,
            sa.Column("Id", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("Label", sa.String),
        )
        sa.Table(
            "EnumerationValue_",
            meta,
            sa.Column("EnumerationId", sa.Integer),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("Value", sa.String),
        )
        sa.Table(
            "Alert_",
            meta,
            sa.Column("AlertId", sa.String),
            sa.Column("TimeStamp", sa.DateTime),
            sa.Column("PatientId", sa.String),
            sa.Column("Source", sa.Integer),
            sa.Column("Code", sa.Integer),
            sa.Column("Label", sa.String),
            sa.Column("Severity", sa.Integer),
            sa.Column("Kind", sa.Integer),
            sa.Column("IsSilenced", sa.Boolean),
            sa.Column("SubtypeId", sa.BigInteger),
            sa.Column("AnnounceTime", sa.DateTime),
            sa.Column("OnsetTime", sa.DateTime),
            sa.Column("EndTime", sa.DateTime),
            sa.Column("SourceDeviceId", sa.BigInteger),
        )
        sa.Table(
            "Patient_",
            meta,
            sa.Column("Id", sa.String),
            sa.Column("Timestamp", sa.DateTime),
            sa.Column("BedLabel", sa.String),
            sa.Column("AdmitState", sa.Integer),
            sa.Column("ClinicalUnit", sa.String),
            sa.Column("Gender", sa.String),
        )
        uri = f"sqlite:///{tmp_path / 'main.db'}"
        engine = sa.create_engine(uri)
        meta.create_all(engine)
        t = meta.tables
        with engine.begin() as conn:
            # Numeric rows: a new Id each minute, as in DWC (values join on Id).
            for minute in range(3):
                ts = T0 + timedelta(minutes=minute)
                conn.execute(
                    t["_Export.Numeric_"].insert(),
                    [
                        {
                            "Id": 10 * minute + 1,
                            "TimeStamp": ts,
                            "Label": "ART",
                            "SubLabel": "ARTm",
                        },
                        {
                            "Id": 10 * minute + 2,
                            "TimeStamp": ts,
                            "Label": "FC",
                            "SubLabel": "FC",
                        },
                    ],
                )
                conn.execute(
                    t["_Export.NumericValue_"].insert(),
                    [
                        {
                            "NumericId": 10 * minute + 1,
                            "TimeStamp": ts,
                            "PatientId": PID,
                            "Value": 70 + minute,
                        },
                        {
                            "NumericId": 10 * minute + 2,
                            "TimeStamp": ts,
                            "PatientId": PID,
                            "Value": 60.0,
                        },
                        {
                            "NumericId": 10 * minute + 1,
                            "TimeStamp": ts,
                            "PatientId": OTHER,
                            "Value": 99.0,
                        },
                        {
                            "NumericId": 10 * minute + 2,
                            "TimeStamp": ts,
                            "PatientId": PID,
                            "Value": None,
                        },
                    ],
                )
            conn.execute(
                t["_Export.Enumeration_"].insert(),
                [
                    {"Id": m, "TimeStamp": T0 + timedelta(minutes=m), "Label": "Mode"}
                    for m in range(3)
                ],
            )
            conn.execute(
                t["_Export.EnumerationValue_"].insert(),
                [
                    {
                        "EnumerationId": m,
                        "TimeStamp": T0 + timedelta(minutes=m),
                        "PatientId": PID,
                        "Value": f"mode-{m}",
                    }
                    for m in range(3)
                ],
            )
            # Two alerts, each seen at two times (one row per alert once read).
            # As in DWC, 0001-01-01 stands for an unknown onset and for the end
            # of an alert still active.
            unknown = datetime(1, 1, 1)
            alert = {
                "PatientId": PID,
                "Source": 1,
                "Code": 2,
                "Label": "ART haute",
                "Severity": 1,
                "Kind": 0,
                "SubtypeId": 196648,
                "SourceDeviceId": 77,
            }
            conn.execute(
                t["_Export.Alert_"].insert(),
                [
                    # Onset unknown; ended at T0 + 30 s; silenced at its 2nd row.
                    {**alert, "AlertId": "alert-0", "TimeStamp": T0,
                     "AnnounceTime": T0, "OnsetTime": unknown, "EndTime": unknown,
                     "IsSilenced": False},
                    {**alert, "AlertId": "alert-0", "TimeStamp": T0 + timedelta(seconds=20),
                     "AnnounceTime": T0, "OnsetTime": unknown,
                     "EndTime": T0 + timedelta(seconds=30), "IsSilenced": True},
                    # Began 5 s before its announce; still active.
                    *(
                        {**alert, "AlertId": "alert-1",
                         "TimeStamp": T0 + timedelta(seconds=s),
                         "AnnounceTime": T0 + timedelta(seconds=40),
                         "OnsetTime": T0 + timedelta(seconds=35),
                         "EndTime": unknown, "IsSilenced": False}
                        for s in (40, 60)
                    ),
                ],
            )  # fmt: skip
            conn.execute(
                t["_Export.Wave_"].insert(),
                [
                    {
                        "Id": 7,
                        "TimeStamp": T0,
                        "Label": "II",
                        "SamplePeriod": 4,
                        "CalibrationAbsUpper": 1.0,
                        "CalibrationAbsLower": -1.0,
                        "CalibrationScaledUpper": 1000,
                        "CalibrationScaledLower": 0,
                    }
                ],
            )
            conn.execute(
                t["_Export.WaveSample_"].insert(),
                [
                    {
                        "WaveId": 7,
                        "TimeStamp": T0,
                        "PatientId": PID,
                        "WaveSamples": np.array([0, 500, 1000], "<i2").tobytes(),
                    }
                ],
            )
            conn.execute(
                t["_Export.Patient_"].insert(),
                [
                    {
                        "Id": PID,
                        "Timestamp": T0,
                        "BedLabel": "BLOC3",
                        "ClinicalUnit": "BLOC",
                    },
                    {
                        "Id": PID,
                        "Timestamp": T0 + timedelta(hours=2),
                        "BedLabel": "BLOC3",
                        "ClinicalUnit": "BLOC",
                    },
                ],
            )
        engine.dispose()
        yield uri
    finally:
        sa.event.remove(sa.engine.Engine, "connect", attach)

"""The fetch seam: driver choice, the mssql-python path, and its parity with pymssql.

The parity test needs a SQL Server: set ``DWCLIB_TEST_MSSQL_URI`` to a
``mssql+pymssql://`` URI of a scratch database (its ``_Export`` tables are
replaced), and install the ``fast`` extra.
"""

import os
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import mssql

from dwclib import (
    read_alerts,
    read_enumerations,
    read_numerics,
    read_patients_dwc_native,
    read_wave_chunks,
    read_waves,
)
from dwclib.common import db
from dwclib.common.numerics import build_numerics_query

T0 = datetime(2026, 1, 1, 8, 0, tzinfo=timezone.utc)
PID = "8c7e5a0e-3b1a-4f0e-9d2b-0a1b2c3d4e5f"
OTHER = "0f1e2d3c-4b5a-4968-8776-655443322110"


def export_tables() -> sa.MetaData:
    """The ``_Export`` columns dwclib's queries use, with SQL Server types."""
    meta = sa.MetaData(schema="_Export")

    def ts():
        return sa.Column("TimeStamp", mssql.DATETIMEOFFSET)

    def pid():
        return sa.Column("PatientId", mssql.UNIQUEIDENTIFIER(as_uuid=False))

    def text(name):
        return sa.Column(name, sa.Unicode(64))

    i64 = sa.BigInteger
    sa.Table(
        "Numeric_", meta, sa.Column("Id", i64), ts(), text("Label"), text("SubLabel")
    )
    sa.Table(
        "NumericValue_",
        meta,
        sa.Column("NumericId", i64),
        ts(),
        pid(),
        sa.Column("Value", sa.Numeric(9, 3)),
    )
    sa.Table(
        "Wave_",
        meta,
        sa.Column("Id", i64),
        ts(),
        text("Label"),
        sa.Column("SamplePeriod", sa.SmallInteger),
        sa.Column("CalibrationAbsUpper", sa.Float),
        sa.Column("CalibrationAbsLower", sa.Float),
        sa.Column("CalibrationScaledUpper", sa.Integer),
        sa.Column("CalibrationScaledLower", sa.Integer),
    )
    sa.Table(
        "WaveSample_",
        meta,
        sa.Column("WaveId", i64),
        ts(),
        pid(),
        sa.Column("WaveSamples", mssql.VARBINARY("max")),
    )
    sa.Table("Enumeration_", meta, sa.Column("Id", i64), ts(), text("Label"))
    sa.Table(
        "EnumerationValue_",
        meta,
        sa.Column("EnumerationId", i64),
        ts(),
        pid(),
        text("Value"),
    )
    sa.Table(
        "Alert_",
        meta,
        sa.Column("AlertId", mssql.UNIQUEIDENTIFIER(as_uuid=False)),
        ts(),
        pid(),
        sa.Column("Source", sa.Integer),
        sa.Column("Code", sa.Integer),
        text("Label"),
    )
    sa.Table(
        "Patient_",
        meta,
        sa.Column("Id", mssql.UNIQUEIDENTIFIER(as_uuid=False)),
        sa.Column("Timestamp", mssql.DATETIMEOFFSET),
        text("BedLabel"),
        sa.Column("AdmitState", sa.Integer),
        text("ClinicalUnit"),
        text("Gender"),
    )
    return meta


@pytest.fixture(autouse=True)
def driver_from_config(monkeypatch):
    monkeypatch.setattr(db, "_driver_override", None)
    monkeypatch.setattr(db, "dwc_driver", "auto")


def fake_find_spec(installed: bool):
    real = db.importlib.util.find_spec

    def find_spec(name, *args):
        if name == "mssql_python":
            return object() if installed else None
        return real(name, *args)

    return find_spec


@pytest.mark.parametrize("installed", [True, False])
def test_auto_picks_mssql_python_when_installed(monkeypatch, installed):
    monkeypatch.setattr(db.importlib.util, "find_spec", fake_find_spec(installed))
    assert db.resolve_driver() == ("mssql-python" if installed else "pymssql")


def test_driver_and_odbc_options_from_config(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "configfile", tmp_path / "config.ini")
    for name in ("dwcuri", "pguri", "odbc_options"):
        monkeypatch.setattr(db, name, getattr(db, name))
    dwc = "[dwc]\nuser = u\npass = p\nhost = h\ndbname = d\n"
    db.update_config(dwc + "driver = pymssql\nodbc_options = Encrypt=no\n")
    assert db.resolve_driver() == "pymssql"
    assert db.odbc_options == "Encrypt=no"
    db.update_config(dwc + "driver = mssql-python\n")
    assert db.resolve_driver() == "mssql-python"
    assert db.odbc_options == db.DEFAULT_ODBC_OPTIONS
    db.update_config(dwc)
    assert db.dwc_driver == "auto"
    db.update_config(dwc + "driver = odbc\n")
    with pytest.raises(ValueError, match="unknown DWC driver"):
        db.resolve_driver()


def test_set_driver_overrides_the_config(monkeypatch):
    monkeypatch.setattr(db, "dwc_driver", "mssql-python")
    db.set_driver("pymssql")
    assert db.resolve_driver() == "pymssql"
    db.set_driver(None)
    assert db.resolve_driver() == "mssql-python"
    with pytest.raises(ValueError, match="unknown DWC driver"):
        db.set_driver("pyodbc")


def test_other_databases_always_use_read_sql(tmp_path):
    db.set_driver("mssql-python")
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'x.db'}")
    assert db.fetch_driver(engine) == "pysqlite"
    df = db.read_frame(sa.select(sa.literal(1).label("a")), engine, index_col="a")
    assert list(df.index) == [1]
    mssql_engine = sa.create_engine("mssql+pymssql://u:p@h/d")
    assert db.fetch_driver(mssql_engine) == "mssql-python"
    db.set_driver("pymssql")
    assert db.fetch_driver(mssql_engine) == "pymssql"


def test_odbc_connection_string_escapes_braces():
    url = sa.engine.URL.create(
        "mssql+pymssql",
        username="dom\\user",
        password="p}w{;x",
        host="dwc.example",
        port=1433,
        database="Phi DWC",
    )
    assert db.odbc_connection_string(url, "Encrypt=yes;") == (
        "Server=dwc.example,1433;Database={Phi DWC};UID={dom\\user};"
        "PWD={p}}w{;x};Encrypt=yes"
    )
    no_port = sa.engine.URL.create("mssql+pymssql", host="dwc.example")
    assert db.odbc_connection_string(no_port, "").startswith("Server=dwc.example;")


def test_reader_query_compiles_to_qmark_sql(monkeypatch):
    tables = export_tables().tables
    monkeypatch.setattr(
        db,
        "reflect_table",
        lambda _engine, name, schema=None: tables[f"{schema}.{name}"],
    )
    begin = datetime(2026, 1, 1, 9, 0, tzinfo=timezone(timedelta(hours=1)))
    q = build_numerics_query(
        None, begin, begin + timedelta(hours=1), [PID, OTHER], ["ART"], ["ARTm"]
    )
    sql, params = db.odbc_sql(q)
    assert ":" not in sql.replace("::", "") and "%(" not in sql
    assert sql.count("?") == len(params) == 8
    assert sql.count("WITH (NOLOCK)") == 2
    # Fill the placeholders in order: each value lands on its own column.
    filled = sql.split("?")
    text = filled[0] + "".join(repr(p) + rest for p, rest in zip(params, filled[1:]))
    t0, t1 = repr(datetime(2026, 1, 1, 8)), repr(datetime(2026, 1, 1, 9))
    assert f"[NumericValue_].[TimeStamp] >= {t0}" in text
    assert f"[NumericValue_].[TimeStamp] < {t1}" in text
    assert f"[PatientId] IN ({PID!r}, {OTHER!r})" in text
    assert f"[Numeric_].[TimeStamp] >= {t0}" in text
    assert "[Label] IN ('ART')" in text and "[SubLabel] IN ('ARTm')" in text


def test_arrow_result_matches_read_sql_of_pymssql_rows():
    plus1 = timezone(timedelta(hours=1))
    guid = uuid.UUID(PID)
    rows = [
        (datetime(2026, 1, 1, 9, 0, 0, 123456, plus1), guid, Decimal("12.345"),
         b"\x01\x02", 4, 1.5, "ART"),
        (datetime(2026, 1, 1, 9, 1, tzinfo=plus1), guid, None, b"", None, None, None),
    ]  # fmt: skip
    names = ["TimeStamp", "PatientId", "Value", "WaveSamples", "N", "F", "Label"]
    # What pymssql hands to pd.read_sql, and what read_sql makes of it.
    expected = pd.DataFrame.from_records(rows, columns=names, coerce_float=True)
    expected["TimeStamp"] = pd.to_datetime(expected["TimeStamp"], utc=True)

    columns = list(zip(*rows))
    table = pa.table(
        {
            "TimeStamp": pa.array(columns[0], pa.timestamp("us", "+00:00")),
            "PatientId": pa.array(
                [str(g).upper() for g in columns[1]], pa.large_string()
            ),
            "Value": pa.array(columns[2], pa.decimal128(9, 3)),
            "WaveSamples": pa.array(columns[3], pa.large_binary()),
            "N": pa.array(columns[4], pa.int32()),
            "F": pa.array(columns[5], pa.float32()),
            "Label": pa.array(columns[6], pa.large_string()),
        }
    )
    got = db.arrow_to_pandas(table, guids=["PatientId"])
    assert str(got["TimeStamp"].dtype) == "datetime64[us, UTC]"
    assert got["PatientId"].tolist() == [PID, PID]
    assert isinstance(got["WaveSamples"][0], bytes)
    # pymssql gives uuid.UUID, which the readers turn into the same strings.
    expected["PatientId"] = expected["PatientId"].astype("string")
    got["PatientId"] = got["PatientId"].astype("string")
    pd.testing.assert_frame_equal(got, expected)


def test_decimals_convert_as_float_does():
    values = [Decimal(i).scaleb(-3) for i in range(-50_000, 50_000, 7)]
    got = db.arrow_to_pandas(pa.table({"v": pa.array(values, pa.decimal128(9, 3))}))
    np.testing.assert_array_equal(got["v"].to_numpy(), [float(v) for v in values])


class FakeConnection:
    def __init__(self, fail: bool):
        self.fail, self.closed = fail, False

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


class FakeCursor:
    description = [("a", int)]

    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, *params):
        if self.conn.fail:
            raise OSError("connection reset")

    def arrow(self, batch_size):
        return pa.table({"a": pa.array([1], pa.int32())})

    def close(self):
        pass


def test_a_failed_cached_connection_is_replaced_once(monkeypatch):
    monkeypatch.setattr(db, "_odbc", threading.local())
    made = []

    def connect(url):
        made.append(FakeConnection(fail=False))
        return made[-1]

    monkeypatch.setattr(db, "_odbc_connect", connect)
    url = sa.engine.make_url("mssql+pymssql://u:p@h/d")
    stmt = sa.select(sa.literal(1).label("a"))
    db._arrow_query(url, stmt)
    db._arrow_query(url, stmt)
    assert len(made) == 1  # cached
    made[0].fail = True
    db._arrow_query(url, stmt)
    assert len(made) == 2 and made[0].closed
    # A fresh connection that fails too: the error is raised, no loop.
    made[1].fail = True
    monkeypatch.setattr(db, "_odbc_connect", lambda url: FakeConnection(fail=True))
    with pytest.raises(OSError, match="connection reset"):
        db._arrow_query(url, stmt)


@pytest.fixture
def mssql_uri():
    uri = os.environ.get("DWCLIB_TEST_MSSQL_URI")
    if not uri:
        pytest.skip("DWCLIB_TEST_MSSQL_URI is not set")
    pytest.importorskip("mssql_python")
    meta = export_tables()
    engine = sa.create_engine(uri)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "IF SCHEMA_ID('_Export') IS NULL EXEC('CREATE SCHEMA [_Export]')"
        )
    meta.drop_all(engine)
    meta.create_all(engine)
    t = meta.tables
    plus2 = timezone(timedelta(hours=2))
    with engine.begin() as conn:
        for m in range(3):
            # One row with a non-UTC offset: every reader must give UTC.
            ts = T0 + timedelta(minutes=m)
            local = ts.astimezone(plus2) if m == 1 else ts
            conn.execute(
                t["_Export.Numeric_"].insert(),
                [
                    {"Id": 10 * m + 1, "TimeStamp": local, "Label": "ART", "SubLabel": "ARTm"},
                    {"Id": 10 * m + 2, "TimeStamp": local, "Label": "Fréq", "SubLabel": "FC"},
                ],
            )  # fmt: skip
            conn.execute(
                t["_Export.NumericValue_"].insert(),
                [
                    {"NumericId": 10 * m + 1, "TimeStamp": local, "PatientId": PID, "Value": Decimal("70.123") + m},
                    {"NumericId": 10 * m + 2, "TimeStamp": local, "PatientId": PID, "Value": Decimal("0.1")},
                    {"NumericId": 10 * m + 1, "TimeStamp": local, "PatientId": OTHER, "Value": Decimal("-99.999")},
                    {"NumericId": 10 * m + 2, "TimeStamp": local, "PatientId": OTHER, "Value": None},
                ],
            )  # fmt: skip
            conn.execute(
                t["_Export.Enumeration_"].insert(),
                {"Id": m, "TimeStamp": local, "Label": "Mode"},
            )
            conn.execute(
                t["_Export.EnumerationValue_"].insert(),
                [
                    {"EnumerationId": m, "TimeStamp": local, "PatientId": p, "Value": f"mode-{m}é"}
                    for p in (PID, OTHER)
                ],
            )  # fmt: skip
        conn.execute(
            t["_Export.Wave_"].insert(),
            [
                {"Id": 7, "TimeStamp": T0, "Label": "II", "SamplePeriod": 4,
                 "CalibrationAbsUpper": 1.0, "CalibrationAbsLower": -1.0,
                 "CalibrationScaledUpper": 1000, "CalibrationScaledLower": 0},
            ],
        )  # fmt: skip
        # No calibration: NULL CSU/CSL (nullable Int32 once read).
        conn.execute(
            t["_Export.Wave_"].insert(),
            {"Id": 8, "TimeStamp": T0, "Label": "Pleth", "SamplePeriod": 8},
        )
        conn.execute(
            t["_Export.WaveSample_"].insert(),
            [
                {"WaveId": 7, "TimeStamp": T0 + timedelta(seconds=s), "PatientId": PID,
                 "WaveSamples": np.arange(s, s + 250, dtype="<i2").tobytes()}
                for s in range(3)
            ]
            + [
                {"WaveId": 8, "TimeStamp": T0, "PatientId": PID,
                 "WaveSamples": np.array([7, -3], "<i2").tobytes()},
                # Over 8000 bytes: a varbinary(max) value fetched as a LOB.
                {"WaveId": 8, "TimeStamp": T0 + timedelta(minutes=1), "PatientId": PID,
                 "WaveSamples": np.arange(-3000, 3000, dtype="<i2").tobytes()},
            ],
        )  # fmt: skip
        conn.execute(
            t["_Export.Alert_"].insert(),
            [
                {"AlertId": str(uuid.UUID(int=k // 2 + 1)), "PatientId": PID,
                 "TimeStamp": T0 + timedelta(seconds=20 * k),
                 "Source": 1, "Code": 2 + k // 2, "Label": f"Alarme {k // 2}"}
                for k in range(4)
            ],
        )  # fmt: skip
        conn.execute(
            t["_Export.Patient_"].insert(),
            [
                {"Id": p, "Timestamp": T0 + timedelta(hours=h), "BedLabel": "BLOC3",
                 "AdmitState": 1, "ClinicalUnit": "BLOC", "Gender": "F"}
                for p in (PID, OTHER) for h in (0, 2)
            ],
        )  # fmt: skip
    engine.dispose()
    try:
        yield uri
    finally:
        engine = sa.create_engine(uri)
        meta.drop_all(engine)
        engine.dispose()


@pytest.mark.mssql
@pytest.mark.parametrize(
    "read",
    [
        lambda uri, b, e: read_numerics(PID, b, e, pivot=False, uri=uri),
        lambda uri, b, e: read_numerics([PID, OTHER], b, e, labels=["ART"], uri=uri),
        lambda uri, b, e: read_numerics(None, b, e, uri=uri),
        lambda uri, b, e: read_waves(PID, b, e, uri=uri),
        lambda uri, b, e: read_wave_chunks(
            [PID, OTHER],  # ty: ignore[invalid-argument-type]
            b,
            e,
            uri=uri,
        ),
        lambda uri, b, e: read_enumerations([PID, OTHER], b, e, pivot=False, uri=uri),
        lambda uri, b, e: read_enumerations(PID, b, e, uri=uri),
        lambda uri, b, e: read_alerts(PID, b, e, uri=uri),
    ],
    ids=[
        "numerics",
        "numerics_pivot",
        "numerics_all",
        "waves",
        "wave_chunks",
        "enumerations",
        "enumerations_pivot",
        "alerts",
    ],
)
def test_mssql_python_matches_pymssql(mssql_uri, read):
    window = (T0, T0 + timedelta(minutes=5))
    db.set_driver("pymssql")
    slow = read(mssql_uri, *window)
    db.set_driver("mssql-python")
    fast = read(mssql_uri, *window)
    assert len(slow)
    pd.testing.assert_frame_equal(fast, slow)


@pytest.mark.mssql
def test_mssql_python_native_patients(mssql_uri):
    def read():
        return read_patients_dwc_native(
            dtbegin=T0, dtend=T0 + timedelta(hours=3), uri=mssql_uri
        )

    db.set_driver("pymssql")
    slow = read()
    db.set_driver("mssql-python")
    fast = read()
    assert len(slow) == 2
    # The one difference: pymssql gives the uniqueidentifier index as uuid.UUID,
    # mssql-python as its (lower case) string.
    assert isinstance(slow.index[0], uuid.UUID)
    slow.index = slow.index.map(str).astype(fast.index.dtype)
    pd.testing.assert_frame_equal(fast, slow)

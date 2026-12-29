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
from dwclib.common import db, fetch
from dwclib.common.numerics import NUMERIC_MARGIN, build_numerics_query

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
        sa.Column("Source", sa.BigInteger),
        sa.Column("Code", sa.Integer),
        text("Label"),
        sa.Column("Severity", sa.Integer),
        sa.Column("Kind", sa.Integer),
        sa.Column("IsSilenced", mssql.BIT),
        sa.Column("SubtypeId", sa.BigInteger),
        sa.Column("AnnounceTime", mssql.DATETIMEOFFSET),
        sa.Column("OnsetTime", mssql.DATETIMEOFFSET),
        sa.Column("EndTime", mssql.DATETIMEOFFSET),
        sa.Column("SourceDeviceId", sa.BigInteger),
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
    monkeypatch.setattr(fetch, "_driver_override", None)
    monkeypatch.setattr(db, "dwc_driver", "auto")


def fake_find_spec(installed: bool):
    real = fetch.importlib.util.find_spec

    def find_spec(name, *args):
        if name == "mssql_python":
            return object() if installed else None
        return real(name, *args)

    return find_spec


@pytest.mark.parametrize("installed", [True, False])
def test_auto_picks_mssql_python_when_installed(monkeypatch, installed):
    monkeypatch.setattr(fetch.importlib.util, "find_spec", fake_find_spec(installed))
    assert fetch.configured_driver() == ("mssql-python" if installed else "pymssql")


def test_driver_and_odbc_options_from_config(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "configfile", tmp_path / "config.ini")
    for name in ("dwcuri", "pguri", "odbc_options"):
        monkeypatch.setattr(db, name, getattr(db, name))
    dwc = "[dwc]\nuser = u\npass = p\nhost = h\ndbname = d\n"
    db.update_config(dwc + "driver = pymssql\nodbc_options = Encrypt=no\n")
    assert fetch.configured_driver() == "pymssql"
    assert db.odbc_options == "Encrypt=no"
    db.update_config(dwc + "driver = mssql-python\n")
    assert fetch.configured_driver() == "mssql-python"
    assert db.odbc_options == db.DEFAULT_ODBC_OPTIONS
    db.update_config(dwc)
    assert db.dwc_driver == "auto"
    db.update_config(dwc + "driver = odbc\n")
    with pytest.raises(ValueError, match="unknown DWC driver"):
        fetch.configured_driver()


def test_set_driver_overrides_the_config(monkeypatch):
    monkeypatch.setattr(db, "dwc_driver", "mssql-python")
    assert fetch.set_driver("pymssql") is None
    assert fetch.configured_driver() == "pymssql"
    assert fetch.set_driver(None) == "pymssql"
    assert fetch.configured_driver() == "mssql-python"
    with pytest.raises(ValueError, match="unknown DWC driver"):
        fetch.set_driver("pyodbc")
    with fetch.using_driver("pymssql"):
        with pytest.raises(RuntimeError), fetch.using_driver("auto"):
            raise RuntimeError
        assert fetch.configured_driver() == "pymssql"
    assert fetch.configured_driver() == "mssql-python"


def test_other_databases_always_use_read_sql(tmp_path):
    fetch.set_driver("mssql-python")
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'x.db'}")
    assert fetch.driver_for(engine) == "pysqlite"
    df = fetch.read_frame(sa.select(sa.literal(1).label("a")), engine, index_col="a")
    assert list(df.index) == [1]
    mssql_engine = sa.create_engine("mssql+pymssql://u:p@h/d")
    assert fetch.driver_for(mssql_engine) == "mssql-python"
    fetch.set_driver("pymssql")
    assert fetch.driver_for(mssql_engine) == "pymssql"


def test_odbc_connection_string_escapes_braces():
    url = sa.engine.URL.create(
        "mssql+pymssql",
        username="dom\\user",
        password="p}w{;x",
        host="dwc.example",
        port=1433,
        database="Phi DWC",
    )
    assert fetch.odbc_connection_string(url, "Encrypt=yes;") == (
        "Server=dwc.example,1433;Database={Phi DWC};UID={dom\\user};"
        "PWD={p}}w{;x};Encrypt=yes"
    )
    no_port = sa.engine.URL.create("mssql+pymssql", host="dwc.example")
    assert fetch.odbc_connection_string(no_port, "").startswith("Server=dwc.example;")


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
    sql, params = fetch.odbc_sql(q)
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
    # Definitions are looked up a margin wider than the window (NUMERIC_MARGIN).
    m0 = repr(datetime(2026, 1, 1, 8) - NUMERIC_MARGIN)
    m1 = repr(datetime(2026, 1, 1, 9) + NUMERIC_MARGIN)
    assert f"[Numeric_].[TimeStamp] >= {m0}" in text
    assert f"[Numeric_].[TimeStamp] < {m1}" in text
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
    got = fetch.arrow_to_pandas(table, guids=["PatientId"])
    assert str(got["TimeStamp"].dtype) == "datetime64[us, UTC]"
    assert got["PatientId"].tolist() == [PID, PID]
    assert isinstance(got["WaveSamples"][0], bytes)
    # pymssql gives uuid.UUID, which the readers turn into the same strings.
    expected["PatientId"] = expected["PatientId"].astype("string")
    got["PatientId"] = got["PatientId"].astype("string")
    pd.testing.assert_frame_equal(got, expected)


def pymssql_frame(index: str, values: list, **columns) -> pd.DataFrame:
    """A frame as read_sql builds it from pymssql rows (object columns)."""
    return pd.DataFrame({index: values, **columns}).set_index(index)


# What pymssql gives for datetimeoffset values: each with its own offset.
MIXED = [T0, (T0 + timedelta(minutes=1)).astimezone(timezone(timedelta(hours=2)))]


def test_alert_times_are_utc_whatever_the_offsets(dwc, monkeypatch):
    frame = pymssql_frame(
        "begin",
        MIXED,
        end=MIXED[::-1],
        physioid=[1, 1],
        alert_code=[2, 2],
        alert_label="a",
        alert_id=[uuid.UUID(PID), uuid.UUID(OTHER.upper())],
        subtype_id=[196648, None],
        kind_code=[0, 1],
        severity_code=[1, 4],
        announce_time=MIXED,
        onset_time=[None, MIXED[0]],
        end_time=[MIXED[1], None],
        silenced=[0, 1],
        n_emissions=[1, 2],
        source_device_id=[77, 77],
        n_source_devices=[1, 1],
    )
    assert frame.index.dtype == object
    monkeypatch.setattr(fetch, "read_frame", lambda *args, **kwargs: frame.copy())
    df = read_alerts(PID, T0, T0 + timedelta(hours=1), uri=dwc)
    utc = pd.to_datetime(MIXED, utc=True)
    pd.testing.assert_index_equal(df.index, utc, check_names=False)
    expected_end = pd.Series(utc[::-1], index=df.index, name="end")
    pd.testing.assert_series_equal(df["end"], expected_end)
    assert df["announce_time"].tolist() == utc.tolist()
    assert pd.isna(df["onset_time"].iloc[0]) and df["onset_time"].iloc[1] == utc[0]
    assert df["end_time"].iloc[0] == utc[1] and pd.isna(df["end_time"].iloc[1])
    # As mssql-python gives them: lower case GUIDs, nullable integers.
    assert df["alert_id"].tolist() == [PID, OTHER]
    assert df["subtype_id"].iloc[0] == 196648 and pd.isna(df["subtype_id"].iloc[1])
    assert str(df["subtype_id"].dtype) == "Int64"
    assert df["silenced"].tolist() == [False, True]


def test_native_patients_are_the_same_dtypes_whatever_the_driver(dwc, monkeypatch):
    frame = pymssql_frame(
        "patientid",
        [uuid.UUID(PID), uuid.UUID(OTHER.upper())],
        data_begin=MIXED,
        data_end=MIXED[::-1],
        bedlabel="BLOC3",
    )
    monkeypatch.setattr(fetch, "read_frame", lambda *args, **kwargs: frame.copy())
    pymssql = read_patients_dwc_native(uri=dwc)
    # As mssql-python gives them: lower case strings, UTC.
    frame = pymssql_frame(
        "patientid",
        [PID, OTHER],
        data_begin=pd.to_datetime(MIXED, utc=True),
        data_end=pd.to_datetime(MIXED[::-1], utc=True),
        bedlabel="BLOC3",
    )
    mssql_python = read_patients_dwc_native(uri=dwc)
    assert pymssql.index.name == "patientid"
    assert pymssql.index.tolist() == [PID, OTHER]
    assert str(pymssql["data_begin"].dtype).endswith(", UTC]")
    pd.testing.assert_frame_equal(pymssql, mssql_python)


@pytest.mark.parametrize(
    ("precision", "scale"), [(9, 3), (15, 5), (18, 3), (18, 9), (12, 0), (28, 6)]
)
def test_decimals_convert_as_float_does(precision, scale):
    # Up to 18 digits, unscaled integers / 10**scale when they are exact
    # floats (|n| <= 2**53); the decimal text beyond. Both are what
    # float(Decimal) gives, which the arrow cast is not.
    rng = np.random.default_rng(precision * 100 + scale)
    top = min(10**precision - 1, 2**62)
    unscaled = [int(n) for n in rng.integers(-top, top, 20_000)]
    edges = [0, 1, -1, 2**53, -(2**53), 2**53 + 1, 10**precision - 1]
    unscaled += [n for n in edges if abs(n) <= top]
    values = [Decimal(n).scaleb(-scale) for n in unscaled] + [None, None]
    column = pa.array(values, pa.decimal128(precision, scale))
    # Sliced chunks, an empty one, one of nulls only.
    chunks = [column[:0], column[:5], column[5:-2], column[-2:]]
    table = pa.Table.from_arrays([pa.chunked_array(chunks)], names=["v"])
    got = fetch.arrow_to_pandas(table)["v"].to_numpy()
    expected = [float(v) if v is not None else np.nan for v in values]
    np.testing.assert_array_equal(got, expected)


def test_small_decimals_skip_the_text_cast(monkeypatch):
    def no_text(chunk):
        raise AssertionError("text cast")

    values = pa.array([Decimal("70.123"), None, Decimal("-0.001")], pa.decimal128(9, 3))
    monkeypatch.setattr(fetch, "_decimal_text_to_float", no_text)
    assert fetch._decimal_to_float(values.slice(1)).to_pylist() == [None, -0.001]
    with pytest.raises(AssertionError, match="text cast"):
        fetch._decimal_to_float(pa.array([Decimal(2**53 + 1)], pa.decimal128(18, 0)))


class DbError(Exception):
    """A driver error with its SQLSTATE, as mssql-python raises them."""

    def __init__(self, sqlstate: str):
        super().__init__(f"[{sqlstate}] boom")
        self.sqlstate = sqlstate


class FakeConnection:
    def __init__(self):
        self.error: BaseException | None = None
        self.closed, self.executed = False, 0

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


class FakeCursor:
    description = [("a", int)]

    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, *params):
        self.conn.executed += 1
        if self.conn.error is not None:
            raise self.conn.error

    def arrow(self, batch_size):
        return pa.table({"a": pa.array([1], pa.int32())})

    def close(self):
        pass


class Connections(list[FakeConnection]):
    """The connections _arrow_query opened, newest last."""

    new_error: BaseException | None = None  # what new connections raise


@pytest.fixture
def connections(monkeypatch) -> Connections:
    monkeypatch.setattr(fetch, "_odbc", threading.local())
    made = Connections()

    def connect(url):
        made.append(FakeConnection())
        made[-1].error = made.new_error
        return made[-1]

    monkeypatch.setattr(fetch, "_odbc_connect", connect)
    return made


URL = sa.engine.make_url("mssql+pymssql://u:p@h/d")
STMT = sa.select(sa.literal(1).label("a"))


def test_a_dropped_cached_connection_is_replaced_once(connections):
    fetch._arrow_query(URL, STMT)
    fetch._arrow_query(URL, STMT)
    assert len(connections) == 1  # cached
    connections[0].error = DbError("08S01")  # communication link failure
    fetch._arrow_query(URL, STMT)
    assert len(connections) == 2 and connections[0].closed
    # Lost again, and the server is down: the retry's error is raised,
    # chained to the first one, and nothing more is tried.
    connections[1].error = DbError("08S01")
    connections.new_error = DbError("08001")
    with pytest.raises(DbError) as raised:
        fetch._arrow_query(URL, STMT)
    assert raised.value.sqlstate == "08001"
    assert isinstance(cause := raised.value.__cause__, DbError)
    assert cause.sqlstate == "08S01"
    assert len(connections) == 3
    assert connections[1].executed == 2 and connections[2].executed == 1


@pytest.mark.parametrize(
    "error",
    [DbError("HYT00"), DbError("22003"), MemoryError(), KeyboardInterrupt()],
    ids=["timeout", "conversion", "memory", "interrupt"],
)
def test_other_errors_are_not_retried(connections, error):
    fetch._arrow_query(URL, STMT)
    connections[0].error = error
    with pytest.raises(type(error)):
        fetch._arrow_query(URL, STMT)
    assert connections[0].executed == 2 and len(connections) == 1
    # Not reused: its state after a failed query is unknown.
    assert connections[0].closed
    fetch._arrow_query(URL, STMT)
    assert len(connections) == 2


def test_a_closed_connection_is_replaced(connections):
    mssql_python = pytest.importorskip("mssql_python")
    fetch._arrow_query(URL, STMT)
    connections[0].error = mssql_python.InterfaceError(
        "Connection is closed", "Connection is closed"
    )
    fetch._arrow_query(URL, STMT)
    assert len(connections) == 2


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
                # 0001-01-01: onset unknown (alert 1), end not reached (row 0
                # of alert 1, both rows of alert 2).
                {"AlertId": str(uuid.UUID(int=k // 2 + 1)), "PatientId": PID,
                 "TimeStamp": T0 + timedelta(seconds=20 * k),
                 "Source": 1, "Code": 2 + k // 2, "Label": f"Alarme {k // 2}",
                 "Severity": k // 2, "Kind": 0, "IsSilenced": k == 1,
                 "SubtypeId": 196648, "SourceDeviceId": 77,
                 "AnnounceTime": T0 + timedelta(seconds=40 * (k // 2)),
                 "OnsetTime": datetime(1, 1, 1, tzinfo=timezone.utc) if k < 2
                 else T0 + timedelta(seconds=35),
                 "EndTime": T0 + timedelta(seconds=30) if k == 1
                 else datetime(1, 1, 1, tzinfo=timezone.utc)}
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
    fetch.set_driver("pymssql")
    slow = read(mssql_uri, *window)
    fetch.set_driver("mssql-python")
    fast = read(mssql_uri, *window)
    assert len(slow)
    pd.testing.assert_frame_equal(fast, slow)


@pytest.mark.mssql
def test_mssql_python_native_patients(mssql_uri):
    def read():
        return read_patients_dwc_native(
            dtbegin=T0, dtend=T0 + timedelta(hours=3), uri=mssql_uri
        )

    fetch.set_driver("pymssql")
    slow = read()
    fetch.set_driver("mssql-python")
    fast = read()
    assert len(slow) == 2
    assert sorted(slow.index) == sorted([PID, OTHER])
    pd.testing.assert_frame_equal(fast, slow)

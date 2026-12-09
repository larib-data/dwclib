import configparser
import importlib.util
import os
import threading
import uuid
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import cast
from warnings import warn

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from platformdirs import user_config_dir
from sqlalchemy import MetaData, Table, create_engine
from sqlalchemy.dialects.mssql.pyodbc import MSDialect_pyodbc
from sqlalchemy.engine import URL, Engine
from sqlalchemy.sql import ClauseElement
from sqlalchemy.sql.compiler import SQLCompiler

DRIVERS = ("auto", "pymssql", "mssql-python")
DEFAULT_ODBC_OPTIONS = "Encrypt=yes;TrustServerCertificate=yes"
ARROW_BATCH = 65_536

dwcuri: URL | None = None
pguri: URL | None = None
dwc_driver = "auto"
odbc_options = DEFAULT_ODBC_OPTIONS
_driver_override: str | None = None
config_dir = Path(
    user_config_dir(appname="larib-data", appauthor="larib-data", roaming=True)
)
configfile = config_dir / "config.ini"


def update_config(newconfig):
    config = configparser.ConfigParser()
    config.read_string(newconfig)
    configfile.parent.mkdir(parents=True, exist_ok=True)
    with open(configfile, "w") as fd:
        config.write(fd)
    load_config()


def load_config():
    global dwcuri, pguri, dwc_driver, odbc_options
    config = configparser.ConfigParser()
    config.read(configfile)
    dwc_driver = config.get("dwc", "driver", fallback="auto")
    odbc_options = config.get("dwc", "odbc_options", fallback=DEFAULT_ODBC_OPTIONS)

    try:
        dwcuri = URL.create(
            "mssql+pymssql",
            username=config.get("dwc", "user"),
            password=config.get("dwc", "pass"),
            host=config.get("dwc", "host"),
            database=config.get("dwc", "dbname"),
        )
    except configparser.Error:
        warn(f"No valid DWC configuration in {configfile}.", RuntimeWarning)

    try:
        pguri = URL.create(
            "postgresql+psycopg",
            username=config.get("dwcmeta", "user"),
            password=config.get("dwcmeta", "pass"),
            host=config.get("dwcmeta", "host"),
            database=config.get("dwcmeta", "dbname"),
        )
    except configparser.Error:
        warn(f"No valid DWCmeta configuration in {configfile}.", RuntimeWarning)


def get_dwcuri() -> URL:
    """Return the DWC (MSSQL) URI from the config, read at call time."""
    if dwcuri is None:
        raise RuntimeError(f"No valid DWC configuration in {configfile}.")
    return dwcuri


def get_pguri() -> URL:
    """Return the DWCmeta (Postgres) URI from the config, read at call time."""
    if pguri is None:
        raise RuntimeError(f"No valid DWCmeta configuration in {configfile}.")
    return pguri


def get_engine(uri: str | URL) -> Engine:
    """Return a shared engine (and so a connection pool) for ``uri``.

    One engine per URI and process: connections are reused across read_* calls
    instead of a new TCP connection and login each time. Keyed on the process id
    so that forked workers (dask, multiprocessing) never share sockets.
    """
    return _engine(uri, os.getpid())


@lru_cache(maxsize=16)
def _engine(uri: str | URL, _pid: int) -> Engine:
    # pre_ping: a cheap check on checkout, so a connection dropped by the
    # server or the network while idle in the pool is replaced, not used.
    return create_engine(uri, pool_pre_ping=True)


def naive_utc(bound) -> datetime:
    """A query time bound (ISO string or datetime) as a naive UTC datetime.

    DWC TimeStamps are datetimeoffset; a naive value is compared as UTC.
    Aware datetimes must be converted here: pymssql sends them without their
    offset (Europe/Paris would be read as UTC) or, in summer, as an invalid
    string. Naive bounds are taken as UTC, as before.
    """
    ts = pd.Timestamp(bound)
    if ts.tz is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    out = ts.to_pydatetime()
    if not isinstance(out, datetime) or out is pd.NaT:
        raise ValueError(f"not a time bound: {bound!r}")
    return out


def set_driver(name: str | None) -> None:
    """Choose the DWC fetch driver: auto, pymssql or mssql-python.

    Overrides the ``driver`` key of the ``[dwc]`` config section; None goes
    back to the config.
    """
    if name is not None:
        _check_driver(name)
    global _driver_override
    _driver_override = name


def _check_driver(name: str) -> str:
    if name not in DRIVERS:
        raise ValueError(f"unknown DWC driver {name!r}, expected one of {DRIVERS}")
    return name


def resolve_driver() -> str:
    """The DWC driver in use: pymssql or mssql-python (auto: if installed)."""
    name = _check_driver(_driver_override or dwc_driver)
    if name == "auto":
        found = importlib.util.find_spec("mssql_python") is not None
        return "mssql-python" if found else "pymssql"
    return name


def fetch_driver(engine: Engine) -> str:
    """The driver read_frame uses for ``engine``.

    mssql-python only replaces the fetch from SQL Server; other databases
    (SQLite, the DWCmeta Postgres) go through their SQLAlchemy driver.
    """
    if engine.dialect.name == "mssql" and resolve_driver() == "mssql-python":
        return "mssql-python"
    return engine.dialect.driver


def read_frame(stmt: ClauseElement, engine: Engine, index_col=None) -> pd.DataFrame:
    """Run a SQLAlchemy statement into a DataFrame, with the configured driver.

    With mssql-python the result comes as Arrow columns, not one Python object
    per value, and is converted to the same dtypes and values as pd.read_sql
    through pymssql.
    """
    if fetch_driver(engine) != "mssql-python":
        with engine.connect() as conn:
            return pd.read_sql(stmt, conn, index_col=index_col)
    df = arrow_to_pandas(*_arrow_query(engine.url, stmt))
    return df.set_index(index_col) if index_col is not None else df


def odbc_connection_string(url: URL, options: str | None = None) -> str:
    """ODBC connection string for the server of ``url``, plus ``options``."""

    def braced(value) -> str:
        return "{" + str(value or "").replace("}", "}}") + "}"

    server = url.host or ""
    if url.port:
        server += f",{url.port}"
    parts = [
        f"Server={server}",
        f"Database={braced(url.database)}",
        f"UID={braced(url.username)}",
        f"PWD={braced(url.password)}",
    ]
    options = odbc_options if options is None else options
    return ";".join(parts + ([options.strip(";")] if options else []))


def odbc_sql(stmt: ClauseElement) -> tuple[str, list]:
    """SQL Server text with ``?`` placeholders, and its parameters in order."""
    # Without an explicit qmark paramstyle the dialect, built without its
    # DBAPI, falls back to :name placeholders.
    dialect = MSDialect_pyodbc(paramstyle="qmark")
    compiled = cast(
        SQLCompiler,
        stmt.compile(dialect=dialect, compile_kwargs={"render_postcompile": True}),
    )
    return str(compiled), [compiled.params[k] for k in compiled.positiontup or []]


# Per thread, as a connection runs one query at a time (dask partitions are
# read from several threads), and per process id, so forked workers never
# share sockets.
_odbc = threading.local()


def _arrow_query(url: URL, stmt: ClauseElement) -> tuple[pa.Table, list[str]]:
    sql, params = odbc_sql(stmt)
    conns: dict = _odbc.__dict__.setdefault("conns", {})
    key = (url, os.getpid())
    conn = conns.get(key)
    if conn is not None:
        try:
            return _fetch_arrow(conn, sql, params)
        except Exception:
            # Maybe a connection dropped while idle: retry once on a new one.
            del conns[key]
            try:
                conn.close()
            except Exception:
                pass
    conn = conns[key] = _odbc_connect(url)
    return _fetch_arrow(conn, sql, params)


def _odbc_connect(url: URL):
    import mssql_python

    return mssql_python.connect(odbc_connection_string(url), autocommit=True)


def _fetch_arrow(conn, sql: str, params: list) -> tuple[pa.Table, list[str]]:
    cursor = conn.cursor()
    try:
        cursor.execute(sql, *params)
        guids = [d[0] for d in cursor.description or [] if d[1] is uuid.UUID]
        return cursor.arrow(batch_size=ARROW_BATCH), guids
    finally:
        cursor.close()


def arrow_to_pandas(table: pa.Table, guids=()) -> pd.DataFrame:
    """An mssql-python Arrow result as pd.read_sql would build it from pymssql.

    Numbers widen to int64 / float64 (pymssql gives Python ints, floats and
    Decimals, which read_sql coerces to float), time zones become UTC, and
    uniqueidentifiers (``guids``, upper case from ODBC) take the lower case of
    ``str(uuid.UUID)``. Binary values stay ``bytes``.
    """
    columns = []
    for name, col in zip(table.column_names, table.columns):
        kind = col.type
        if pa.types.is_decimal(kind):
            # Arrow's direct cast is not correctly rounded (unlike
            # float(Decimal)); parsing the decimal text is.
            col = col.cast(pa.string()).cast(pa.float64())
        elif pa.types.is_floating(kind):
            col = col.cast(pa.float64())
        elif pa.types.is_integer(kind):
            col = col.cast(pa.int64())
        elif pa.types.is_timestamp(kind) and kind.tz is not None:
            col = col.cast(pa.timestamp(kind.unit, "UTC"))
        elif name in guids:
            col = pc.utf8_lower(col)  # ty: ignore[missing-attribute]
        columns.append(col)
    return pa.Table.from_arrays(columns, names=table.column_names).to_pandas()


@lru_cache(maxsize=64)
def reflect_table(engine: Engine, name: str, schema: str | None = None) -> Table:
    """Reflect a table once per engine instead of once per query."""
    return Table(name, MetaData(schema=schema), autoload_with=engine)


if configfile.exists():
    load_config()
else:
    warn(f"Configuration file {configfile} does not exist.", RuntimeWarning)

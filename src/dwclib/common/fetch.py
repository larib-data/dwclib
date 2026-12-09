"""The fetch seam: run a reader's query with the configured DWC driver.

pymssql goes through ``pd.read_sql``; mssql-python (the ``fast`` extra) fetches
Arrow columns over ODBC, converted to the same dtypes and values. The
``driver`` and ``odbc_options`` keys of the ``[dwc]`` config section are read
by :mod:`dwclib.common.db`.
"""

import importlib.util
import os
import sys
import threading
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from typing import cast

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from sqlalchemy.dialects.mssql.pyodbc import MSDialect_pyodbc
from sqlalchemy.engine import URL, Engine
from sqlalchemy.sql import ClauseElement
from sqlalchemy.sql.compiler import SQLCompiler

from dwclib.common import db

DRIVERS = ("auto", "pymssql", "mssql-python")
ARROW_BATCH = 65_536

_driver_override: str | None = None


def check_driver(name: str) -> str:
    """Validates a DWC driver name.

    Args:
        name: ``auto``, ``pymssql`` or ``mssql-python``.

    Returns:
        ``name``, unchanged.

    Raises:
        ValueError: If ``name`` is not a known driver.
    """
    if name not in DRIVERS:
        raise ValueError(f"unknown DWC driver {name!r}, expected one of {DRIVERS}")
    return name


def set_driver(name: str | None) -> str | None:
    """Chooses the DWC fetch driver for the session.

    Args:
        name: ``auto``, ``pymssql`` or ``mssql-python``, overriding the
            ``driver`` key of the ``[dwc]`` config section; None goes back to
            the config.

    Returns:
        The previous override (None if the config applied), so that
        ``set_driver(previous)`` restores it.

    Raises:
        ValueError: If ``name`` is not a known driver.
    """
    global _driver_override
    if name is not None:
        check_driver(name)
    previous, _driver_override = _driver_override, name
    return previous


@contextmanager
def using_driver(name: str | None) -> Generator[None]:
    """Uses a DWC fetch driver inside a ``with`` block, then restores the previous.

    Args:
        name: As for :func:`set_driver`.

    Yields:
        None.
    """
    previous = set_driver(name)
    try:
        yield
    finally:
        set_driver(previous)


def configured_driver() -> str:
    """Resolves the DWC driver in use, override or config.

    Returns:
        ``pymssql`` or ``mssql-python``; ``auto`` resolves to mssql-python when
        it is installed.

    Raises:
        ValueError: If the config names an unknown driver.
    """
    name = check_driver(_driver_override or db.dwc_driver)
    if name == "auto":
        found = importlib.util.find_spec("mssql_python") is not None
        return "mssql-python" if found else "pymssql"
    return name


def driver_for(engine: Engine) -> str:
    """Names the driver :func:`read_frame` uses for an engine.

    mssql-python only replaces the fetch from SQL Server; other databases
    (SQLite, the DWCmeta Postgres) go through their SQLAlchemy driver.

    Args:
        engine: The engine of the query.

    Returns:
        ``mssql-python``, or the SQLAlchemy driver of ``engine``.
    """
    if engine.dialect.name == "mssql" and configured_driver() == "mssql-python":
        return "mssql-python"
    return engine.dialect.driver


def read_frame(stmt: ClauseElement, engine: Engine, index_col=None) -> pd.DataFrame:
    """Runs a SQLAlchemy statement into a dataframe, with the configured driver.

    With mssql-python the result comes as Arrow columns, not one Python object
    per value, and is converted to the same dtypes and values as
    ``pd.read_sql`` through pymssql.

    Args:
        stmt: The query.
        engine: The engine to run it on.
        index_col: Optional column to use as the index.

    Returns:
        The result as a pandas dataframe.
    """
    if driver_for(engine) != "mssql-python":
        with engine.connect() as conn:
            return pd.read_sql(stmt, conn, index_col=index_col)
    df = arrow_to_pandas(*_arrow_query(engine.url, stmt))
    return df.set_index(index_col) if index_col is not None else df


def odbc_connection_string(url: URL, options: str | None = None) -> str:
    """Builds the ODBC connection string for the server of a SQLAlchemy URL.

    Args:
        url: The ``mssql+pymssql`` URL of the config.
        options: Extra ODBC options; None takes ``odbc_options`` of the config.

    Returns:
        The connection string, values braced and escaped.
    """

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
    options = db.odbc_options if options is None else options
    return ";".join(parts + ([options.strip(";")] if options else []))


def odbc_sql(stmt: ClauseElement) -> tuple[str, list]:
    """Compiles a statement for ODBC.

    Args:
        stmt: The query.

    Returns:
        The SQL Server text with ``?`` placeholders, and its parameters in
        order.
    """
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
    cached = key in conns
    try:
        return _fetch_arrow(conns, key, url, sql, params)
    except Exception as first:
        if not (cached and _connection_lost(first)):
            raise  # a timeout, a conversion error... would only happen again
        # Dropped while idle in the cache: retry once on a new connection.
        try:
            return _fetch_arrow(conns, key, url, sql, params)
        except Exception as again:
            raise again from first


def _connection_lost(e: Exception) -> bool:
    # SQLSTATE class 08 is "connection exception" (08S01: communication link
    # failure); mssql-python raises InterfaceError on a closed connection.
    if str(getattr(e, "sqlstate", None) or "").startswith("08"):
        return True
    driver = sys.modules.get("mssql_python")
    return driver is not None and isinstance(e, driver.InterfaceError)


def _fetch_arrow(conns: dict, key, url: URL, sql: str, params: list):
    conn = conns.get(key)
    if conn is None:
        conn = conns[key] = _odbc_connect(url)
    try:
        cursor = conn.cursor()
        try:
            cursor.execute(sql, *params)
            guids = [d[0] for d in cursor.description or [] if d[1] is uuid.UUID]
            return cursor.arrow(batch_size=ARROW_BATCH), guids
        finally:
            cursor.close()
    except BaseException:
        # The connection may be left mid-result or dead: never reuse it.
        conns.pop(key, None)
        try:
            conn.close()
        except Exception:
            pass
        raise


def _odbc_connect(url: URL):
    import mssql_python

    return mssql_python.connect(odbc_connection_string(url), autocommit=True)


def arrow_to_pandas(table: pa.Table, guids=()) -> pd.DataFrame:
    """Converts an mssql-python Arrow result as pd.read_sql would from pymssql.

    Numbers widen to int64 / float64 (pymssql gives Python ints, floats and
    Decimals, which read_sql coerces to float), time zones become UTC, and
    uniqueidentifiers take the lower case of ``str(uuid.UUID)``. Binary values
    stay ``bytes``.

    Args:
        table: The Arrow result.
        guids: Names of the uniqueidentifier columns (upper case from ODBC).

    Returns:
        The result as a pandas dataframe.
    """
    columns = []
    for name, col in zip(table.column_names, table.columns):
        kind = col.type
        if pa.types.is_decimal(kind):
            col = pa.chunked_array(
                [_decimal_to_float(c) for c in col.chunks], pa.float64()
            )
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


def _decimal_to_float(chunk: pa.Array) -> pa.Array:
    # float(Decimal) is the correctly rounded value of unscaled / 10**scale.
    # IEEE division is correctly rounded too when both operands are exact
    # floats: |unscaled| <= 2**53, and 10**scale for scale <= 22. Arrow's own
    # decimal cast is not correctly rounded; parsing the decimal text is, but
    # 50 times slower.
    kind = chunk.type
    fast = (
        pa.types.is_decimal128(kind)
        and kind.precision <= 18  # unscaled values fit the low 64-bit word
        and kind.scale >= 0
        and sys.byteorder == "little"
        and len(chunk) > 0
    )
    if fast:
        words = np.frombuffer(chunk.buffers()[1], dtype=np.int64)
        unscaled = words[2 * chunk.offset : 2 * (chunk.offset + len(chunk)) : 2]
        valid = None
        if chunk.null_count:
            valid = chunk.is_valid().to_numpy(zero_copy_only=False)
            unscaled = np.where(valid, unscaled, 0)
        if np.abs(unscaled).max() <= 2**53:
            values = unscaled / 10.0**kind.scale
            return pa.array(
                values, pa.float64(), mask=None if valid is None else ~valid
            )
    return _decimal_text_to_float(chunk)


def _decimal_text_to_float(chunk: pa.Array) -> pa.Array:
    return chunk.cast(pa.string()).cast(pa.float64())

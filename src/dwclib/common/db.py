import configparser
import os
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from warnings import warn

import pandas as pd
from platformdirs import user_config_dir
from sqlalchemy import MetaData, Table, create_engine
from sqlalchemy.engine import URL, Engine

DEFAULT_ODBC_OPTIONS = "Encrypt=yes;TrustServerCertificate=yes"

dwcuri: URL | None = None
pguri: URL | None = None
# [dwc] keys of the fetch driver (dwclib.common.fetch)
dwc_driver = "auto"
odbc_options = DEFAULT_ODBC_OPTIONS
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


@lru_cache(maxsize=64)
def reflect_table(engine: Engine, name: str, schema: str | None = None) -> Table:
    """Reflect a table once per engine instead of once per query."""
    return Table(name, MetaData(schema=schema), autoload_with=engine)


if configfile.exists():
    load_config()
else:
    warn(f"Configuration file {configfile} does not exist.", RuntimeWarning)

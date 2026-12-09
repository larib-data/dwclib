# Overview
Python wrapper to DataWarehouse Connect.
-   Free software: ISC license

## Installation
`pip install dwclib` (add the `dwcmeta` extra to search patients in DWCmeta,
the `dask` extra for dask support). Python 3.13 or newer.

The MCP server that used to ship here has moved to
[laribdb_mcp](https://github.com/larib-data/laribdb_mcp).

### Fast driver
`pip install "dwclib[fast]"` adds Microsoft's
[mssql-python](https://github.com/microsoft/mssql-python), which ships its own
ODBC driver and fetches results as Arrow columns: several times faster than
pymssql on large numerics or waves queries, with the same DataFrames. dwclib
uses it whenever it is installed. Two optional keys of the `[dwc]` section of
`config.ini` control it:

```ini
[dwc]
# auto (the default: mssql-python if installed), pymssql or mssql-python
driver = auto
# Extra ODBC connection options for mssql-python (this is the default)
odbc_options = Encrypt=yes;TrustServerCertificate=yes
```

`dwclib.common.fetch.set_driver("pymssql")` overrides the config for the
session (`set_driver(None)` goes back to it), and
`with dwclib.common.fetch.using_driver("pymssql"):` for a block. Without internet access, download the
wheels elsewhere (`pip download mssql-python -d wheels`, for the target
platform) and install them with
`pip install --no-index --find-links wheels mssql-python`.

### Extracting a cohort
`dwclib-extract STAYS.csv OUT_DIR --workers 3` reads each stay of a CSV
(columns `patientid`, `dtbegin`, `dtend`; naive bounds are UTC, `dtend`
excluded) with `read_numerics`, `read_waves`, `read_enumerations` and
`read_alerts`, and writes one Parquet file per stay and kind:
`OUT_DIR/<kind>/<patientid>_<begin>_<end>.parquet`, plus `OUT_DIR/manifest.csv`
(status, rows, time and error of every task). Each worker process reads and
writes its own stays; 2 to 4 workers were measured 1.8 to 2.8 times faster than
one, so try 1, 2 and 4 on a trial batch. Existing files are skipped: rerun the
same command to resume after a crash or Ctrl-C, or to retry failed tasks.
Options: `--kinds numerics waves ...`, `--driver auto|pymssql|mssql-python`,
`--retries N`. From Python, `dwclib.extract.extract(stays, out_dir, ...)` also
takes a dataframe and per-kind `labels`. Run long extractions in tmux or screen.

## Development
The project is managed with [uv](https://docs.astral.sh/uv/) (`uv_build`
backend). Linting and formatting moved from nox, flake8 and darglint to ruff;
type checking uses ty.

```sh
uv sync
uv run ruff check && uv run ruff format --check
uv run ty check
uv run pytest
uv run --group docs sphinx-build -W docs docs/_build
uvx pip-audit
```

## Changelog
- Unreleased
    - pandas 3 (no dask by default; dask is an optional extra), Python 3.13+
    - `read_patients` filters and returns the NDA (`nda=`, `encounterid`)
    - Config is read at call time, so `update_config()` takes effect at once
    - Move the MCP server to laribdb_mcp
    - Replace nox, flake8 and darglint with ruff and ty; build with uv_build
    - SQLAlchemy below 2.0.42 (newer MSSQL reflection drops DWC columns)
    - Time bounds of every reader are sent to SQL Server as UTC (#5)
    - Optional `fast` extra: fetch with mssql-python (Arrow) when installed
    - `dwclib-extract` / `dwclib.extract`: resumable stay-by-stay extraction to
      Parquet, in several processes
    - New `unfold_wave_chunks`: decodes `read_wave_chunks` output (one or
      several patients) into one row per sample
    - `read_waves` reads a single patient and refuses a list: for several, use
      `read_wave_chunks` then `unfold_wave_chunks`
    - `read_patients_dwc_native` is indexed by lower case strings, no longer
      `uuid.UUID`; its `data_begin` / `data_end`, and the `read_alerts` times,
      are UTC datetimes whatever the offsets stored

- 2026.07.11
    - Update documentation, add MCP server, update dependencies, move from poetry to uv

- 2024.12.27
    - Support updating the config file through the API

- 2024.9.17
    - Support reading waves in binary chunks without conversion

- 2024.5.10
    - Support searching patients directly in DWC without DWCmeta

- 2024.4.4
    - Support querying enumerations
    - Update dependencies

- 2023.6.21
    - Remove all occurences of naive datetime since dask now support tz-aware
    - New config file syntax to be compatible with other libraries
    - Fix a bug when Pleth waveform return all NaN

- 2023.6.7
    - Support for querying alerts using the read_alerts call
    - Use the platformdirs package for config file location

- 2022.9.14
    - Support numeric labels and sublabels in read_patients and read_numerics
    - Support to query for multiple patients at once in read_numerics

- 2022.6.23
    - Convert packaging from flit to poetry
    - Add linting and testing with nox, flake8 and safety
    - Create scaffolding for future Sphinx documentation
    - Fix a number of bugs in corner cases (division by zero, ...)
    - Add a generic Dask wrapper to run custom DWC queries with Dask

- 2022.3.22
    - Convert packaging from old-style setup.py to flit
    - Refactor: extract common code between dask and pandas version
    - No longer relies on user defined function in the database
    - Patients: add read_patient function to fetch a single patient
    - Numerics: read_numerics patientids can be a list or a str. When it is a list, a MultiIndex is returned


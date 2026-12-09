Extraction
==========

``dwclib-extract`` (or :func:`dwclib.extract.extract` from Python) extracts a
cohort stay by stay: for each stay and each kind of data it calls
:func:`~dwclib.read_numerics`, :func:`~dwclib.read_waves`,
:func:`~dwclib.read_enumerations` or :func:`~dwclib.read_alerts` and writes the
dataframe to a Parquet file, in one or several processes.

.. code-block:: console

   $ dwclib-extract stays.csv out --workers 3
   $ dwclib-extract stays.csv out --kinds numerics waves --driver mssql-python

.. code-block:: python

   from dwclib.extract import extract

   manifest = extract("stays.csv", "out", workers=3, labels={"waves": ["II", "Pleth"]})


Input
-----

A CSV file (or a dataframe) with one stay per row and the columns:

- ``patientid``: one DWC patient id (GUIDs are taken in lower case, as the
  readers return them, so the same GUID in two cases is one stay);
- ``dtbegin`` and ``dtend``: the window to extract, half-open
  (``dtbegin <= TimeStamp < dtend``), as ISO 8601 strings or datetimes. Naive
  bounds are UTC; bounds with an offset or a time zone are converted to UTC.

Other columns are ignored. From :func:`~dwclib.read_patients`, whose
``data_end`` is the last sample (so it would be left out):

.. code-block:: python

   import pandas as pd
   from dwclib import read_patients

   found = read_patients(clinicalunit="REA", dtbegin="2025-01-01", dtend="2025-02-01")
   stays = pd.DataFrame(
       {
           "dtbegin": found["data_begin"],
           "dtend": found["data_end"] + pd.Timedelta(seconds=1),
       }
   ).reset_index()  # the patientid index becomes a column
   stays.to_csv("stays.csv", index=False)


Output
------

One file per stay and kind, ``OUT_DIR/<kind>/<patientid>_<begin>_<end>.parquet``,
with the bounds in UTC, e.g.
``waves/0f6c...e2_20250103T080000Z_20250103T143000Z.parquet``. Each holds what
the reader returns (pivoted numerics and enumerations, one column per wave
label); a stay without data gets an empty file. Read them back with
``pd.read_parquet``.

``OUT_DIR/manifest.csv`` gets one row per task as it finishes: time, kind,
patientid, bounds, status (``ok``, ``empty``, ``skipped``, ``failed``), rows,
seconds, MiB written, attempts and the error, if any. :func:`~dwclib.extract.extract`
returns the rows of the run as a dataframe.

The error is the exception type and the first 300 characters of its message,
which comes from the database driver: a SQL Server conversion error, for
instance, can quote the value it failed on. Treat the manifest and the log as
you treat the extracted data. ``dwclib-extract`` prints the count
per status at the end and exits with code 1 if a task failed.


Resume
------

Files are written under a hidden temporary name, flushed to disk, then
renamed, so a file that exists is complete, even after a power loss. Temporary
files left by a killed run are removed when the next run starts (do not run two
extractions into the same ``OUT_DIR`` at once). Tasks whose file exists are skipped: after a crash, a
Ctrl-C or failed tasks, run the same command again to extract what is missing.
A failed task is retried ``--retries`` times (2 by default) at the end of the
queue before it is recorded as failed; the other stays go on.


Workers
-------

``--workers N`` runs N processes, each reading and writing its own stays. A
stay mostly waits on the DWC server: 2 to 4 workers were measured 1.8 to 2.8
times faster than one, and each worker is one more concurrent query on the
shared server. Measure on a trial batch (a few dozen stays, ``--workers`` 1,
2 and 4, a new ``OUT_DIR`` each time) before a long run. A worker that dies,
for instance out of memory on a long waves stay, takes down the tasks running
beside it: these run again one at a time, so that only the task that kills its
worker counts a failed attempt (and is retried like any failure), then the
extraction goes on with N workers. In a script, call
``extract(..., workers=N)`` under ``if __name__ == "__main__":`` (workers
re-import the main module).

``--driver`` (``auto``, ``pymssql`` or ``mssql-python``) picks the DWC fetch
driver of every worker, overriding the ``driver`` key of ``config.ini`` (see
:func:`dwclib.common.fetch.set_driver`). Without it, the config decides.


Long runs
---------

A cohort can take hours: run it in ``tmux`` or ``screen`` so that it survives a
closed SSH session, and keep the log:

.. code-block:: console

   $ tmux new -s extract
   $ dwclib-extract stays.csv out --workers 3 2>&1 | tee -a extract.log

Each finished task logs a line with its progress, status, duration and an
estimate of the time left. Detach with ``Ctrl-b d`` and come back with
``tmux attach -t extract``. Ctrl-C stops the run (with workers, once the tasks
in flight are written).

.. autofunction:: dwclib.extract.extract

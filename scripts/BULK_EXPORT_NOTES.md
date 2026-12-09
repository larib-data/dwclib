# Bulk export of DWC: what we tried, what we learned

Working notes for the one-off export of the whole DWC database to Parquet.
Measurements come from `profile_waves.py` runs on the hospital server. The
reports hold only timings and counts.

## Goal

Copy the DWC waves and numerics to Parquet on our side once, then query them
there. Reading 40,000 patients one by one with `read_waves` at about 40 s each
would take weeks.

## Where the time goes (6.5 h stay, 10 wave labels, 104 MiB of chunks)

| step                                   | before fixes | first "fast" | now (`daf0d90`) |
|----------------------------------------|-------------:|-------------:|----------------:|
| connect, login, reflect tables         |        0.2 s |        0.2 s |           0.1 s |
| SQL query and transfer                 |        3.3 s |        3.3 s |           3.4 s |
| decode chunks into samples             |    ~80 s (1) |       25.7 s |           6.8 s |
| build the wide frame (one column/label)|  (included)  |       46.1 s |           5.7 s |
| `read_waves` total                     |       84.8 s |       76.3 s |      **16.3 s** |

(1) The old per-chunk code took 108–124 s inside the profiling script.

The server's CPU is about 5× slower than a laptop: the old code took 108 s
there against 22 s locally. The bulk export doesn't decode, so the
remaining 12 s of Python don't matter for it.

Numerics, same stay: `read_numerics` takes **39 s**, of which 36.5 s is
`read_sql`. The query starts returning rows in 0.9 s, then fetching 914k rows
takes 30 s (about 30k rows/s). Postprocess (1.6 s) and pivot (0.7 s) are
small.

## What is on the server (`dwc_inventory.py`)

| database | waves | numerics | est. wave blobs | est. numeric values |
|---|---|---|---:|---:|
| archive (`...2025`) | 2023-04-26 → 2026-05-13 | same | ~6,960 GiB | ~25.8 billion |
| live | 2026-04-30 → 2026-11-18 | 2024-09-09 → 2026-11-18 | ~390 GiB | ~1.7 billion |

The estimates extrapolate two one-hour samples per month (03:00 and 15:00
UTC). There are typically 15–60 patients monitored at the same time, with more
at 15:00. The two databases overlap from 2026-04-30 to 2026-05-13 (waves) and
from 2024-09 (numerics), so the export will hold some duplicates. The live
database has no data after 2026-11-18: DWC was retired then.

## Tracker

### Worked

- ✅ **Vectorised decode.** On real data it gives exactly the old output: 0 ns
  and 0.0 difference on all 10 labels and 11.8M rows.
- ✅ **Missing calibration decoded as identity** instead of crashing. This was
  needed: Pleth has no calibration in every one of its chunks.
- ✅ **The SQL query is fast:** 0.8 s to the first rows, then 42 MiB/s, for
  one patient over 6.5 h.
- ✅ **Profiling tools** (`profile_waves.py`, the `dwclib.timing` logs). Their
  reports contain no patient data.
- ✅ **Sort chunks, not samples** (commit `daf0d90`). SQL returns chunks in no
  particular order, so every signal fell back to sorting all its samples.
  Locally, on a synthetic 6.5 h stay with shuffled chunks: 29 s → 0.5 s.
  *To confirm on the server.*
- ✅ **Wide frame built with numpy** (`daf0d90`). Locally: 4 s → 1.1 s. The
  server took 46 s with pandas, which we could not reproduce locally (slower
  machine or memory pressure?). *To confirm on the server.*
- ✅ **No more lost edge chunks** (`34be786`). `Wave_` has one row per chunk,
  stamped a little after the chunk itself. The last 6 of 45,697 chunks were
  dropped because their `Wave_` row fell after the window. `Wave_` is now
  searched one minute beyond both edges. *The real lag is to be measured
  (`wave_row_lag` in the profile).*
- ✅ **Time-zone-aware bounds** (`09f1da3`, found in review). pymssql drops the
  offset of aware datetimes: a Europe/Paris bound was read as UTC (1 h off),
  and summer times were sent as invalid strings. Waves and numerics bounds
  are now converted to UTC first. Naive bounds are still taken as UTC.
  The dask readers reuse these queries, so they are fixed too. Enumerations,
  alerts and `read_patients` (DWC path) still have this older bug: issue
  larib-data/dwclib#5.

### Didn't work, and why

- ❌ **First "fast" version gained only 85 s → 76 s.** The synthetic test data
  had chunks in order and labels on the same grid; the real data has neither.
  Lesson: benchmark on data shaped like the real one (now
  `bench_real_shape`-style: 10 labels, 2/8/16 ms, 5.12 s chunks, shuffled).
- ❌ **Diagnosis "the SQL dominates"** was wrong. It was inferred from total
  times; the phase-by-phase profile shows SQL is 4 s of 76 s.
- ❌ **Sharing connections and reflected tables:** no measurable gain
  (connecting takes 0.05 s). It is harmless, so it stays.
- ❌ **Execution plan:** our login has no SHOWPLAN permission. No longer
  needed.
- ❌ **Looking `Wave_` up by id instead of by time:** the equivalent check took
  about 5 minutes. Dropped in favour of the time margin.
- ❌ **First profile run found no data:** the patient id and the dates were
  from different stays.

### Not yet known

- ❓ **Network ceiling:** 4 processes reach ~109 MiB/s, which looks like a
  saturated 1 Gbit/s link. If so, 2 processes may already be enough.
- ✅ **Why the live database stops on 2026-11-18:** DWC was retired (replaced
  by CIM). The export is a one-off.

### Learned on 2026-12-08 (second profile and inventory)

- ✅ **`read_waves`: 76 s → 16.3 s on the server**, with output identical to
  the old code (10 labels, 11.8M rows).
- ✅ **No chunk lost any more:** 45,697 of 45,697 returned. A chunk's `Wave_`
  row is stamped between 25 s before and 11 s after the chunk. The 1 min
  margin covers that twice over.
- ✅ **Bulk waves read is fast:** all patients for 60 min (31 patients,
  254 MiB) took 4.6 s, i.e. 57 MiB/s. At that rate, all waves (~7.3 TiB) take
  about 40 h with one worker.
- ❌ **Numerics lose values:** 536 of 914,554 (0.06%). The `Numeric_` row is
  stamped between −187 s and +175 s from its value, and for 486 values it
  wasn't found within ±10 min at all. A time margin can't fix this reliably.
- ❌ **Numerics are now the bottleneck:** ~27.5 billion values at 30k rows/s
  is about 10 days with one worker.

### Learned on 2026-12-08 (`profile_fetch.py`)

- ✅ **The server is not the bottleneck.** Counting and checksumming the
  1.15M `NumericValue_` rows of the long stay on the server takes 1 s;
  fetching them takes 35 s.
- ✅ **Our CPU is.** In every fetch variant, CPU time is 98–99% of wall time.
  The driver (pymssql) builds one Python object per value (`datetime` with
  time zone, `UUID`, `Decimal`) at about 30 µs per row. Pandas and SQLAlchemy
  add little: 31 s for dwclib against 24 s for the bare driver.
- ✅ **Cheaper types help: 1.75×.** With timestamps sent as integers and
  uniqueidentifiers as 16 bytes, all columns of the stay come in 20 s instead
  of 35 s. Fetching in batches changes nothing.
- ✅ **Several processes help: 4 processes ≈ 2.8× one.** Each process gets
  about 30% slower (its own CPU time grows too, so it's our machine, not the
  server).
- ℹ️ **20% of `NumericValue_` rows have no `Value`** (1.15M rows, 914k with a
  value). dwclib drops them on purpose; the copy keeps them.
- ℹ️ **`Numeric_` is big:** one row per ~4 values (64k rows per 10 min), not
  a small definition table.
- ℹ️ **Types:** timestamps are `datetimeoffset`; `PatientId` and
  `CompoundValueId` are `uniqueidentifier`; `Value`, the calibrations and
  limits are `NUMERIC`.

### Learned on 2026-12-08 (Arrow-native drivers)

Installed offline from wheels: `mssql-python` 1.19.0 (Microsoft, ships its
own ODBC driver) and `arrow-odbc` 10.7.1.

| fetch | pymssql | mssql-python | arrow-odbc |
|---|---:|---:|---:|
| one patient's numerics, all columns (1.15M rows) | 35.0 s | **4.4 s** | 4.6 s |
| copy of the 4 tables, all patients, 10 min | 11.7 s | **1.7 s** | 2.9 s |
| same, 4 processes at once (MiB/s, all included) | 18.8 | **79** | 63 |

- ✅ **`mssql-python` is 7–8× faster** than pymssql, and lossless:
  - timestamps come back as UTC to the microsecond;
  - `Value` and the other NUMERICs as exact `decimal128(9, 3)`;
  - uniqueidentifiers as strings.

  Only the original UTC offset isn't kept (the instant is).
- ❌ **`arrow-odbc`** returns `datetimeoffset` as text and is slower with
  several processes: not retained.
- ℹ️ **The bottleneck has moved.** Copying waves now uses half a CPU while it
  waits: the network or the server sets the pace, no longer our CPU.

## Decisions

The options still open for the team are in
[BULK_EXPORT_OPTIONS.md](BULK_EXPORT_OPTIONS.md).

- **Every column of every table is exported.** We are the cold storage: a
  partial copy is not acceptable (2026-12-08).
- **Patient ids in library error messages:** leave as is.

## Order of magnitude: per patient vs copying the tables (one process)

Volume from the inventory: ~7.3 TiB of wave chunks and ~27.5 billion numeric
values (~860,000 patient-hours of waves). Rates measured on the 6.5 h stay
and the 60 min all-patient slice.

| | waves | numerics | total |
|---|---:|---:|---:|
| per patient, old code (85 s waves per 104 MiB) | ~71 days | ~14 days | **~85 days** |
| per patient, `perf/waves-fast` (16 s per 104 MiB; 39 s per 914k values) | ~14 days | ~14 days | **~27 days** |
| copy the tables, all columns, as fetched today (measured) | ~1.8 days | ~15 days | **~17 days** |
| same, compact types | ~1.8 days | ~11 days | **~13 days** |
| compact types, 4 processes (≈ 2.8×) | ~0.6 day | ~4 days | **~4.5 days** |
| **mssql-python, 1 process** | ~1 day | ~1.6 days | **~2.6 days** |
| **mssql-python, 2–4 processes** (network-bound, ~110 MiB/s) | | | **~1–1.5 days** |

The copy rows are measured on a 10 min all-patient slice (`profile_fetch.py`).
They include what dwclib doesn't read: the rows without a value (+26%),
the `Numeric_` table, every column, and the conversion to Arrow. Per numeric
value, copying costs about the same as reading per patient; the gains come
from waves (no decoding), cheaper types and processes.

## How the export will work

`export_dwc.py --by time` reads one time slice (1 h by default) for all
patients at once. It writes the chunks as stored (packed int16 plus
calibration) to `OUT/waves/<slice>.parquet`, about 2.4× smaller than the raw
bytes. Numerics go to `OUT/numerics/<slice>.parquet`. Decoding happens later,
on our side, with `dwclib.unfold_wave_chunks`.

The export is resumable: existing files are skipped, and `manifest.csv` logs
every slice. Duplicates between databases can be cleaned up afterwards.

## Next runs on the server

```bash
# 1. Profile the long stay again: waves (new decode) and numerics.
python scripts/profile_waves.py LONG_ID BEGIN END --library --numerics --bulk-minutes 60

# 2. What is there to export, and how long it will take.
python scripts/dwc_inventory.py

# 3. One day, 1 then 2 workers: note the MiB/s it prints.
python scripts/export_dwc.py /data/dwc_test1 --begin DAY --end NEXT_DAY --workers 1
python scripts/export_dwc.py /data/dwc_test2 --begin DAY --end NEXT_DAY --workers 2
```

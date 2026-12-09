# Exporting DWC to the data lake: options

Options and estimates for the one-off export of the Philips DataWarehouse
Connect (DWC) data to our cold storage. Measurements come from the profiling
scripts in this folder (`profile_waves.py`, `profile_fetch.py`,
`dwc_inventory.py`). The run-by-run details are in
[BULK_EXPORT_NOTES.md](BULK_EXPORT_NOTES.md).

## Summary

- **DWC is retired.** It holds waves and numerics from 2023-04 to 2026-11 in two
  databases and receives no new data, so the export happens once.
- **The volume is large.** There are about 7.2 TiB of wave samples (about
  3 TiB as Parquet), about 27.5 billion numeric values, and about 860,000
  patient-hours of waves.
- **How long the export takes depends on the method:**
  - **reading per patient with the old code:** about 85 days to read
    everything;
  - **a better dwclib, with no change on the user's side:** about 2–4 times
    faster per patient, and more with several processes;
  - **copying the tables as they are:** about **1–2.6 days for everything**,
    including the data that dwclib leaves out today.
- **Two choices are left open for the team:**
  - what "no data lost" means: what dwclib returns today, or a full copy of the
    tables;
  - which database driver to use: pymssql, or the faster mssql-python.

## Context

### What DWC holds

| database | waves | numerics | wave samples | numeric values |
|---|---|---|---:|---:|
| archive | 2023-04-26 → 2026-05-13 | same | ~6,960 GiB, ~2.7 billion chunks | ~25.8 billion |
| live | 2026-04-30 → 2026-11-18 | 2024-09-09 → 2026-11-18 | ~390 GiB, ~0.15 billion chunks | ~1.7 billion |
| **total** | ~1,300 days | ~1,300 days | **~7.2 TiB** |

- **DWC has been replaced by CIM.** The live database stops on 2026-11-18.
- **The two databases overlap.** The overlap runs from 2026-04-30 to
  2026-05-13 for waves, and from 2024-09 for numerics. A copy of both databases
  therefore holds some duplicates, which can be removed afterwards.
- **15 to 60 patients are monitored at any time.** The count is higher in the
  afternoon than at night.
- **The estimates are extrapolated.** They come from two one-hour samples per
  month, at 03:00 and 15:00 UTC, all counted on the server.

### Tables

| table | rows (est.) | role |
|---|---:|---|
| `WaveSample_` | ~2.9 billion | one row per chunk of samples (int16, about 5 s), per patient |
| `Wave_` | ~2.9 billion | one row per chunk: label, sample period, calibration, unit (22 columns) |
| `NumericValue_` | ~34 billion, ~27.5 billion with a value | one row per value, per patient |
| `Numeric_` | ~7–9 billion | label, unit, limits, validity (17 columns); about one row per 4 values |
| `EnumerationValue_`, `Enumeration_` | to measure | enumerations |
| `Alert_` | to measure | alerts |
| `Patient_` | to measure | the link from `PatientId` to the patient and stay |

- **The definition tables are not small.** `Wave_` and `Numeric_` have about
  as many rows as the data they describe.
- **They have no `PatientId`.** dwclib attaches them to the values by time and
  id.

### Size on our side

| | raw | Parquet (est.) |
|---|---:|---:|
| waves (`WaveSample_` + `Wave_`) | ~7.2 TiB | **~3 TiB** (chunks stored as they are compress about 2.4×) |
| numerics (`NumericValue_` + `Numeric_`) | — | **~0.5–1 TiB** (a guess; to be measured on a trial day) |
| enumerations, alerts, patients | — | to measure, probably small |
| **total** | | **~3.5–4 TiB** |

## Options and estimated times

Times are wall-clock times for extracting every wave and numeric that DWC
holds, using 1 to 4 cores of the server (we are allowed 2–4). They are computed
from the inventory's volumes and the rates measured on one 6.5 h stay and on
10–60 minute slices of all patients.

`≈` marks figures that are extrapolated rather than measured.

| # | process | code | driver | cores | waves | numerics | **total** |
|---|---|---|---|---:|---:|---:|---:|
| 1 | per patient | dwclib as released (today) | pymssql | 1 | 71 d | 14 d | **~85 d** |
| 2 | per patient | `perf/waves-fast` | pymssql | 1 | 14 d | 14 d | **~27 d** |
| 3 | per patient | `perf/waves-fast` | pymssql | 2 | ≈8 d | ≈8 d | **≈15 d** |
| 4 | per patient | `perf/waves-fast` | pymssql | 4 | ≈5 d | ≈5 d | **≈10 d** |
| 5 | per patient | `perf/waves-fast` + driver switch (to build) | mssql-python | 1 | ≈12 d | ≈3 d | **≈15 d** |
| 6 | per patient | `perf/waves-fast` + driver switch (to build) | mssql-python | 2 | ≈7 d | ≈1.5 d | **≈8 d** |
| 7 | per patient | `perf/waves-fast` + driver switch (to build) | mssql-python | 4 | ≈4 d | ≈1 d | **≈5 d** |
| 8 | copy | copy exporter (to build) | pymssql | 1 | 1.8 d | 15 d | **~17 d** |
| 9 | copy | copy exporter (to build) | pymssql, compact types | 1 | 1.8 d | 11 d | **~13 d** |
| 10 | copy | copy exporter (to build) | pymssql, compact types | 2 | ≈1 d | ≈6 d | **≈7 d** |
| 11 | copy | copy exporter (to build) | pymssql, compact types | 4 | 0.6 d | 4 d | **~4.5 d** |
| 12 | copy | copy exporter (to build) | mssql-python | 1 | 1 d | 1.6 d | **~2.6 d** |
| 13 | copy | copy exporter (to build) | mssql-python | 2 | | | **≈1.5–2 d** |
| 14 | copy | copy exporter (to build) | mssql-python | 4 | | | **~1–1.5 d** |

- **Row 2:** waves are decoded about 5× faster (85 s → 16 s for the 6.5 h
  stay), with output identical to the old code. Numerics are unchanged (39 s).
- **Rows 3–4, 6–7 and 10** assume, as measured for fetching, that 2 cores give
  about 1.8× and 4 cores about 2.8×.
- **Rows 5–7** assume that dwclib's numerics query speeds up like the raw fetch
  (35 s → 4.4 s), which gives about 8 s per stay instead of 39 s. Decoding the
  waves (about 12 s per stay) stays the same.
- **The copy rows include everything:** all columns, the rows with no value,
  the definition tables, and the conversion to Arrow.
- **"Compact types" means sending simpler types from the server.** Timestamps
  are sent as integers and ids as 16 bytes. This changes the query only;
  nothing needs installing.
- **Rows 13–14 are limited by the network,** so waves and numerics aren't split.
  - 4 processes peaked at about 110 MiB/s, which looks like a full 1 Gbit/s
    link, so 2 cores may be nearly as fast as 4.
  - If the data lake shares that link, row 14 takes about 1.5–2 days.
- **A copy doesn't decode the waves.** The decoding (about 12 s per 6.5 h stay
  on the server) happens later, when the copy is read on our side.

### What each process involves

| | per patient (rows 1–7) | copy (rows 8–14) |
|---|---|---|
| data kept | what dwclib returns today (see the next section) | every row and every column of the tables |
| build work | rows 2–4: release the branch. Rows 5–7: switch the driver inside dwclib, ~1–2 d | a copy exporter, ~2–3 d |
| change for dwclib's users | none (rows 5–7: install the driver) | read from the copy instead of the database, see "Adapting the processes" |
| install on the server | none (rows 5–7: mssql-python wheels) | none for pymssql (rows 8–11); wheels for mssql-python (rows 12–14) |
| crash midway | resume at the next patient not done | resume at the next hour not done |
| come back for a few patients | re-extract them | look them up in the patient index and read their hours |
| output | as today: one result per patient | raw tables, by hour |

## What "no data lost" means (open choice)

**(B) What dwclib returns today.** Everything that `read_waves` and
`read_numerics` return, joined and formatted. Compared with what DWC stores,
this loses the following (measured on one 6.5 h stay):

- **Numeric values the join drops:** 536 of 914,554, or 0.06%.
  - The `Numeric_` row is stamped up to about 3 minutes away from its value.
  - For 486 of those values, no matching row exists within ±10 minutes, so no
    time margin can recover them.
- **Rows with no value:** 20% of the `NumericValue_` rows, dropped on purpose.
- **Columns:** dwclib reads only some of them.

  | table | columns read | columns not read |
  |---|---|---|
  | `WaveSample_` | 4 of 9 | `InvalidSamples`, `UnavailableSamples`, `PacedPulses`, `SequenceNumber`, `SourceDeviceId` |
  | `Wave_` | 8 of 22 | among others `UnitLabel`, `PhysioId`, `EcgLeadPlacement` |
  | `NumericValue_` | 4 of 11 | among others `Score`, `CompoundValueId`, `SourceDeviceId` |
  | `Numeric_` | 4 of 17 | among others `UnitLabel`, `Validity`, the limits |

- **Wave chunks at the edges of a window:** this was fixed on the current
  branch, and no chunk is lost any more.

**(A) A copy of the tables.** Every row and every column, as DWC stores it.
Nothing is lost when copying, and the joining happens later on our side.

**Only a copy can meet (A).** `Wave_` and `Numeric_` have no `PatientId`. A
per-patient extraction can reach them only through the time join, and that join
is where the values above are lost.

## Driver: pymssql or mssql-python (open choice)

| | pymssql | mssql-python 1.19 |
|---|---|---|
| speed (one stay's numerics, all columns, 1.15M rows) | 35 s | **4.4 s** |
| copy of the 4 tables, 10 min of all patients | 11.7 s | **1.7 s** |
| 4 processes | 19 MiB/s | **79 MiB/s** (~110 at its peak) |
| timestamps | time-zone-aware datetime, **keeps the original offset** | UTC instant, **offset dropped**, **cut to the microsecond** |
| `NUMERIC` values | `Decimal`, exact | `decimal128(9, 3)`, exact |
| ids (`uniqueidentifier`) | `UUID` | string |
| maturity | long established | new (Microsoft, 2025); ships its own ODBC driver |
| install | already there | offline from wheels (26 MB bundle), done once in a test environment |

- **Why mssql-python is faster:** pymssql builds one Python object per value,
  at about 30 µs per row. Our CPU is the limit, not the server, which counts and
  checksums 1.15M rows in 1 s.
- **arrow-odbc was also tested.** It's almost as fast, but it returns
  timestamps as text and is slower with several processes.

mssql-python's two losses don't matter if DWC behaves as it seems to:

- **The offset** can be recovered from the instant and the Europe/Paris rules,
  as long as every timestamp was written in Paris local time.
- **Digits below the microsecond** don't matter if DWC stores milliseconds,
  which it appears to.

Two aggregate queries on the server's sample hours would settle both; they
return counts only:

```sql
SELECT DATEPART(TZOFFSET, TimeStamp) AS offset_min, COUNT_BIG(*) AS n
FROM _Export.NumericValue_ WHERE TimeStamp >= :b AND TimeStamp < :e
GROUP BY DATEPART(TZOFFSET, TimeStamp);

SELECT COUNT_BIG(*) FROM _Export.NumericValue_
WHERE TimeStamp >= :b AND TimeStamp < :e
  AND DATEPART(NANOSECOND, TimeStamp) % 1000 <> 0;
```

If either query finds something unexpected, the copy can carry the offset as
one extra column (`DATEPART(TZOFFSET, TimeStamp)`), which costs almost nothing.

## CPUs and running it

**How many processes:** 2–4. Rather than guessing, run a trial day with 1, 2,
then 4 workers and note the MiB/s each time. If 2 workers give the same rate as
4, the network is the limit: use 2 and leave the cores to others.

**How to run it.** The default is one command, left running in `tmux` or
`screen`:

```bash
python scripts/export_dwc.py /datalake/dwc --workers 2
```

- **Progress:** it prints slices done out of the total, MiB/s and an ETA.
- **Log:** every finished slice is written to `manifest.csv`.
- **Crash or Ctrl-C:** run the same command again, and it skips what's
  already written.

If `tmux` and `screen` aren't available, the fallback is N terminals, each
running the same command on its own date range.

## Disk layout and number of files

The server has little local storage, so the export writes each slice directly
to the data lake.

| layout | files (4 main tables) | size per wave file | come back for a few patients | resume after a crash |
|---|---:|---:|---|---|
| by hour | ~155k | ~100 MiB | read the hours of their stay | redo the hour (1–2 min) |
| by day | ~6.5k | ~2.3 GiB | read the days of their stay | redo the day (~30 min) |
| by patient (per-patient routes only) | ~80k, plus definitions | very uneven | one file | redo the patient |
| **by hour + a patient index** | ~155k + 1 | ~100 MiB | look up the patient's hours, read only those | redo the hour |

- **File counts:** about 1,315 days of wave slices and 1,913 days of numeric
  slices, because both databases are copied, with their overlap.
- **Numeric file sizes** are a few MiB per hour.
- **Smaller tables** (enumerations, alerts, patients) can go in daily files or
  in a single file.

**The patient index** has one row per patient, database and table: its
`PatientId`, the first and last timestamps, and the row count. It's built from
`WaveSample_` and `NumericValue_` while copying, so it costs nothing extra.

Suggested tree:

```
dwc/<database>/<table>/<YYYY-MM-DD>/<HH>.parquet
dwc/patient_index.parquet
dwc/manifest.csv
```

**Network assumption.** The data lake is assumed to sit on a different network
link from SQL Server. If both go through the same 1 Gbit/s card, writing
(about 40% of the volume read, after compression) shares the link with
reading: row 14 then takes about 1.5–2 days instead of 1–1.5. How the server
reaches the data lake is not known yet.

## Adapting the processes to a copy

On the copy route, the data no longer comes from SQL Server but from Parquet
files, organised by hour, with all columns and still in DWC's own layout.
Whatever reads it has to do the same as dwclib does today:

1. join the values to their definitions;
2. decode the wave chunks;
3. format the output.

One way to keep the downstream code as it is would be for dwclib's
`read_waves`, `read_numerics` and `read_patients` to read the copy and return
the same DataFrames as today, with the source chosen in `config.ini`. Most of
the logic exists already: the join conditions, and the vectorised decode
(`unfold_chunks`), which works on raw chunks. The rough size is 3–5 days of
development and tests, including a comparison with the database on a few stays.

Points specific to the copy:

- **Definitions can sit in the neighbouring hour.** `Wave_` rows are stamped up
  to about 25 s before their chunk, and `Numeric_` rows up to about 3 minutes
  away from their value. A read near an hour boundary must also read the
  neighbouring hour's definitions.
- **Duplicates between the two databases** need removing, either once, or when
  reading.
- **Reading is fast.** Reading Parquet from the data lake is not limited by the
  server's CPU or by SQL Server.

## Checking that nothing was lost

Check a sample, not everything:

- **A few stays,** chosen across the period, both databases and short and long
  stays: compare row counts per table on the server with those in the copy, and
  compare dwclib's output from the database with its output from the copy. This
  is how the new `read_waves` was checked against the old one.
- **A few slices:** compare the server's row counts and the summed wave-blob
  lengths with the Parquet files.

The exporter's `manifest.csv` is there for resuming, not as a check.

## Open questions

- **The enumeration, alert and patient tables:** their volume, to add to
  `dwc_inventory.py`.
- **Offsets and sub-microsecond digits** in the timestamps: the two queries
  above.
- **The network ceiling:** is it a 1 Gbit/s link, and is it shared with the
  data lake?
- **How the server reaches the data lake,** and how fast it can write.
- **The numerics' size as Parquet:** to measure on the trial day.

## Suggested path (proposal)

This is one possible combination, given for discussion.

1. **Release the current branch now (rows 2–4).** Users of dwclib get faster,
   identical waves without changing anything.
2. **For cold storage, copy the tables (A) with mssql-python (rows 13–14).**
   - Go ahead only after the offset and precision check; if it finds
     something, add the offset column.
   - Use 2 workers, or 4 if the trial day shows a gain.
   - Write hourly files plus the patient index.
   - It takes about 1–2 days, and nothing is lost.
3. **Check a sample of stays** against the database.
4. **Then let the processes read from the copy,** preferably with the same
   dwclib calls.

If the copy is not wanted, rows 6–7 (mssql-python inside dwclib, 2–4
cores) are the fastest per-patient option.

## Possible timeline

The Christmas break is a good window for the full run.

| when | what |
|---|---|
| by ~Dec 15 | team decision; the inventory of the extra tables and the offset check on the server |
| Dec 15–19 | build the chosen route; trial day with 1/2/4 workers |
| from ~Dec 19 | full run (1–2 days for the copy; with a copy, there's time for a second attempt) |
| early January | sample check; adapt the processes if we copied |

The per-patient routes take 5 days or more for the full data, so a failed run
could not be redone within the break.

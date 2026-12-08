# Bulk export of DWC: what we tried, what we learned

Working notes for the one-off export of the whole DWC database to Parquet.
Measurements come from `profile_waves.py` runs on the hospital server. The
reports hold only timings and counts.

## Goal

Copy the DWC waves and numerics to Parquet on our side once, then query them
there. Reading 40,000 patients one by one with `read_waves` at about 40 s each
would take weeks.

## Where the time goes (6.5 h stay, 10 wave labels, 104 MiB of chunks)

| step                                   | before fixes | `perf/waves-fast` (first version) |
|----------------------------------------|-------------:|----------------------------------:|
| connect, login, reflect tables         |        0.2 s |                             0.2 s |
| SQL query and transfer                 |        3.3 s |                             3.3 s |
| decode chunks into samples             |    ~80 s (1) |                            25.7 s |
| build the wide frame (one column/label)|  (included)  |                            46.1 s |
| `read_waves` total                     |       84.8 s |                            76.3 s |

(1) The old per-chunk code took 124 s inside the profiling script.

The database answers in about 3 s; the rest is Python.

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
  Enumerations, alerts and the dask readers still have this older bug.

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

- ❓ **Numerics** (35 s for the 6.5 h stay): SQL or Python? Run the profile
  with `--numerics`.
- ❓ **Do numerics lose values at the window edges** like waves did? See
  `numeric_row_lag` in the profile.
- ❓ **Throughput of the bulk export:** 1 vs 2 workers, 10 vs 60 min slices.
  First sample: all patients, 10 min, 22 patients, 41 MiB in 3 s (15 MiB/s).
- ❓ **What is on the server:** one database or several (one per year?), and
  their date ranges. The configured database is named `...2025` but holds
  2023 data. Run `dwc_inventory.py`.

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

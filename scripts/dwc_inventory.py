"""What is there to export? DWC databases, their time extent and volume.

Run it from a machine that can reach the DWC SQL Server (same config.ini as
dwclib):

    uv run python scripts/dwc_inventory.py
    uv run python scripts/dwc_inventory.py --databases Philips.PatientData2025

For each database on the server whose name matches --like (default
``%PatientData%``) and that this login can open, it reports:

- the first and last TimeStamp of _Export.WaveSample_ and _Export.NumericValue_;
- per month, two one-hour samples (03:00 and 15:00 UTC, on the middle day
  of that month's data): wave chunks, MiB of packed samples, numeric values
  and distinct patients, all counted on the server;
- an estimate of the whole volume, and of the export time at --mib-per-s
  (default 15, the all-patients rate measured by profile_waves --bulk-minutes).

Everything runs server-side as COUNT/SUM/MIN/MAX: no patient id, value or
sample leaves the server. The JSON report holds database names, dates of the
data extent, and counts.
"""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import sqlalchemy as sa

from dwclib.common import db

SAMPLE_HOURS = (3, 15)


def quoted(name: str) -> str:
    return "[" + name.replace("]", "]]") + "]"


def list_databases(conn, like: str) -> list[dict]:
    rows = conn.execute(
        sa.text(
            "SELECT name, state_desc, HAS_DBACCESS(name) AS access "
            "FROM sys.databases WHERE name LIKE :like ORDER BY name"
        ),
        {"like": like},
    ).mappings()
    return [dict(r) for r in rows]


class Tables:
    """SQL fragments for one database's _Export tables, per dialect."""

    def __init__(self, dialect: str, database: str | None):
        mssql = dialect == "mssql"
        prefix = f"{quoted(database)}.[_Export]" if mssql and database else '"_Export"'
        hint = " WITH (NOLOCK)" if mssql else ""
        self.waves = f"{prefix}.{'[WaveSample_]' if mssql else 'WaveSample_'}{hint}"
        self.numerics = (
            f"{prefix}.{'[NumericValue_]' if mssql else 'NumericValue_'}{hint}"
        )
        self.length = "DATALENGTH" if mssql else "LENGTH"


def extent(conn, table: str) -> dict:
    lo, hi = conn.execute(
        sa.text(f"SELECT MIN(TimeStamp), MAX(TimeStamp) FROM {table}")
    ).one()
    return {"first": utc(lo), "last": utc(hi)}


def utc(value) -> pd.Timestamp | None:
    if value is None:
        return None
    ts = pd.Timestamp(value)
    return ts.tz_localize("UTC") if ts.tz is None else ts.tz_convert("UTC")


def naive_utc(ts: pd.Timestamp) -> datetime:
    return ts.tz_convert("UTC").tz_localize(None).to_pydatetime()


def sample_hour(conn, t: Tables, start: pd.Timestamp) -> dict:
    window = {"b": naive_utc(start), "e": naive_utc(start + pd.Timedelta(hours=1))}
    chunks, nbytes, wave_patients = conn.execute(
        sa.text(
            f"SELECT COUNT(*), SUM(CAST({t.length}(WaveSamples) AS BIGINT)), "
            f"COUNT(DISTINCT PatientId) FROM {t.waves} "
            "WHERE TimeStamp >= :b AND TimeStamp < :e AND WaveSamples IS NOT NULL"
        ),
        window,
    ).one()
    values, numeric_patients = conn.execute(
        sa.text(
            f"SELECT COUNT(*), COUNT(DISTINCT PatientId) FROM {t.numerics} "
            "WHERE TimeStamp >= :b AND TimeStamp < :e AND Value IS NOT NULL"
        ),
        window,
    ).one()
    return {
        "wave_chunks": int(chunks),
        "wave_mib": round((nbytes or 0) / 2**20, 1),
        "wave_patients": int(wave_patients),
        "numeric_values": int(values),
        "numeric_patients": int(numeric_patients),
    }


def months(first: pd.Timestamp, last: pd.Timestamp):
    """(month start, first, end) of the data in each month from first to last."""
    month = first.tz_convert("UTC").tz_localize(None).to_period("M")
    end = last.tz_convert("UTC").tz_localize(None).to_period("M")
    while month <= end:
        lo = max(month.start_time.tz_localize("UTC"), first)
        hi = min((month + 1).start_time.tz_localize("UTC"), last)
        yield month.start_time.tz_localize("UTC"), lo, hi
        month += 1


def sample_starts(lo: pd.Timestamp, hi: pd.Timestamp) -> list[pd.Timestamp]:
    """One-hour samples inside [lo, hi): SAMPLE_HOURS on the span's middle day."""
    hour = pd.Timedelta(hours=1)
    day = (lo + (hi - lo) / 2).floor("D")
    starts = [day + h * hour for h in SAMPLE_HOURS]
    starts = [s for s in starts if lo <= s and s + hour <= hi]
    if not starts and hi - lo >= hour:  # less than a day of data: its first hour
        starts = [lo]
    return starts


def survey(conn, t: Tables, mib_per_s: float) -> dict:
    # MIN/MAX should be instant with an index on TimeStamp: if this hangs,
    # interrupt (Ctrl-C) and use --databases on fewer databases.
    print("  first and last timestamps...", flush=True)
    out: dict = {
        "waves": extent(conn, t.waves),
        "numerics": extent(conn, t.numerics),
    }
    first, last = out["waves"]["first"], out["waves"]["last"]
    if first is None or last is None:
        return out
    per_month = []
    total_mib = total_chunks = total_values = 0.0
    for start, lo, hi in months(first, last):
        hours = max((hi - lo) / pd.Timedelta(hours=1), 0)
        samples = [sample_hour(conn, t, h) for h in sample_starts(lo, hi)]
        if not samples:  # under an hour of data: negligible
            continue
        mean = {k: sum(s[k] for s in samples) / len(samples) for k in samples[0]}
        per_month.append(
            {
                "month": start.strftime("%Y-%m"),
                "hours_of_data": round(hours, 1),
                "sampled_hours": samples,
                "est_wave_gib": round(mean["wave_mib"] * hours / 1024, 1),
            }
        )
        print(
            f"  {start:%Y-%m}  per sampled hour: {mean['wave_mib']:8.1f} MiB, "
            f"{mean['wave_patients']:5.1f} patients with waves, "
            f"{mean['numeric_values']:9.0f} numeric values",
            flush=True,
        )
        total_mib += mean["wave_mib"] * hours
        total_chunks += mean["wave_chunks"] * hours
        total_values += mean["numeric_values"] * hours
    out["per_month"] = per_month
    out["estimate"] = {
        "wave_gib": round(total_mib / 1024, 1),
        "wave_chunks": int(total_chunks),
        "numeric_values": int(total_values),
        "export_hours_at_mib_per_s": {
            str(mib_per_s): round(total_mib / mib_per_s / 3600, 1)
        },
    }
    return out


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--uri", help="SQLAlchemy URI (default: dwclib config.ini)")
    ap.add_argument("--like", default="%PatientData%", help="database name pattern")
    ap.add_argument("--databases", nargs="*", help="these databases only")
    ap.add_argument("--mib-per-s", type=float, default=15.0)
    ap.add_argument("--out-dir", type=Path, default=Path("profile_out"))
    args = ap.parse_args()

    engine = sa.create_engine(args.uri or db.get_dwcuri())
    report: dict = {"generated": datetime.now(timezone.utc), "databases": {}}
    with engine.connect() as conn:
        if engine.dialect.name == "mssql":
            report["current_database"] = conn.execute(
                sa.text("SELECT DB_NAME()")
            ).scalar()
            report["server_databases"] = list_databases(conn, args.like)
            names = args.databases or [
                d["name"] for d in report["server_databases"] if d["access"] == 1
            ]
            for d in report["server_databases"]:
                print(f"{d['name']:40s} {d['state_desc']:10s} access={d['access']}")
        else:  # a local copy of the _Export tables, e.g. for testing
            names = [None]
        for name in names:
            print(f"\n{name or '(current database)'}")
            try:
                result = survey(conn, Tables(engine.dialect.name, name), args.mib_per_s)
            except Exception as e:  # noqa: BLE001 - report it, go on with the next
                result = {"error": f"{type(e).__name__}: {e}"[:300]}
                print(f"  {result['error']}")
            report["databases"][name or "(current)"] = result
            for kind in ("waves", "numerics"):
                if kind in result:
                    print(
                        f"  {kind:9s} {result[kind]['first']}  ->  {result[kind]['last']}"
                    )
            if "estimate" in result:
                print(f"  estimate: {result['estimate']}")
    engine.dispose()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    path = args.out_dir / f"inventory_{datetime.now():%Y%m%d_%H%M%S}.json"
    path.write_text(json.dumps(report, indent=2, default=str))
    print(f"\nreport: {path}")


if __name__ == "__main__":
    main()

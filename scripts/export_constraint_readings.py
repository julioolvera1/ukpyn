"""Export real-time constraint meter readings for one GSP/scheme.

The script uses ``ukpn-constraint-breaches-history`` to map a GSP/scheme to
constraint IDs, then fetches matching rows from
``ukpn-constraints-real-time-meter-readings``. The meter readings dataset is a
near-real-time snapshot, so historical ranges only return data if the portal
currently exposes records in that timestamp window.

Example:
    python scripts/export_constraint_readings.py \
        --gsp "RAYLEIGH" \
        --start "2026-05-06T15:00:00Z" \
        --end "2026-05-06T16:00:00Z" \
        --output-dir data/output/constraint_readings
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from typing import Any

from ukpyn.client import UKPNClient

READINGS_DATASET_ID = "ukpn-constraints-real-time-meter-readings"
BREACH_HISTORY_DATASET_ID = "ukpn-constraint-breaches-history"
DEFAULT_OUTPUT_DIR = Path("data/output/constraint_readings")
DEFAULT_COLUMNS = [
    "timestamp",
    "constraint_id",
    "present_amps_value",
    "trim_amps",
    "release_limit_amps",
    "breach_flag",
    "constraint_description",
    "der_name",
    "utilisation_percentage",
]
MAPPING_COLUMNS = [
    "scheme",
    "constraint_id",
    "constraint_description",
    "constraint_voltage_kv",
]


def _load_dotenv_if_available() -> None:
    """Load a local .env file when python-dotenv is installed."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv()


def _quote_odsql_literal(value: str) -> str:
    """Escape a string value for an ODSQL single-quoted literal."""
    return value.replace("'", "''")


def _normalise_datetime(value: str) -> str:
    """Normalise a CLI datetime for ODSQL comparisons."""
    return value.replace("Z", "+00:00")


def _slugify(value: str) -> str:
    """Return a filesystem-friendly identifier."""
    return "".join(char.lower() if char.isalnum() else "_" for char in value).strip("_")


def _normalise_scheme(value: str) -> str:
    """Normalise a scheme/GSP name for the breach-history scheme field."""
    return value.strip().upper()


def _build_scheme_where(
    *,
    scheme: str,
    match: str = "exact",
) -> str:
    """Build an ODSQL where clause for breach-history scheme matching."""
    escaped_scheme = _quote_odsql_literal(_normalise_scheme(scheme))
    if match == "exact":
        return f"scheme = '{escaped_scheme}'"
    if match == "contains":
        return f"scheme LIKE '%{escaped_scheme}%'"
    raise ValueError("match must be 'exact' or 'contains'")


def _build_where(
    *,
    start: str | None = None,
    end: str | None = None,
    constraint_ids: list[str] | None = None,
) -> str:
    """Build an ODSQL where clause for constraint readings."""
    clauses: list[str] = []

    if start:
        clauses.append(f"timestamp >= '{_quote_odsql_literal(_normalise_datetime(start))}'")
    if end:
        clauses.append(f"timestamp <= '{_quote_odsql_literal(_normalise_datetime(end))}'")
    if constraint_ids:
        id_clauses = [
            f"constraint_id = '{_quote_odsql_literal(constraint_id)}'"
            for constraint_id in constraint_ids
        ]
        clauses.append(f"({' OR '.join(id_clauses)})")

    if not clauses:
        raise ValueError("At least one timestamp or constraint_id filter is required.")

    return " AND ".join(clauses)


async def resolve_constraints_for_scheme(
    client: UKPNClient,
    *,
    scheme: str,
    match: str = "exact",
    page_size: int = 100,
) -> list[dict[str, Any]]:
    """Resolve constraint IDs for a scheme/GSP from breach-history records."""
    where = _build_scheme_where(scheme=scheme, match=match)
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    offset = 0

    while True:
        response = await client.get_records(
            BREACH_HISTORY_DATASET_ID,
            select=", ".join(MAPPING_COLUMNS),
            group_by=", ".join(MAPPING_COLUMNS),
            limit=page_size,
            offset=offset,
            where=where,
            order_by="constraint_id",
        )
        batch = [record.fields or {} for record in response.records]

        for row in batch:
            constraint_id = row.get("constraint_id")
            if not constraint_id or constraint_id in seen:
                continue
            seen.add(constraint_id)
            rows.append(row)

        if len(batch) < page_size:
            break
        offset += page_size

    return rows


async def fetch_constraint_readings(
    *,
    scheme: str,
    start: str | None = None,
    end: str | None = None,
    scheme_match: str = "exact",
    constraint_ids: list[str] | None = None,
    page_size: int = 100,
    max_records: int | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch matching constraint readings from the UKPN Open Data API."""
    rows: list[dict[str, Any]] = []
    offset = 0

    async with UKPNClient() as client:
        mapping_rows = await resolve_constraints_for_scheme(
            client,
            scheme=scheme,
            match=scheme_match,
            page_size=page_size,
        )
        resolved_ids = [str(row["constraint_id"]) for row in mapping_rows]
        requested_ids = constraint_ids or resolved_ids
        if not requested_ids:
            raise SystemExit(
                f"No constraints found for scheme/GSP '{scheme}' in "
                f"{BREACH_HISTORY_DATASET_ID}."
            )

        where = _build_where(
            start=start,
            end=end,
            constraint_ids=requested_ids,
        )

        while True:
            remaining = None if max_records is None else max_records - len(rows)
            if remaining is not None and remaining <= 0:
                break

            limit = page_size if remaining is None else min(page_size, remaining)
            response = await client.get_records(
                READINGS_DATASET_ID,
                limit=limit,
                offset=offset,
                where=where,
                order_by="timestamp, constraint_id",
            )
            batch = [record.fields or {} for record in response.records]
            rows.extend(batch)

            if len(batch) < limit:
                break
            offset += limit

    return rows, mapping_rows


def _frame_from_rows(rows: list[dict[str, Any]], columns: list[str]) -> Any:
    """Create a consistently ordered pandas DataFrame."""
    import pandas as pd

    df = pd.DataFrame(rows)
    if df.empty:
        return pd.DataFrame(columns=columns)

    ordered = [column for column in columns if column in df.columns]
    remaining = [column for column in df.columns if column not in ordered]
    return df[ordered + remaining]


def export_rows(
    rows: list[dict[str, Any]],
    *,
    output_dir: Path,
    basename: str,
    mapping_rows: list[dict[str, Any]] | None = None,
) -> tuple[Path, Path]:
    """Write rows to CSV and Parquet, returning both output paths."""
    try:
        import pandas as pd
    except ImportError as err:
        raise SystemExit(
            "This script requires pandas and a Parquet engine such as pyarrow. "
            "Install them with: pip install pandas pyarrow"
        ) from err

    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / f"{basename}.csv"
    parquet_path = output_dir / f"{basename}.parquet"

    df = _frame_from_rows(rows, DEFAULT_COLUMNS)
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    sort_columns = [column for column in ["timestamp", "constraint_id"] if column in df]
    if sort_columns:
        df = df.sort_values(sort_columns)

    df.to_csv(csv_path, index=False)
    try:
        df.to_parquet(parquet_path, index=False)
    except ImportError as err:
        raise SystemExit(
            "Writing Parquet requires pyarrow or fastparquet. "
            "Install one with: pip install pyarrow"
        ) from err

    if mapping_rows is not None:
        mapping_df = _frame_from_rows(mapping_rows, MAPPING_COLUMNS)
        mapping_path = output_dir / f"{basename}_constraint_mapping.csv"
        mapping_df.to_csv(mapping_path, index=False)

    return csv_path, parquet_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Export UKPN real-time constraint meter readings for constraints "
            "mapped to a GSP/scheme in breach-history data."
        )
    )
    parser.add_argument(
        "--gsp",
        "--scheme",
        required=True,
        dest="scheme",
        help="GSP/scheme name from breach history, e.g. 'RAYLEIGH'.",
    )
    parser.add_argument("--start", help="Inclusive timestamp lower bound.")
    parser.add_argument("--end", help="Inclusive timestamp upper bound.")
    parser.add_argument(
        "--scheme-match",
        choices=["exact", "contains"],
        default="exact",
        help="How to match the GSP/scheme against the breach-history scheme field.",
    )
    parser.add_argument(
        "--constraint-id",
        action="append",
        dest="constraint_ids",
        help="Optional constraint_id filter. May be repeated.",
    )
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument(
        "--basename",
        help="Output file basename. Defaults to constraint_readings_<gsp>.",
    )
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--max-records", type=int)
    return parser.parse_args()


async def async_main() -> None:
    _load_dotenv_if_available()
    args = parse_args()
    basename = args.basename or f"constraint_readings_{_slugify(args.scheme)}"

    rows, mapping_rows = await fetch_constraint_readings(
        scheme=args.scheme,
        start=args.start,
        end=args.end,
        scheme_match=args.scheme_match,
        constraint_ids=args.constraint_ids,
        page_size=args.page_size,
        max_records=args.max_records,
    )
    csv_path, parquet_path = export_rows(
        rows,
        output_dir=args.output_dir,
        basename=basename,
        mapping_rows=mapping_rows,
    )

    print(f"Rows exported: {len(rows)}")
    print(f"Constraints mapped: {len(mapping_rows)}")
    print(f"CSV: {csv_path}")
    print(f"Parquet: {parquet_path}")


def main() -> None:
    asyncio.run(async_main())


if __name__ == "__main__":
    main()

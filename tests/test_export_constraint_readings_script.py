"""Tests for the constraint readings export script helpers."""

import pytest
from scripts.export_constraint_readings import (
    DEFAULT_OUTPUT_DIR,
    _build_scheme_where,
    _build_where,
    _quote_odsql_literal,
    _slugify,
)


def test_quote_odsql_literal_escapes_single_quotes() -> None:
    assert _quote_odsql_literal("King's Lynn") == "King''s Lynn"


def test_build_scheme_where_uses_exact_match_by_default() -> None:
    where = _build_scheme_where(scheme="Rayleigh")

    assert where == "scheme = 'RAYLEIGH'"


def test_build_where_supports_timestamp_range_and_constraint_ids() -> None:
    where = _build_where(
        start="2026-05-06T15:00:00Z",
        end="2026-05-06T16:00:00Z",
        constraint_ids=["A", "B"],
    )

    assert "timestamp >= '2026-05-06T15:00:00+00:00'" in where
    assert "timestamp <= '2026-05-06T16:00:00+00:00'" in where
    assert "(constraint_id = 'A' OR constraint_id = 'B')" in where


def test_build_scheme_where_supports_contains_match() -> None:
    where = _build_scheme_where(scheme="Rayleigh", match="contains")

    assert where == "scheme LIKE '%RAYLEIGH%'"


def test_build_scheme_where_rejects_unknown_match_mode() -> None:
    with pytest.raises(ValueError, match="match must be"):
        _build_scheme_where(scheme="Rayleigh", match="prefix")


def test_build_where_requires_at_least_one_filter() -> None:
    with pytest.raises(ValueError, match="At least one"):
        _build_where()


def test_slugify_creates_output_safe_name() -> None:
    assert _slugify("Braintree Local 132/33kV") == "braintree_local_132_33kv"


def test_default_output_dir_is_dedicated_constraint_readings_folder() -> None:
    assert DEFAULT_OUTPUT_DIR.as_posix() == "data/output/constraint_readings"

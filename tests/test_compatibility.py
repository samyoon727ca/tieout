"""Clean-room examples in the style of compiled dbt and analytical SQL."""
from pathlib import Path

import pytest
from test_reconcile import dump_artifact

from tieout.core.snapshot import connect

CATALOG = """
CREATE OR REPLACE TABLE orders (id INTEGER, plan_id INTEGER, fulfillment_region VARCHAR, seats INTEGER);
INSERT INTO orders VALUES (1, 10, 'Central', 3), (2, 20, 'Central', 2), (3, NULL, 'Coastal', NULL);
CREATE TABLE dim_plans (plan_id INTEGER, region VARCHAR, active BOOLEAN);
INSERT INTO dim_plans VALUES (10, 'East', TRUE), (10, 'West', FALSE), (20, NULL, TRUE);
"""


@pytest.mark.parametrize("fixture, expected", [
    ("active_plans", [("East", 3), (None, 2)]),
    ("fulfilled_units", [("Central", 2), ("Coastal", 0)]),
    ("group_threshold", "old:4:1 TRAILING_SQL\n"),
    ("unit_bands", "old:1:8 GRAMMAR\n"),
])
def test_compatibility(case, fixture, expected):
    case.execute(CATALOG)
    sql = (Path(__file__).with_name("sql") / (fixture + ".sql")).read_text()
    case.queries(sql, sql)
    if isinstance(expected, str):
        assert case.reject(6) == expected
    else:
        with connect(str(case.db), read_only=True) as db:
            assert db.execute(f"SELECT * FROM ({sql}) ORDER BY region NULLS LAST").fetchall() == expected
        run = case.cli(out=case.out)
        assert run.returncode == 0 and run.stderr == "" and case.out.exists()
        assert run.stdout.startswith("Phase 1 summary: identical\nCheck A: passed\n")
        assert "Changed facts 0\n" in run.stdout and "Check B: passed\nCheck C: passed\n" in run.stdout
        assert dump_artifact(case.out)["fact_delta"] == []

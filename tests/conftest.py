import argparse
import subprocess
import sys
from pathlib import Path

import pytest
from hypothesis import settings

from tieout.core.snapshot import connect

settings.register_profile("tieout", max_examples=100, derandomize=True, database=None, deadline=None)
settings.load_profile("tieout")

SIMPLE = "select region, sum(amount) as revenue from orders group by region"


class Case:
    def __init__(self, root: Path):
        self.root = root
        self.db, self.out = root / "snap.duckdb", root / "review.duckdb"
        self.old, self.new = root / "old.sql", root / "new.sql"
        self.queries(SIMPLE, SIMPLE)
        self.execute("""
            create table orders(id integer, customer integer, region varchar, amount decimal(12,2),
                                quantity integer, bad double, placed date, "distinct" varchar, "null" int,
                                "true" boolean, "select" int, "drop" int);
            insert into orders(id, customer, region, amount, quantity, bad) values
                (10, 1, 'a', 12.30, 1, 'NaN'), (20, 2, NULL, NULL, 2, 'Infinity');
            create table addresses(customer integer, label varchar, updated timestamp,
                                   priority integer, price decimal(9,2));
            insert into addresses values (1, 'E', NULL, 1, 4.00), (1, 'W', NULL, 2, 5.00);
        """)

    def execute(self, sql):
        with connect(str(self.db)) as db:
            db.execute(sql)

    def queries(self, old, new):
        self.old.write_bytes(old.encode())
        self.new.write_bytes(new.encode())

    def args(self, *files):
        return argparse.Namespace(sql=(str(self.old), str(self.new)), db=str(self.db),
                                  out=str(self.out), parquet=files, fact="orders.id",
                                  by="region", measure="revenue")

    def cli(self, *extra, fact="orders.id", db="snap.duckdb", out=None, raw=False, timeout=120):
        flags = ["--out", out] if out is not None else []
        return subprocess.run(
            [str(Path(sys.executable).with_name("tieout")), "old.sql", "new.sql", "--db", db, "--fact", fact,
             "--by", "region", "--measure", "revenue", *flags, *extra],
            cwd=self.root, capture_output=True, text=not raw, timeout=timeout, check=False,
        )

    def show(self, fact_id, review="review.duckdb", raw=False):
        return subprocess.run(
            [str(Path(sys.executable).with_name("tieout")), "show", str(review), "--fact", str(fact_id)],
            cwd=self.root, capture_output=True, text=not raw, timeout=30, check=False,
        )

    def show_cohort(self, cohort, review="review.duckdb", raw=False):
        return subprocess.run(
            [str(Path(sys.executable).with_name("tieout")), "show", str(review), "--cohort", str(cohort)],
            cwd=self.root, capture_output=True, text=not raw, timeout=30, check=False,
        )

    def show_args(self, *args, raw=False):
        return subprocess.run(
            [str(Path(sys.executable).with_name("tieout")), "show", *map(str, args)],
            cwd=self.root, capture_output=True, text=not raw, timeout=30, check=False,
        )

    def reject(self, status, *extra, **kwargs):
        run = self.cli(*extra, out="review.duckdb", **kwargs)
        assert run.returncode == status, (run.stdout, run.stderr)
        assert run.stdout == "" and run.stderr and "Traceback" not in run.stderr
        assert not self.out.exists()
        return run.stderr


@pytest.fixture
def case(tmp_path):
    return Case(tmp_path)

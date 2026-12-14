import argparse
import re
import sys

import duckdb

from .core.frontend import INTEGER, Query
from .core.snapshot import NAME, VERSIONS, Fence, snapshot


def main() -> int:
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("sql", nargs=2)
    for flag in ("db", "fact", "measure", "by", "out", "unit"):
        parser.add_argument("--"+flag, required=flag not in ("out", "unit"))
    parser.add_argument("--evidence-budget", type=int, default=5_000_000)
    parser.add_argument("--parquet", action="append", default=[])
    args = parser.parse_args()
    try:
        if not re.fullmatch(rf"{NAME}\.{NAME}", args.fact) or args.evidence_budget < 0 or not args.measure or args.by.lower() == args.measure.lower():
            raise ValueError("CONTRACT")
        with snapshot(args) as snap:
            old, new = (Query(p.read_bytes().decode(), side, snap, args) for p, side in zip(snap.paths, ("old", "new"), strict=True))
            name, key = args.fact.lower().split(".")
            fact = snap.tables[name]
            if fact.columns.get(key) not in INTEGER or old.family != new.family:
                raise ValueError("CONTRACT")
            if snap.db.execute(f'SELECT 1 FROM {fact.sql} GROUP BY "{key}" HAVING "{key}" IS NULL OR count(*)>1 LIMIT 1').fetchall():
                raise ValueError("FACT_KEY")
            fingerprints = {n: snap.tables[n].fingerprint(snap.db) for n in sorted(old.relations | new.relations)}
        print("Validation only", VERSIONS, fingerprints)
        return 4
    except Fence as error:
        print(error, file=sys.stderr)
        return 6
    except (ValueError, OSError, duckdb.Error) as error:
        print(error if type(error) is ValueError else "INPUT", file=sys.stderr)
        return 2

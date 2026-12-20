import argparse
import re
import sys

import duckdb

from .core.frontend import INTEGER, Query
from .core.phase1 import Phase1Error, Phase1Summary, format_summary, run_phase1
from .core.preflight import audit, prepare
from .core.replay import ReplayError, run_phase2
from .core.snapshot import NAME, VERSIONS, Fence, snapshot


def main() -> int:
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("sql", nargs=2)
    for flag in ("db", "fact", "measure", "by", "out", "unit"):
        parser.add_argument("--"+flag, required=flag not in ("out", "unit"))
    parser.add_argument("--evidence-budget", type=int, default=5_000_000)
    parser.add_argument("--threads", type=int)
    parser.add_argument("--parquet", action="append", default=[])
    args = parser.parse_args()
    try:
        if not re.fullmatch(rf"{NAME}\.{NAME}", args.fact) or args.evidence_budget < 0 or not args.measure or args.by.lower() == args.measure.lower():
            raise ValueError("CONTRACT")
        with snapshot(args) as snap:
            if args.threads is not None:
                snap.db.execute("SET threads = ?", [args.threads])
            old, new = (Query(p.read_bytes().decode(), side, snap, args) for p, side in zip(snap.paths, ("old", "new"), strict=True))
            name, key = args.fact.lower().split(".")
            fact = snap.tables[name]
            if fact.columns.get(key) not in INTEGER or old.family != new.family:
                raise ValueError("CONTRACT")
            if snap.db.execute(f'SELECT 1 FROM {fact.sql} GROUP BY "{key}" HAVING "{key}" IS NULL OR count(*)>1 LIMIT 1').fetchall():
                raise ValueError("FACT_KEY")
            fingerprints = {n: snap.tables[n].fingerprint(snap.db) for n in sorted(old.relations | new.relations)}
            try:
                left, right = prepare(old), prepare(new)
                ties = audit(old, left) + audit(new, right)
            except duckdb.Error:
                print("PREFLIGHT_EXECUTION", file=sys.stderr)
                return 4
            summary: Phase1Summary | None = None
            failure = None
            if not any(t.harmful and t.affected for t in ties):
                summary = run_phase1(old, left, new, right)
                try:
                    run_phase2(old, left, new, right, summary, args.evidence_budget)
                except ReplayError as error:
                    failure = error
        for tie in ties:
            if tie.harmful:
                print(tie.diagnostic())
        if summary is None:
            return 3
        for tie in ties:
            if not tie.harmful:
                print(tie.diagnostic())
        print(format_summary(summary, args.unit or ""))
        print("Metadata", VERSIONS, fingerprints)
        if failure:
            print(failure)
            return failure.exit_code
        print("Check B: passed\nCheck C: passed")
        return 4
    except Phase1Error as error:
        print(error, file=sys.stderr)
        return 4
    except (ValueError, OSError, duckdb.Error) as error:
        print(error if type(error) in (ValueError, Fence) else "INPUT", file=sys.stderr)
        return 6 if isinstance(error, Fence) else 2

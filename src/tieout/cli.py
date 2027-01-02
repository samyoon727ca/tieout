import argparse
import re
import sys

import duckdb

from .core import reconcile as rec
from .core.frontend import INTEGER, parse_queries, tokenize_sql
from .core.phase1 import Phase1Error, Phase1Summary, format_summary, run_phase1
from .core.preflight import audit, prepare
from .core.replay import ReplayError, bind_query, run_phase2
from .core.snapshot import NAME, VERSIONS, Fence, fold_ascii, local, snapshot
from .example import refactor


def main() -> int:
    parser = argparse.ArgumentParser(
        allow_abbrev=False, epilog="Also available: tieout show REVIEW (--fact ID | --cohort NAME) and tieout example refactor DIR."
    )
    parser.add_argument("sql", nargs=2)
    for flag in ("db", "fact", "measure", "by", "out", "unit"):
        parser.add_argument("--"+flag, required=flag not in ("out", "unit"))
    parser.add_argument("--evidence-budget", type=int, default=5_000_000)
    parser.add_argument("--threads", type=int)
    parser.add_argument("--parquet", action="append", default=[])
    try:
        if sys.argv[1:2] == ["example"]:
            example = argparse.ArgumentParser(prog="tieout example", allow_abbrev=False)
            example.add_argument("name", choices=["refactor"])
            example.add_argument("directory", metavar="DIR")
            refactor(example.parse_args(sys.argv[2:]).directory)
            return 0
        if sys.argv[1:2] == ["show"]:
            show = argparse.ArgumentParser(prog="tieout show", allow_abbrev=False, epilog="To compare a SQL file named show, use ./show.")
            show.add_argument("review")
            selector = show.add_mutually_exclusive_group(required=True)
            selector.add_argument("--fact", metavar="ID", help="inspect stored evidence for one changed fact")
            selector.add_argument("--cohort", metavar="NAME", help="list changed fact IDs in a numbered cohort")
            args = show.parse_args(sys.argv[2:])
            print(rec.show_fact(args.review, args.fact) if args.fact is not None else rec.show_cohort(args.review, args.cohort))
            return 0
        args = parser.parse_args()
        old_path, new_path = (local(s) for s in args.sql)
        tokenize_sql(old_path.read_bytes().decode(), "old")
        tokenize_sql(new_path.read_bytes().decode(), "new")
        if not re.fullmatch(rf"{NAME}\.{NAME}", args.fact) or args.evidence_budget < 0 or not args.measure or fold_ascii(args.by) == fold_ascii(args.measure):
            raise ValueError("CONTRACT")
        with snapshot(args) as snap:
            if args.threads is not None:
                snap.db.execute("SET threads = ?", [args.threads])
            old_sql, new_sql = (p.read_bytes().decode() for p in snap.paths)
            old, new = parse_queries(old_sql, new_sql, snap, args)
            name, key = fold_ascii(args.fact).split(".")
            fact = snap.tables[name]
            if fact.columns.get(key) not in INTEGER or old.family != new.family:
                raise ValueError("CONTRACT")
            if snap.db.execute(f'SELECT 1 FROM {fact.sql} GROUP BY "{key}" HAVING "{key}" IS NULL OR count(*)>1 LIMIT 1').fetchall():
                raise ValueError("FACT_KEY")
            fingerprints = {n: snap.tables[n].fingerprint(snap.db) for n in sorted(old.relations | new.relations)}
            bindings = bind_query(old), bind_query(new)
            try:
                left, right = prepare(old), prepare(new)
                ties = audit(old, left) + audit(new, right)
            except duckdb.Error:
                print("PREFLIGHT_EXECUTION", file=sys.stderr)
                return 4
            summary: Phase1Summary | None = None
            failure = None
            result = None
            if not any(t.harmful and t.affected for t in ties):
                summary = run_phase1(old, left, new, right)
                try:
                    evidence = run_phase2(old, left, new, right, summary, args.evidence_budget)
                    result = rec.reconcile(summary, evidence, args.unit or "", queries=bindings, limit=args.evidence_budget, snap=snap)
                except ReplayError as error:
                    failure = error
        if result is not None and summary is not None and args.out is not None:
            rec.write_artifact(local(args.out, True), old, new, summary, result, ties, fingerprints, args)
        for tie in ties:
            if tie.harmful:
                print(tie.diagnostic())
        if summary is None:
            return 3
        for tie in ties:
            if not tie.harmful:
                print(tie.diagnostic())
        print(format_summary(summary, args.unit or ""))
        if result is not None:
            print(rec.format_reconciliation(summary, result, args.unit or ""))
        tieout_version, duckdb_version, sqlglot_version = VERSIONS
        print(f"Metadata Tieout {tieout_version} DuckDB {duckdb_version} sqlglot {sqlglot_version}")
        for name, (rows, digest) in fingerprints.items():
            print(f"Relation {name} rows={rows} fingerprint={digest}")
        if failure:
            print(failure)
            return failure.exit_code
        return 0 if summary.identical else 1
    except (Phase1Error, rec.ReconcileError) as error:
        print(error, file=sys.stderr)
        return 4
    except (ValueError, OSError, duckdb.Error) as error:
        print(error if type(error) in (ValueError, Fence) else "INPUT", file=sys.stderr)
        return 6 if isinstance(error, Fence) else 2

"""Compare installed reports and ordered review contents against the fixture oracle."""
from collections import Counter

from hypothesis import example, given, settings
from test_generated_phase1 import load_pair, render_sql
from test_reconcile import dump_artifact
from tie_fixtures import (
    Candidate,
    PairFixture,
    QuerySpec,
    eval_ledger,
    eval_side,
    pair_fixtures,
)


def test_generated_conservation_and_determinism(case):
    seen = Counter()
    addr = QuerySpec("amount", "addr", "none", False, False, False)

    @example(PairFixture([(1, None, None, 123, 0, True)], [Candidate(1, x, 1, 0, True) for x in ("E", "W")],
                         [], "sum", addr, addr))
    @given(pair_fixtures())
    @settings(max_examples=200)
    def check(pair):
        load_pair(case, pair)
        case.queries(render_sql(pair.old), render_sql(pair.new))
        scale = 2 if pair.family == "sum" and any(s.measure != "qty" for s in (pair.old, pair.new)) else 0
        old, new = (eval_side(pair, s, scale) for s in (pair.old, pair.new))
        runs = []
        for threads in ("1", "4"):
            case.out.unlink(missing_ok=True)
            r = case.cli("--threads", threads, out=case.out, raw=True)
            runs.append((r.returncode, r.stdout, r.stderr, dump_artifact(case.out) if case.out.exists() else None))
        assert runs[0] == runs[1]
        status, report, err, tables = runs[0]
        seen[status] += 1
        if old is None or new is None:
            assert status in (3, 6) and tables is None
            if status == 3:
                assert b"Active harmful tie" in report and not err
            return
        _, same, changed, structural, gross, _, _, total = eval_ledger(*old, *new)
        assert status == int(not same) and not err and b"Unexplained 0" in report
        facts, cohorts = tables["fact_delta"], tables["cohort"]
        assert [f[0] for f in facts] == [e[0] for e in tables["evidence"]] == sorted(changed)
        assert {f[0] for f in facts if f[3]} == structural
        assert {f[0]: int(f[2]) for f in facts} == gross
        order = [(-int(c[1]), c[4]) for c in cohorts]
        assert order == sorted(order)
        assert {f[1] for f in facts} == {c[0] for c in cohorts}
        for cid, amount, count, *_ in cohorts:
            members = [f[0] for f in facts if f[1] == cid]
            assert count == len(members) and int(amount) == sum(gross[f] for f in members)
        assert sum(int(c[1]) for c in cohorts) == total and sum(c[2] for c in cohorts) == len(changed)

    check()
    assert seen[0] + seen[1] >= 100 and min(seen[0], seen[1], seen[3]) > 0

"""Compare installed reports and ordered review contents against the fixture oracle."""
from collections import Counter

import tie_fixtures as fixtures
from hypothesis import example, given, settings
from test_generated_phase1 import load_pair, render_sql
from test_reconcile import compare_threads


def test_generated_conservation_and_determinism(case):
    seen, addr = Counter(), fixtures.QuerySpec("amount", "addr", "none", False, False, False)
    @example(fixtures.PairFixture([(1, None, None, 123, 0, True)], [fixtures.Candidate(1, x, 1, 0, True) for x in ("E", "W")], [], "sum", addr, addr))
    @given(fixtures.pair_fixtures())
    @settings(max_examples=200)
    def check(pair):
        load_pair(case, pair)
        case.queries(render_sql(pair.old), render_sql(pair.new))
        scale = 2 if pair.family == "sum" and any(s.measure != "qty" for s in (pair.old, pair.new)) else 0
        old, new = (fixtures.eval_side(pair, s, scale) for s in (pair.old, pair.new))
        status, report, err, tables = compare_threads(case)
        seen[status] += 1
        if old is None or new is None:
            assert status in (3, 6) and tables is None
            if status == 3:
                assert b"Active harmful tie" in report and not err and b"Phase 1 summary" not in report
            else:
                assert not report and err.endswith(b" MANY_VALUED_LOOKUP\n")
            return
        _, same, changed, structural, gross, _, _, total = fixtures.eval_ledger(*old, *new)
        assert status == int(not same) and not err and b"Unexplained 0" in report
        facts, cohorts = tables["fact_delta"], tables["cohort"]
        assert [f[0] for f in facts] == [e[0] for e in tables["evidence"]] == sorted(changed)
        assert {f[0] for f in facts if f[3]} == structural and {f[0]: int(f[2]) for f in facts} == gross
        assert (order := [(-int(c[1]), c[4]) for c in cohorts]) == sorted(order) and {f[1] for f in facts} == {c[0] for c in cohorts}
        for cid, amount, count, *_ in cohorts:
            assert count == len(members := [f[0] for f in facts if f[1] == cid]) and int(amount) == sum(gross[f] for f in members)
        assert sum(int(c[1]) for c in cohorts) == total and sum(c[2] for c in cohorts) == len(changed)
    check()
    assert seen[0] + seen[1] >= 100 and min(seen[0], seen[1], seen[3]) > 0

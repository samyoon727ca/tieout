"""Compare installed reports, review contents, and fact inspection against the fixture oracle."""
import re
from collections import Counter

import tie_fixtures as fixtures
from hypothesis import example, given, settings
from hypothesis import strategies as st
from test_generated_phase1 import load_pair, render_sql
from test_reconcile import compare_threads

from tieout.core.snapshot import connect


def _assert_shown_witnesses(stdout, pair, fact_id, layout):
    def identity(table, row):
        if layout == "duckdb" or (layout == "parquet_dim" and table == "orders"):
            return repr((table, row))
        return repr((f"pq_{table}", f"{table}.parquet", row))

    header, old_label, old, new_label, new = re.split(r"\nSide (old|new):\n", stdout.decode())
    assert header.startswith(f"Fact {fact_id}:") and (old_label, new_label) == ("old", "new")
    customer, gate, *_ = pair.facts[fact_id]
    # Exports preserve fixture order. Lookups retain all matching rows, including
    # filtered rows and losing competitors, even if a side drops the root fact.
    candidates = [identity("candidates", i) for i, row in enumerate(pair.candidates)
                  if customer is not None and row.customer == customer]
    gates = [identity("gates", i) for i, row in enumerate(pair.gates)
             if gate is not None and row[0] == gate]
    for shown, spec in ((old, pair.old), (new, pair.new)):
        expected = Counter([identity("orders", fact_id), *candidates])
        if spec.gate_mode != "none":
            expected.update(gates)
        assert Counter(re.findall(r"physical_identity=(\([^\n)]*\))", shown)) == expected


def _compare_oracle_reconciliation(case, pair, old, new, *flags, layout="duckdb", **kwargs):
    ledger = fixtures.eval_ledger(*old, *new) if old is not None and new is not None else None
    fact_id = min(ledger[2], default=None) if ledger is not None else None
    status, report, err, tables, inspection = compare_threads(case, *flags, show_fact=fact_id, **kwargs)
    if ledger is None:
        assert status in (3, 6) and tables is None
        if status == 3:
            assert b"Active harmful tie" in report and not err and b"Phase 1 summary" not in report
        else:
            assert not report and err.endswith(b" MANY_VALUED_LOOKUP\n")
        return status, report
    _, same, changed, structural, gross, _, _, total = ledger
    assert status == int(not same) and not err and b"Unexplained 0" in report
    facts, cohorts = tables["fact_delta"], tables["cohort"]
    assert [f[0] for f in facts] == [e[0] for e in tables["evidence"]] == sorted(changed)
    assert {f[0] for f in facts if f[3]} == structural and {f[0]: int(f[2]) for f in facts} == gross
    assert (order := [(-int(c[1]), c[4]) for c in cohorts]) == sorted(order) and {f[1] for f in facts} == {c[0] for c in cohorts}
    for cid, amount, count, *_ in cohorts:
        assert count == len(members := [f[0] for f in facts if f[1] == cid]) and int(amount) == sum(gross[f] for f in members)
    assert sum(int(c[1]) for c in cohorts) == total and sum(c[2] for c in cohorts) == len(changed)
    if fact_id is not None:
        show_status, show_out, show_err = inspection
        assert show_status == 0 and not show_err, (show_out, show_err)
        _assert_shown_witnesses(show_out, pair, fact_id, layout)
    return status, report


def test_generated_conservation_and_determinism(case):
    seen, addr = Counter(), fixtures.QuerySpec("amount", "addr", "none", False, False, False)
    @example(fixtures.PairFixture([(1, None, None, 123, 0, True)], [fixtures.Candidate(1, x, 1, 0, True) for x in ("E", "W")], [], "sum", addr, addr))
    @given(fixtures.pair_fixtures())
    @settings(max_examples=200, deadline=None, database=None, derandomize=True)
    def check(pair):
        load_pair(case, pair)
        case.queries(render_sql(pair.old), render_sql(pair.new))
        scale = 2 if pair.family == "sum" and any(s.measure != "qty" for s in (pair.old, pair.new)) else 0
        old, new = (fixtures.eval_side(pair, s, scale) for s in (pair.old, pair.new))
        status, _ = _compare_oracle_reconciliation(case, pair, old, new)
        seen[status] += 1
    check()
    assert seen[0] + seen[1] >= 100 and min(seen[0], seen[1], seen[3]) > 0


def test_generated_parquet_conservation_and_show(case):
    seen, addr = Counter(), fixtures.QuerySpec("amount", "addr", "none", False, False, False)
    tie_pair = fixtures.PairFixture(
        [(1, None, None, 123, 0, True)],
        [fixtures.Candidate(1, x, 1, 0, True) for x in ("E", "W")],
        [],
        "sum",
        addr,
        addr,
    )

    @example(tie_pair, "parquet_both")
    @given(fixtures.pair_fixtures(), st.sampled_from(["parquet_dim", "parquet_both"]))
    @settings(max_examples=200, deadline=None, database=None, derandomize=True)
    def check(pair, layout):
        load_pair(case, pair)
        export = ["candidates", "gates"] if layout == "parquet_dim" else ["orders", "candidates", "gates"]
        flags = []
        with connect(str(case.db), read_only=True) as db:
            for name in export:
                path = case.root / f"{name}.parquet"
                db.sql(f"SELECT * FROM {name} ORDER BY rowid").write_parquet(str(path))
                flags.extend(["--parquet", f"pq_{name}={path}"])

        def rewrite(sql):
            sql = sql.replace("from candidates ", "from pq_candidates ").replace("from gates ", "from pq_gates ")
            if layout == "parquet_both":
                sql = sql.replace("from orders ", "from pq_orders ")
            return sql

        case.queries(rewrite(render_sql(pair.old)), rewrite(render_sql(pair.new)))
        fact = "pq_orders.id" if layout == "parquet_both" else "orders.id"
        scale = 2 if pair.family == "sum" and any(s.measure != "qty" for s in (pair.old, pair.new)) else 0
        old, new = (fixtures.eval_side(pair, s, scale) for s in (pair.old, pair.new))
        status, report = _compare_oracle_reconciliation(case, pair, old, new, *flags, fact=fact, layout=layout)
        seen[status] += 1
        seen[layout, status] += 1
        if status == 3:
            assert b"('pq_candidates', 'candidates.parquet'," in report

    check()
    assert seen[0] + seen[1] >= 100 and min(seen[0], seen[1], seen[3]) > 0
    assert min(seen["parquet_dim", 1], seen["parquet_both", 1]) > 0

"""Independent Hypothesis verification of Phase 1 states, outputs, ledger, and thread stability."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from conftest import Case
from hypothesis import given, settings
from tie_fixtures import eval_ledger, eval_side, pair_fixtures

from tieout.core.frontend import Query
from tieout.core.phase1 import format_summary, run_phase1
from tieout.core.preflight import audit, prepare
from tieout.core.snapshot import Fence, connect, snapshot


def load_pair(case, pair):
    with connect(str(case.db)) as db:
        db.execute("""
            create or replace table orders(id int, customer int, gate int, region varchar, amount decimal(12,2), qty int, eligible boolean);
            create or replace table candidates(customer int, label varchar, priority int, price decimal(9,2), eligible boolean);
            create or replace table gates(k int, eligible boolean, flag int, label varchar);
        """)
        db.executemany("insert into orders values (?, ?, ?, ?, ?, ?, ?)", [
            (i, c, g, r, Decimal(a).scaleb(-2) if a is not None else None, q, e) for i, (c, g, r, a, q, e) in enumerate(pair.facts)
        ])
        if pair.candidates:
            db.executemany("insert into candidates values (?, ?, ?, ?, ?)", [
                (c.customer, c.label, c.priority, Decimal(c.price).scaleb(-2) if c.price is not None else None, c.eligible) for c in pair.candidates
            ])
        if pair.gates:
            db.executemany("insert into gates values (?, ?, ?, ?)", pair.gates)


def render_sql(spec):
    alias, order = ("shipping", "desc nulls first") if spec.descending else ("a", "asc")
    group = {"fact": "o.region", "addr": f"{alias}.place", "gate": "g.label"}[spec.group_src]
    expr = {"amount": "sum(o.amount)", "qty": "sum(o.qty)", "price": f"sum({alias}.price)", "product": f"sum(o.qty * {alias}.price)",
            "count_star": "count(*)", "count_amount": "count(o.amount)", "count_label": f"count({alias}.place)"}[spec.measure]
    proj = f"{expr} as revenue, {group} as region" if spec.swap_order else f"{group} as region, {expr} as revenue"
    ctes = [(f"addr as (select customer as k, label as place, price from candidates where eligible=true "
             f"qualify row_number() over(partition by customer order by priority {order}) = 1)")]
    joins, preds = [f"left join addr {alias} on o.customer={alias}.k"], ["o.eligible=true"] if spec.filter_eligible else []
    if spec.gate_mode != "none":
        qualify = "qualify row_number() over(partition by k order by flag) = 1" if spec.gate_mode == "deduped" else ""
        ctes.append(f"gate_input as (select * from gates where eligible=true {qualify})")
        joins.insert(0, f"{'left' if spec.gate_mode == 'left' else 'inner'} join gate_input g on o.gate=g.k")
        if spec.gate_mode in ("inner", "left"):
            preds.append("g.flag is null")
    where = f"where {' and '.join(preds)}" if preds else ""
    return f"with {', '.join(ctes)} select {proj} from orders o {' '.join(joins)} {where} group by {group}"


def run_deterministic(case, pair):
    scale = 0 if pair.family == "count" else (2 if any(s.measure != "qty" for s in (pair.old, pair.new)) else 0)
    exp_old, exp_new = eval_side(pair, pair.old, scale), eval_side(pair, pair.new, scale)
    load_pair(case, pair)
    old_sql, new_sql = render_sql(pair.old), render_sql(pair.new)
    case.queries(old_sql, new_sql)
    with snapshot(case.args()) as snap:
        snap.db.execute("SET threads=1")
        old_q, new_q = Query(old_sql, "old", snap, case.args()), Query(new_sql, "new", snap, case.args())
        try:
            left, right = prepare(old_q), prepare(new_q)
        except Fence:
            assert exp_old is None or exp_new is None
            return None
        if any(t.harmful and t.affected for t in audit(old_q, left) + audit(new_q, right)):
            assert exp_old is None or exp_new is None
            return None
        assert exp_old is not None and exp_new is not None
        summary = run_phase1(old_q, left, new_q, right)
        snap.db.execute("SET threads=4")
        other = run_phase1(old_q, left, new_q, right)
        assert other == summary and format_summary(other, "$") == format_summary(summary, "$")
    return summary, exp_old, exp_new


def _run_property(verify):
    seen: Counter[str] = Counter()
    with TemporaryDirectory() as root:
        case = Case(Path(root))

        from hypothesis import example
        from tie_fixtures import PairFixture, QuerySpec
        groups = QuerySpec("amount", "gate", "inner", False, False, False)

        @example(PairFixture([(1, 1, None, 100, 1, True)], [], [(1, True, None, "East"), (1, True, None, "West")],
                             "sum", groups, groups._replace(group_src="fact")))
        @given(pair_fixtures())
        @settings(max_examples=200)
        def check(pair):
            if (result := run_deterministic(case, pair)) is not None:
                verify(pair, *result, seen)

        check()
    return seen


def test_generated_phase1_states_and_outputs():
    def verify(pair, summary, exp_old, exp_new, seen):
        old_out, old_c = exp_old
        new_out, new_c = exp_new
        assert (summary.old_outputs, summary.new_outputs, summary.old_contributions, summary.new_contributions) == (old_out, new_out, old_c, new_c)
        assert all(type(fid) is int for fid, _ in summary.old_contributions | summary.new_contributions)
        seen["checked"] += 1
        seen[pair.family] += 1
        seen["product"] += int("product" in (pair.old.measure, pair.new.measure))
        seen["null_group"] += int(None in old_out or None in new_out)
        seen["mixed_scale"] += int(pair.family == "sum" and "qty" in (pair.old.measure, pair.new.measure) and summary.scale == 2)

    seen = _run_property(verify)
    assert seen["checked"] >= 100 and seen["sum"] > 0 and seen["count"] > 0 and seen["product"] > 0 and seen["null_group"] > 0 and seen["mixed_scale"] > 0


def test_generated_phase1_ledger_and_threads():
    def verify(_pair, summary, exp_old, exp_new, seen):
        expected = eval_ledger(*exp_old, *exp_new)
        actual = (summary.outputs_equal, summary.identical, summary.changed_facts, summary.structural_only_facts,
                  summary.fact_gross, summary.group_deltas, summary.net, summary.gross)
        assert actual == expected
        seen["checked"] += 1
        seen["identical" if summary.identical else "changed"] += 1
        seen["structural_only"] += int(bool(summary.structural_only_facts))
        seen["nonzero_gross"] += int(summary.gross > 0)
        seen["multi_group"] += int(any(len(c) > len({f for f, _ in c}) for c in (summary.old_contributions, summary.new_contributions)))

    seen = _run_property(verify)
    assert seen["checked"] >= 100 and seen["changed"] > 0 and seen["structural_only"] > 0 and seen["nonzero_gross"] > 0 and seen["multi_group"] > 0

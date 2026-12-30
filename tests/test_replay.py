"""Checked Phase 2 using real snapshots and the installed CLI."""
import os
import sys
from argparse import Namespace
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import replace
from decimal import Decimal
from time import perf_counter

import pytest
from conftest import SIMPLE

from tieout import cli as command
from tieout.core import reconcile as core
from tieout.core.frontend import Column, Query
from tieout.core.phase1 import format_summary, run_phase1
from tieout.core.preflight import Lookup, audit, prepare
from tieout.core.replay import (
    Base,
    Evidence,
    QueryBinding,
    ReplayError,
    bind_query,
    check_b,
    check_c,
    run_phase2,
)
from tieout.core.snapshot import Table, connect, snapshot
from tieout.example import refactor

PASSED = b"Check B: passed\nCheck C: passed\n"
OVERFLOW = "Evidence incomplete — budget exceeded\n".encode()
JOIN = ("select o.region, sum(o.amount) as revenue from orders o "
        "left join addresses a on o.customer=a.customer {} group by o.region")


@contextmanager
def reconstructed(case, old, new, *files, fact=None):
    case.queries(old, new)
    args = case.args(*files)
    args.out = None
    if fact is not None:
        args.fact = fact
    with snapshot(args) as snap:
        a, b = Query(old, "old", snap, args), Query(new, "new", snap, args)
        left, right = prepare(a), prepare(b)
        assert not any(t.harmful and t.affected for t in audit(a, left) + audit(b, right))
        summary = run_phase1(a, left, b, right)
        yield summary, run_phase2(a, left, b, right, summary)


def reconstruct(case, old, new, *files):
    with reconstructed(case, old, new, *files) as result:
        return result


def cli(case, summary, limit=None, overflow=False, extra=(), timeout=120):
    flags = [] if limit is None else ["--evidence-budget", str(limit)]
    run = case.cli(*flags, *extra, out="review.duckdb" if overflow else None, raw=True, timeout=timeout)
    expected = 5 if overflow else (0 if summary.identical else 1)
    assert run.returncode == expected and not run.stderr and not case.out.exists(), (run.stdout, run.stderr)
    assert (format_summary(summary) + "\n").encode() in run.stdout
    if overflow:
        assert run.stdout.endswith(OVERFLOW) and b"Unexplained" not in run.stdout and b"cohort" not in run.stdout.lower()
        return run.stdout.removesuffix(OVERFLOW)
    assert PASSED in run.stdout and b"Unexplained 0" in run.stdout
    return run.stdout.split(b"Unexplained ")[0] + b"Metadata " + run.stdout.split(b"Metadata ")[1]


def test_v03_cancelled_loss_and_duplication(case):
    case.execute("""
        update orders set region='North', amount=12.30, placed=if(id=10, date '2026-01-01', null);
        insert into orders(id, region, customer, amount, placed) values (30,'South',3,7,'2026-02-01');
        insert into addresses(customer) values (3), (99)
    """)
    new = JOIN.format("where o.placed >= '2026-01-01'")
    s, e = reconstruct(case, SIMPLE, new)
    cli(case, s)
    assert s.outputs_equal and (s.net, s.gross) == (0, 2460)
    assert {k: len(v) for k, v in e.bases.items()} == {"orders": 2, "addresses": 2}
    assert e.old.stage_counts == [2] and e.new.stage_counts == [2, 3, 2]
    join, test = e.new.stages
    assert list(join.outcomes.values()) == [2, 0]
    assert [t.row.fact for t in e.new.terminal] == [10, 10]
    assert list(test.outcomes.values()) == [True, True, None]
    assert test.deaths == {join.rows[2].id} and e.new.dropped == {20}
    assert new[test.source.start:test.source.end] == "o.placed >= '2026-01-01'"


def test_v04_renamed_dedupe_competitors_and_harmless_class(case):
    case.execute("""
        update addresses set updated='2025-01-01' where priority=2;
        insert into addresses(customer,label,priority) values (1,'E',1), (1,'X',NULL), (2,'Elsewhere',5)
    """)
    template = """with {name} as (select customer as k, label as place from addresses
        where priority >= 1 qualify row_number() over
        (partition by customer order by updated {order}, priority desc) = 1)
        select {alias}.place as region, sum(o.amount) as revenue
        from orders o join {name} {alias} on {alias}.k=o.customer group by {alias}.place"""
    old = template.format(name="original", alias="bill", order="desc nulls first")
    new = template.format(name="revised", alias="ship", order="asc nulls last")
    with reconstructed(case, old, new) as (s, e):
        cli(case, s)
        assert s.changed_facts == {10}
        for trace, ids, ranks, group in [(e.old, [0, 2, 1], [1, 1, 3], "E"), (e.new, [1, 0, 2], [1, 2, 2], "W")]:
            d = trace.stages[0].operation
            sql, span = trace.query.sql, d.lookup.qualify
            assert sql[span.start:span.end].startswith("qualify row_number()")
            assert [b.identity[-1] for b in d.partitions[1]] == ids
            assert [b.ranks[span] for b in d.partitions[1]] == ranks
            assert d.winners[1] == tuple(("addresses", i) for i, rank in zip(ids, ranks) if rank == 1)
            t, = trace.terminal
            origin, amount = trace.origins(t)
            assert origin.witness == d.winners[1][0] and origin.value == t.group == group
            assert origin.column.name == "label" and origin.column.binding == "place"
            assert sql[origin.expression.start:origin.expression.end] == origin.column.alias + ".place"
            assert sql[amount.expression.start:amount.expression.end] == "sum(o.amount)"
        assert len(e.bases["addresses"]) == 4
        assert list(e.bases["addresses"][3].filters.values()) == [None, None]
        run = case.cli(out=case.out)
        assert run.returncode == 1 and not run.stderr and "Check A: passed" in run.stdout and case.out.exists()
        shown = case.show(10)
        assert shown.returncode == 0 and not shown.stderr
        assert "join original bill on" in shown.stdout and "join revised ship on" in shown.stdout
        assert shown.stdout.count("physical_identity=('addresses', 0) rank=1") == 1
        assert shown.stdout.count("physical_identity=('addresses', 1) rank=1") == 1
        old_dim, new_dim = e.old.stages[0].operation, e.new.stages[0].operation
        assert old_dim.partitions[1][-1] is new_dim.partitions[1][0]
        del old_dim.winners[1]
        assert_only_c_fails(e.old, s.old_contributions, s)
        new_dim.partitions[1][-1].ranks[new_dim.lookup.qualify] = 1
        assert_only_c_fails(e.new, s.new_contributions, s)


def test_v11_extension_vs_stored_null_and_partial_death(case):
    case.execute("update addresses set label=NULL where priority=2")
    s, e = reconstruct(case, JOIN.format(""), JOIN.format("where a.label != 'W'"))
    cli(case, s)
    join, test = e.new.stages
    assert e.new.dropped == {20} and e.new.stage_counts == [2, 3, 1]
    assert test.deaths == {join.rows[1].id, join.rows[2].id}
    assert all(test.outcomes[row.id] is None for row in join.rows[1:])
    stored = join.rows[1].bindings["a"]
    assert stored.identity == ("addresses", 1) and stored.values["label"] is None
    assert join.rows[2].bindings["a"] == join.source and e.new.terminal[0].row.fact == 10
    run = case.cli(out=case.out)
    assert run.returncode == 1 and not run.stderr and "copy_pruned_filter, NULL, base_null:addresses.label" in run.stdout
    assert "fact_drop_filter, NULL, left_null_ext:" in run.stdout and case.out.exists()
    for fid, fate, origin in ((10, "copy_pruned_filter", "base_null:addresses.label"),
                              (20, "fact_drop_filter", "left_null_ext:")):
        shown = case.show(fid)
        assert shown.returncode == 0 and not shown.stderr and shown.stdout.startswith(f"Fact {fid}:")
        assert f"fatal='{fate}' null_origin='{origin}" in shown.stdout


@pytest.mark.parametrize("corruption", ["kept", "rejected", "rejected_id"])
def test_v20_fact_scoped_matches_shared_candidate_and_filter(case, corruption):
    case.execute("insert into orders(id,customer,amount) values (30,1,99)")
    new = ("with d as (select * from addresses where priority <> 2) " +
           JOIN.format("where o.amount > 100").replace("addresses a", "d a"))
    with reconstructed(case, SIMPLE, new) as (s, e):
        join, test = e.new.stages
        kept, rejected = e.bases["addresses"]
        assert list(kept.filters.values()) == [True] and list(rejected.filters.values()) == [False]
        assert [join.matched(r, kept) for r in e.new.roots] == [True, False, True]
        assert all(join.matched(r, rejected) is False for r in e.new.roots)
        assert [r.bindings["a"] is kept for r in join.rows] == [True, False, True]
        assert test.deaths == {r.id for r in join.rows}
        # 5 physical rows, 1 CTE casualty, 6 roots, 3 old terminals, 3 join children+edges, 3 predicate casualties.
        assert e.retained == 24 and cli(case, s, 24) == cli(case, s, 23, True)
        run = case.cli(out=case.out)
        assert run.returncode == 1 and not run.stderr and "Changed facts 3\n" in run.stdout and case.out.exists()
        for fid, matches in ((10, 1), (20, 0), (30, 1)):
            shown = case.show(fid)
            assert shown.returncode == 0 and not shown.stderr
            assert f"matches={matches} " in shown.stdout
            assert ("physical_identity=('addresses', 0)" in shown.stdout) == bool(matches)
        if corruption == "rejected_id":
            rejected.identity = kept.identity
            assert join.matched(e.new.roots[0], rejected) is True
        else:
            target, truth = (kept, False) if corruption == "kept" else (rejected, None)
            target.filters[next(iter(kept.filters))] = truth
        assert_only_c_fails(e.new, s.new_contributions, s)


def test_check_c_rejects_missing_cte_filter_evidence(case):
    new = "with d as (select * from addresses where priority is not null) " + JOIN.format("").replace("addresses a", "d a")
    with reconstructed(case, SIMPLE, new) as (s, e):
        e.new.stages[0].operation.tests.clear()
        for b in e.bases["addresses"]:
            b.filters.clear()
        assert_only_c_fails(e.new, s.new_contributions, s)


def test_exact_operands_null_origins_and_parquet(case):
    case.execute("""
        update orders set quantity=-123456789, amount=if(id=20, 1, amount);
        alter table addresses alter price type decimal(28,5);
        update addresses set price=12345678901234567890123.45678 where priority=1
    """)
    path = case.root / "prices.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("select * from addresses order by priority desc").write_parquet(str(path))
    new = """with p as (select * from prices where priority = 1)
        select o.region, sum(o.quantity * a.price) as revenue from orders o
        left join p a on o.customer=a.customer group by o.region"""
    s, e = reconstruct(case, SIMPLE, new, f"prices={path}")
    cli(case, s, extra=("--parquet", f"prices={path}"))
    product, miss = e.new.terminal
    assert product.operands == (-123456789, Decimal("12345678901234567890123.45678"))
    assert product.units == -123456789 * 1234567890123456789012345678
    assert [c.witness for c in e.new.origins(product)] == [("orders", 0), ("orders", 0), ("prices", path.name, 1)]
    assert e.new.origins(miss)[2].witness == e.new.stages[0].source and miss.units is None


def test_count_membership_and_temporal_precision(case):
    case.execute("""
        alter table addresses alter updated type timestamp_ns;
        update addresses set updated=timestamp_ns '2025-01-01 00:00:00.000000001' where priority=1;
        update addresses set updated=timestamp_ns '2025-01-01 00:00:00.000000002' where priority=2
    """)
    old = SIMPLE.replace("sum(amount)", "count(region)")
    new = JOIN.format("where a.updated > '2025-01-01 00:00:00.000000001' and o.amount <= 12.30").replace(
        "sum(o.amount)", "count(*)")
    case.execute("update orders set region=NULL")
    s, e = reconstruct(case, old, new)
    cli(case, s)
    assert e.new.terminal[0].count_star and e.new.terminal[0].units == 1
    assert e.old.terminal[0].operands == (None,) and e.old.terminal[0].units == 0
    assert e.old.origins(e.old.terminal[0])[1].expression.kind == "expression"


def test_v13_tiny_budget(case):
    s, e = reconstruct(case, SIMPLE, JOIN.format(""))
    incomplete = cli(case, s, 1, True)
    assert (
        b"Grouped output: differs\n"
        + "Group 'a' 12.30 → 24.60 (delta +12.30)\nGroup NULL NULL → NULL (delta 0.00)\n".encode()
    ) in incomplete
    assert e.retained == 12 and incomplete == cli(case, s, 12)
    same, empty = reconstruct(case, SIMPLE, SIMPLE)
    assert empty.retained == 0 and cli(case, same, 0)


def test_high_fanout_budget(case):
    case.execute("insert into addresses(customer) select 1 from range(200)")
    s, _ = reconstruct(case, SIMPLE, JOIN.format("join addresses b on b.customer=o.customer"))
    assert s.new_contributions[10, "a"].mult == 202**2
    checked = cli(case, s)
    assert all(cli(case, s, budget, True) == checked for budget in (0, 1, 100, 2000))


@pytest.mark.parametrize("corruption", [
    "terminal", "count_star", "parent", "matches", "deaths", "filter_condition", "reorder", "wrong_key",
    "root_source", "filter_source", "lookup_column",
])
def test_check_b_and_c_reject_independent_corruption(case, corruption):
    clause = "" if corruption in ("reorder", "wrong_key") else "where a.priority is not null"
    with reconstructed(case, SIMPLE, JOIN.format(clause)) as (s, e):
        join = e.new.stages[0]
        if corruption == "terminal":
            e.new.terminal.pop()
            with pytest.raises(ReplayError, match="^CHECK_B$") as error:
                check_b(e.new, s.new_contributions, s.changed_facts)
            assert error.value.exit_code == 4
            with pytest.raises(ReplayError, match="^CHECK_C$"):
                check_c(e.new, s.changed_facts, s.scale)
            return
        if corruption == "count_star":
            terminal = e.new.terminal[0]
            assert terminal.count_star is False
            e.new.terminal[0] = terminal._replace(count_star=0)
        elif corruption == "filter_condition":
            stage = e.new.stages[1]
            stage.operation = stage.operation._replace(condition=tuple(stage.operation.condition))
        elif corruption == "root_source":
            root = e.new.roots[0]
            e.new.roots[0] = root._replace(stage=tuple(root.stage))
        elif corruption == "filter_source":
            stage = e.new.stages[1]
            stage.source = tuple(stage.source)
        elif corruption == "lookup_column":
            lookup = join.operation.lookup
            join.operation.lookup = lookup._replace(key=tuple(lookup.key))
        elif corruption == "parent":
            rows = e.new.stages[1].rows
            rows[1] = rows[1]._replace(parent=rows[0].parent)
        elif corruption == "matches":
            join.outcomes[e.new.roots[0].id] -= 1
        elif corruption == "deaths":
            e.new.stages[1].deaths.clear()
        elif corruption == "reorder":
            first, second = join.rows
            original = first.id
            first.bindings["o"] = first.bindings.pop("o")
            assert first.id not in (original, second.id) and first.id == e.new.terminal[0].row.id
        else:
            join.rows[1].bindings["a"].values["customer"] = 2
            assert join.outcomes[e.new.roots[0].id] == 2
        assert_only_c_fails(e.new, s.new_contributions, s)


def assert_only_c_fails(trace, states, summary, lookups=None, limit=None):
    check_b(trace, states, summary.changed_facts)
    with pytest.raises(ReplayError, match="^CHECK_C$") as error:
        check_c(trace, summary.changed_facts, summary.scale, lookups=lookups, limit=limit)
    assert error.value.exit_code == 4


def assert_cli_check_c_failure(monkeypatch, capsys, argv, out_path, corrupt_phase2):
    monkeypatch.setattr(command, "run_phase2", corrupt_phase2)
    monkeypatch.setattr(sys, "argv", argv)
    assert command.main() == 4
    out, err = capsys.readouterr()
    assert not err and out.endswith("CHECK_C\n")
    assert out.startswith("Phase 1 summary: ") and "\nCheck A: passed\n" in out and "\nMetadata " in out
    assert "Cohort" not in out and "Unexplained" not in out
    assert "Check B: passed" not in out and "Check C: passed" not in out
    assert not out_path.exists()


def test_check_c_rejects_omitted_demo_losing_competitor(tmp_path, monkeypatch, capsys):
    demo = tmp_path / "demo"
    refactor(str(demo))
    fact_only = demo / "fact_only.sql"
    fact_only.write_text("SELECT status AS region, SUM(amount) AS revenue FROM orders GROUP BY status\n")
    review = demo / "review.duckdb"

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        dim = evidence.old.stages[0].operation
        addr91 = next(b for b in dim.candidates if b.business == {"address_id": 91})
        assert addr91.ranks[dim.lookup.qualify] == 2 and addr91.identity not in dim.winners[1]
        dim.candidates.remove(addr91)
        dim.partitions[1].remove(addr91)
        assert_only_c_fails(evidence.old, summary.old_contributions, summary)
        assert_only_c_fails(evidence.old, summary.old_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(demo / "old.sql"), str(fact_only), "--db", str(demo / "snap.duckdb"),
         "--fact", "orders.order_id", "--by", "region", "--measure", "revenue", "--out", str(review)],
        review, corrupt_phase2,
    )


def test_check_c_rejects_copied_demo_losing_competitor(tmp_path, monkeypatch, capsys):
    demo = tmp_path / "demo"
    refactor(str(demo))
    review = demo / "review.duckdb"

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        dim = evidence.new.stages[0].operation
        partition = dim.partitions[1]
        winner, loser = partition
        assert winner.business == {"address_id": 91} and loser.business == {"address_id": 88}
        assert loser.ranks[dim.lookup.qualify] == 2
        span, = dim.tests
        assert loser.filters[span] is True
        partition[1] = replace(loser, filters=loser.filters | {span: 1})
        assert partition[1] == loser and any(b is loser for b in dim.candidates)
        assert_only_c_fails(evidence.new, summary.new_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(demo / "old.sql"), str(demo / "new.sql"), "--db", str(demo / "snap.duckdb"),
         "--fact", "orders.order_id", "--by", "region", "--measure", "revenue", "--out", str(review)],
        review, corrupt_phase2,
    )


@pytest.mark.parametrize("target", [
    "join_child_both", "join_child_false_filter", "join_child_bad_rank", "filter_child_both",
    "terminal_false_filter", "terminal_bad_rank", "terminal_both", "terminal_exact_copy",
    "root_copy_terminal", "root_filters", "root_ranks",
])
def test_check_c_rejects_copied_demo_binding_evidence(tmp_path, target, monkeypatch, capsys):
    demo = tmp_path / "demo"
    refactor(str(demo))
    review = demo / "review.duckdb"

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        trace = evidence.new
        join, aux_join, pred = trace.stages
        dim = join.operation
        winner = dim.partitions[1][0]
        span, = dim.tests
        qualify = dim.lookup.qualify
        assert winner.business == {"address_id": 91} and winner.filters[span] is True and winner.ranks[qualify] == 1
        if target in ("root_filters", "root_ranks"):
            root_base = trace.roots[0].bindings[trace.query.base]
            if target == "root_filters":
                root_base.filters[span] = False
            else:
                root_base.ranks[qualify] = 999
        elif target == "root_copy_terminal":
            t = trace.terminal[0]
            root_base = t.row.bindings[trace.query.base]
            forged = replace(root_base, filters={span: False}, ranks={qualify: 999})
            trace.terminal[0] = t._replace(row=t.row._replace(bindings=t.row.bindings | {trace.query.base: forged}))
        else:
            filters = dict(winner.filters)
            ranks = dict(winner.ranks)
            if "false_filter" in target or "both" in target:
                filters[span] = False
            if "bad_rank" in target or "both" in target:
                ranks[qualify] = 999
            forged = replace(winner, filters=filters, ranks=ranks)
            if target.startswith("join_child"):
                idx = next(i for i, r in enumerate(join.rows) if r.fact == 10482)
                assert join.rows[idx].bindings["a"] is winner
                join.rows[idx] = join.rows[idx]._replace(bindings=join.rows[idx].bindings | {"a": forged})
                for stage in (aux_join, pred):
                    for i, r in enumerate(stage.rows):
                        if r.fact == 10482:
                            stage.rows[i] = r._replace(bindings=r.bindings | {"a": forged})
                for i, t in enumerate(trace.terminal):
                    if t.row.fact == 10482:
                        trace.terminal[i] = t._replace(row=t.row._replace(bindings=t.row.bindings | {"a": forged}))
            elif target == "filter_child_both":
                idx = next(i for i, r in enumerate(pred.rows) if r.fact == 10482)
                assert pred.rows[idx].bindings["a"] is winner
                pred.rows[idx] = pred.rows[idx]._replace(bindings=pred.rows[idx].bindings | {"a": forged})
                for i, t in enumerate(trace.terminal):
                    if t.row.fact == 10482:
                        trace.terminal[i] = t._replace(row=t.row._replace(bindings=t.row.bindings | {"a": forged}))
            else:
                idx = next(i for i, t in enumerate(trace.terminal) if t.row.fact == 10482)
                t = trace.terminal[idx]
                assert t.row.bindings["a"] is winner
                trace.terminal[idx] = t._replace(row=t.row._replace(bindings=t.row.bindings | {"a": forged}))
        assert_only_c_fails(trace, summary.new_contributions, summary)
        assert_only_c_fails(trace, summary.new_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(demo / "old.sql"), str(demo / "new.sql"), "--db", str(demo / "snap.duckdb"),
         "--fact", "orders.order_id", "--by", "region", "--measure", "revenue", "--out", str(review)],
        review, corrupt_phase2,
    )


@pytest.mark.parametrize("target", ["child", "terminal"])
def test_check_c_rejects_copied_parquet_binding_evidence(case, target, monkeypatch, capsys):
    path = case.root / "addresses.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(path))
    new = ("with d as (select * from parquet_addresses where priority >= 1 "
           "qualify row_number() over (partition by customer order by priority asc) = 1) "
           "select d.label as region, sum(o.amount) as revenue from orders o "
           "join d on o.customer = d.customer group by d.label")
    case.queries(SIMPLE, new)

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        trace = evidence.new
        join, = trace.stages
        dim = join.operation
        winner = dim.partitions[1][0]
        span, = dim.tests
        forged = replace(winner, filters={span: False}, ranks={dim.lookup.qualify: 999})
        if target == "child":
            join.rows[0] = join.rows[0]._replace(bindings=join.rows[0].bindings | {"d": forged})
        t = trace.terminal[0]
        trace.terminal[0] = t._replace(row=t.row._replace(bindings=t.row.bindings | {"d": forged}))
        assert_only_c_fails(trace, summary.new_contributions, summary)
        assert_only_c_fails(trace, summary.new_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out),
         "--parquet", f"parquet_addresses={path}"],
        case.out, corrupt_phase2,
    )


@pytest.mark.parametrize("mode", ["mixed_old", "both_other_snapshot"])
def test_reconcile_rejects_mixed_live_snapshots_omitting_demo_competitor(tmp_path, mode, monkeypatch, capsys):
    demo = tmp_path / "demo"
    refactor(str(demo))
    fact_only = demo / "fact_only.sql"
    fact_only.write_text("SELECT status AS region, SUM(amount) AS revenue FROM orders GROUP BY status\n")
    snap2_path = demo / "snap2.duckdb"
    snap2_path.write_bytes((demo / "snap.duckdb").read_bytes())
    with connect(str(snap2_path)) as db:
        db.execute("DELETE FROM addresses WHERE address_id = 91")
    review = demo / "review.duckdb"

    def make_args(db_path):
        return Namespace(
            sql=[str(demo / "old.sql"), str(fact_only)], db=str(db_path), fact="orders.order_id",
            by="region", measure="revenue", out=None, unit=None, parquet=[], threads=None,
            evidence_budget=5_000_000,
        )

    args1, args2 = make_args(demo / "snap.duckdb"), make_args(snap2_path)
    old_sql, new_sql = (demo / "old.sql").read_text(), fact_only.read_text()

    with snapshot(args1) as snap1, snapshot(args2) as snap2:
        old1, new1 = Query(old_sql, "old", snap1, args1), Query(new_sql, "new", snap1, args1)
        old2, new2 = Query(old_sql, "old", snap2, args2), Query(new_sql, "new", snap2, args2)
        left1, right1 = prepare(old1), prepare(new1)
        left2, right2 = prepare(old2), prepare(new2)
        s1, s2 = run_phase1(old1, left1, new1, right1), run_phase1(old2, left2, new2, right2)
        assert s1 == s2
        e1, e2 = run_phase2(old1, left1, new1, right1, s1), run_phase2(old2, left2, new2, right2, s2)
        assert [b.business["address_id"] for b in e1.old.stages[0].operation.partitions[1]] == [88, 91]
        assert [b.business["address_id"] for b in e2.old.stages[0].operation.partitions[1]] == [88]
        # Each trace is individually valid on its own live snapshot, but mixing or rebinding fails.
        check_c(e2.old, s1.changed_facts, s1.scale)
        check_c(e1.new, s1.changed_facts, s1.scale)
        with pytest.raises(ReplayError, match="^CHECK_C$") as err:
            check_c(e2.old, s1.changed_facts, s1.scale, snap=snap1)
        assert err.value.exit_code == 4
        with pytest.raises(ReplayError, match="^CHECK_C$") as err:
            run_phase2(old2, left2, new1, right1, s1)
        assert err.value.exit_code == 4
        old1_b, new1_b = bind_query(old1), bind_query(new1)
        old2_b, new2_b = bind_query(old2), bind_query(new2)
        mixed = Evidence(e1.bases, e2.old, e1.new, e1.retained)
        for ev_arg, bound, qs in (
            (mixed, None, (old1_b, new1_b)), (mixed, snap1, (old1_b, new1_b)),
            (mixed, None, (old2_b, new1_b)), (e2, snap1, (old1_b, new1_b)),
            (e2, snap1, (old2_b, new2_b)), (mixed, snap1, (old1, new1)),
        ):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                core.reconcile(s1, ev_arg, queries=qs, snap=bound)
            assert err.value.exit_code == 4
        rec2 = core.reconcile(s2, e2, queries=(old2_b, new2_b), snap=snap2)
        with pytest.raises(ReplayError, match="^CHECK_C$") as err:
            core.reconcile_evidence(s1, rec2.facts, "", rec2.partitions, (old2, new1))
        assert err.value.exit_code == 4

    with snapshot(args2) as live_snap2:
        old2 = Query(old_sql, "old", live_snap2, args2)
        new2 = Query(new_sql, "new", live_snap2, args2)
        left2, right2 = prepare(old2), prepare(new2)
        s2 = run_phase1(old2, left2, new2, right2)
        e2 = run_phase2(old2, left2, new2, right2, s2)

        def swap_snapshot(old, left, new, right, summary, limit):
            e1 = run_phase2(old, left, new, right, summary, limit)
            assert summary == s2
            return Evidence(e1.bases, e2.old, e1.new, e1.retained) if mode == "mixed_old" else e2

        assert_cli_check_c_failure(
            monkeypatch, capsys,
            ["tieout", str(demo / "old.sql"), str(fact_only), "--db", str(demo / "snap.duckdb"),
             "--fact", "orders.order_id", "--by", "region", "--measure", "revenue", "--out", str(review)],
            review, swap_snapshot,
        )


def test_reconcile_rejects_mixed_live_parquet_snapshots(case):
    p1, p2 = case.root / "addr1.parquet", case.root / "addr2.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(p1))
        db.sql("SELECT * FROM addresses WHERE priority = 1 ORDER BY priority").write_parquet(str(p2))
    old = ("with d as (select * from parquet_addresses qualify row_number() over "
           "(partition by customer order by priority asc) = 1) "
           "select d.label as region, sum(o.amount) as revenue from orders o "
           "join d on o.customer = d.customer group by d.label")
    case.queries(old, SIMPLE)
    args1, args2 = case.args(f"parquet_addresses={p1}"), case.args(f"parquet_addresses={p2}")
    args1.out = args2.out = None
    with snapshot(args1) as snap1, snapshot(args2) as snap2:
        old1, new1 = Query(old, "old", snap1, args1), Query(SIMPLE, "new", snap1, args1)
        old2, new2 = Query(old, "old", snap2, args2), Query(SIMPLE, "new", snap2, args2)
        left1, right1 = prepare(old1), prepare(new1)
        left2, right2 = prepare(old2), prepare(new2)
        s1, s2 = run_phase1(old1, left1, new1, right1), run_phase1(old2, left2, new2, right2)
        assert s1 == s2
        e1, e2 = run_phase2(old1, left1, new1, right1, s1), run_phase2(old2, left2, new2, right2, s2)
        assert len(e1.old.stages[0].operation.partitions[1]) == 2
        assert len(e2.old.stages[0].operation.partitions[1]) == 1
        old1_b, new1_b = bind_query(old1), bind_query(new1)
        old2_b, new2_b = bind_query(old2), bind_query(new2)
        mixed = Evidence(e1.bases, e2.old, e1.new, e1.retained)
        for ev_arg, bound, qs in (
            (mixed, None, (old1_b, new1_b)), (mixed, snap1, (old1_b, new1_b)),
            (mixed, None, (old2_b, new1_b)), (e2, snap1, (old1_b, new1_b)),
            (e2, snap1, (old2_b, new2_b)), (mixed, snap1, (old1, new1)),
        ):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                core.reconcile(s1, ev_arg, queries=qs, snap=bound)
            assert err.value.exit_code == 4
        with pytest.raises(ReplayError, match="^CHECK_C$") as err:
            run_phase2(old2, left2, new1, right1, s1)
        assert err.value.exit_code == 4


@pytest.mark.parametrize("mode", ["substitute_old", "rebound_old", "substitute_new", "same_key_cte_filter"])
def test_reconcile_rejects_same_snapshot_query_substitution(tmp_path, mode, monkeypatch, capsys):
    demo = tmp_path / "demo"
    refactor(str(demo))
    fact_only = demo / "fact_only.sql"
    fact_only.write_text("SELECT status AS region, SUM(amount) AS revenue FROM orders GROUP BY status\n")
    with connect(str(demo / "snap.duckdb")) as db:
        db.execute("""
            ALTER TABLE addresses ADD COLUMN customer_xx INTEGER;
            UPDATE addresses SET customer_xx = CASE WHEN address_id = 91 THEN 99 ELSE customer_id END;
            ALTER TABLE addresses ADD COLUMN is_curr_xx BOOLEAN;
            UPDATE addresses SET is_curr_xx = CASE WHEN address_id = 88 THEN FALSE ELSE is_current END;
        """)
    review = demo / "review.duckdb"
    if mode == "same_key_cte_filter":
        old_path, new_path = demo / "old.sql", demo / "new.sql"
    elif mode == "substitute_new":
        old_path, new_path = fact_only, demo / "old.sql"
    else:
        old_path, new_path = demo / "old.sql", fact_only
    args = Namespace(
        sql=[str(old_path), str(new_path)], db=str(demo / "snap.duckdb"), fact="orders.order_id",
        by="region", measure="revenue", out=None, unit=None, parquet=[], threads=None,
        evidence_budget=5_000_000,
    )

    def build_alt(old, new, summary, limit):
        if mode == "same_key_cte_filter":
            alt_sql = new.sql.replace("is_current = TRUE", "is_curr_xx = TRUE")
            alt_new = Query(alt_sql, "new", new.snap, args)
            assert alt_new.sources == new.sources
            alt_right = prepare(alt_new)
            assert run_phase1(old, prepare(old), alt_new, alt_right) == summary
            e_alt = run_phase2(old, prepare(old), alt_new, alt_right, summary, limit)
            assert [b.business["address_id"] for b in e_alt.new.stages[0].operation.partitions[1]] == [91]
            return alt_new, alt_right, e_alt
        target = new if mode == "substitute_new" else old
        alt_sql = target.sql.replace("PARTITION BY customer_id", "PARTITION BY customer_xx").replace("a.customer_id", "a.customer_xx")
        alt_q = Query(alt_sql, target.side, target.snap, args)
        assert alt_q.sources == target.sources
        alt_dims = prepare(alt_q)
        if mode == "substitute_new":
            assert run_phase1(old, prepare(old), alt_q, alt_dims) == summary
            e_alt = run_phase2(old, prepare(old), alt_q, alt_dims, summary, limit)
            assert [b.business["address_id"] for b in e_alt.new.stages[0].operation.partitions[1]] == [88]
        else:
            assert run_phase1(alt_q, alt_dims, new, prepare(new)) == summary
            e_alt = run_phase2(alt_q, alt_dims, new, prepare(new), summary, limit)
            assert [b.business["address_id"] for b in e_alt.old.stages[0].operation.partitions[1]] == [88]
        return alt_q, alt_dims, e_alt

    with snapshot(args) as snap:
        old = Query(old_path.read_text(), "old", snap, args)
        new = Query(new_path.read_text(), "new", snap, args)
        left, right = prepare(old), prepare(new)
        s1 = run_phase1(old, left, new, right)
        e1 = run_phase2(old, left, new, right, s1)
        alt_q, alt_dims, e_alt = build_alt(old, new, s1, 5_000_000)
        if mode in ("substitute_old", "rebound_old"):
            assert [b.business["address_id"] for b in e1.old.stages[0].operation.partitions[1]] == [88, 91]
            bad_trace = e_alt.old._replace(query=old) if mode == "rebound_old" else e_alt.old
            check_b(bad_trace, s1.old_contributions, s1.changed_facts)
            mixed = Evidence(e1.bases, bad_trace, e1.new, e1.retained)
            for kwargs in ({"query": old}, {"lookups": left + right}):
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    check_c(bad_trace, s1.changed_facts, s1.scale, **kwargs)
                assert err.value.exit_code == 4
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                run_phase2(old, alt_dims, new, right, s1)
            assert err.value.exit_code == 4
        else:
            expected_ids = [91, 88] if mode == "same_key_cte_filter" else [88, 91]
            assert [b.business["address_id"] for b in e1.new.stages[0].operation.partitions[1]] == expected_ids
            check_b(e_alt.new, s1.new_contributions, s1.changed_facts)
            mixed = Evidence(e1.bases, e1.old, e_alt.new, e1.retained)
            for bad_trace in (e_alt.new, e_alt.new._replace(query=new)):
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    check_c(bad_trace, s1.changed_facts, s1.scale, query=new)
                assert err.value.exit_code == 4
        old_b, new_b, alt_b = bind_query(old), bind_query(new), bind_query(alt_q)
        for bound in (None, snap):
            for qs in ((old_b, new_b), (old, new)):
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    core.reconcile(s1, mixed, snap=bound, queries=qs)
                assert err.value.exit_code == 4
        if mode == "substitute_old":
            # Omitting queries or passing mutable Query objects cannot bypass immutable query bindings.
            with pytest.raises(TypeError):
                core.reconcile(s1, mixed, snap=snap)
            with pytest.raises(TypeError):
                core.reconcile(s1, mixed)
            for ev_arg in (mixed, e1):
                for bad_qs in (None, (old, new), (old, new_b), (old_b, new)):
                    with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                        core.reconcile(s1, ev_arg, snap=snap, queries=bad_qs)
                    assert err.value.exit_code == 4
            rec1 = core.reconcile(s1, e1, snap=snap, queries=(old_b, new_b))
            forged_bindings = (
                old_b._replace(meta=(alt_q.sql, *old_b.meta[1:])),
                old_b._replace(state=()),
                QueryBinding(snap, ("bad",), ()),
            )
            for bad_b in forged_bindings:
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    check_c(e1.old, s1.changed_facts, s1.scale, query=bad_b)
                assert err.value.exit_code == 4
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    core.reconcile(s1, e1, snap=snap, queries=(bad_b, new_b))
                assert err.value.exit_code == 4
            for bad_queries in ((alt_b, new_b), (old_b, old_b), (new_b, old_b), (old_b,)):
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    core.reconcile(s1, e1, snap=snap, queries=bad_queries)
                assert err.value.exit_code == 4
            for bad_queries in ((old, old), (new, old)):
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    core.reconcile_evidence(s1, rec1.facts, "", rec1.partitions, bad_queries)
                assert err.value.exit_code == 4

    def swap_query(old, left, new, right, summary, limit):
        e1 = run_phase2(old, left, new, right, summary, limit)
        _, _, e_alt = build_alt(old, new, summary, limit)
        if mode == "rebound_old":
            return Evidence(e1.bases, e_alt.old._replace(query=old), e1.new, e1.retained)
        if mode == "substitute_old":
            return Evidence(e1.bases, e_alt.old, e1.new, e1.retained)
        return Evidence(e1.bases, e1.old, e_alt.new, e1.retained)

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(old_path), str(new_path), "--db", str(demo / "snap.duckdb"),
         "--fact", "orders.order_id", "--by", "region", "--measure", "revenue", "--out", str(review)],
        review, swap_query,
    )


def test_reconcile_rejects_same_snapshot_parquet_query_substitution(case, monkeypatch, capsys):
    path = case.root / "addresses.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("""
            SELECT *, CASE WHEN priority = 2 THEN 99 ELSE customer END AS cust_xxx
            FROM addresses ORDER BY priority
        """).write_parquet(str(path))
    old_sql = ("with d as (select * from parquet_addresses qualify row_number() over "
               "(partition by customer order by priority asc) = 1) "
               "select d.label as region, sum(o.amount) as revenue from orders o "
               "join d on o.customer = d.customer group by d.label")
    alt_sql = old_sql.replace("partition by customer", "partition by cust_xxx").replace("d.customer", "d.cust_xxx")
    case.queries(old_sql, SIMPLE)
    args = case.args(f"parquet_addresses={path}")
    args.out = None

    with snapshot(args) as snap:
        old, new = Query(old_sql, "old", snap, args), Query(SIMPLE, "new", snap, args)
        alt_old = Query(alt_sql, "old", snap, args)
        assert alt_old.sources == old.sources
        left, right, alt_left = prepare(old), prepare(new), prepare(alt_old)
        s1 = run_phase1(old, left, new, right)
        assert run_phase1(alt_old, alt_left, new, right) == s1
        e1 = run_phase2(old, left, new, right, s1)
        e_alt = run_phase2(alt_old, alt_left, new, right, s1)
        assert len(e1.old.stages[0].operation.partitions[1]) == 2
        assert len(e_alt.old.stages[0].operation.partitions[1]) == 1
        check_b(e_alt.old, s1.old_contributions, s1.changed_facts)
        old_b, new_b = bind_query(old), bind_query(new)
        mixed = Evidence(e1.bases, e_alt.old, e1.new, e1.retained)
        for query_arg in (old, old_b):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                check_c(e_alt.old, s1.changed_facts, s1.scale, query=query_arg)
            assert err.value.exit_code == 4
        for qs in ((old_b, new_b), (old, new)):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                core.reconcile(s1, mixed, snap=snap, queries=qs)
            assert err.value.exit_code == 4

    def swap_query(old, left, new, right, summary, limit):
        e1 = run_phase2(old, left, new, right, summary, limit)
        alt_old = Query(alt_sql, "old", old.snap, args)
        e_alt = run_phase2(alt_old, prepare(alt_old), new, right, summary, limit)
        return Evidence(e1.bases, e_alt.old, e1.new, e1.retained)

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out),
         "--parquet", f"parquet_addresses={path}"],
        case.out, swap_query,
    )


@pytest.mark.parametrize("mode", [
    "cte_filter_in_place", "cte_filter_and_sql_in_place",
    "join_and_order_in_place", "join_and_sql_in_place",
    "dedupe_order_in_place", "root_filter_in_place", "qualify_in_place",
    "snap_table_sql_in_place", "snap_table_columns_in_place",
])
def test_check_c_and_cli_reject_in_place_query_and_snapshot_mutations(tmp_path, mode, monkeypatch, capsys):
    demo = tmp_path / "demo"
    refactor(str(demo))
    fact_only = demo / "fact_only.sql"
    fact_only.write_text("SELECT status AS region, SUM(amount) AS revenue FROM orders GROUP BY status\n")
    if mode in ("join_and_order_in_place", "join_and_sql_in_place"):
        with connect(str(demo / "snap.duckdb")) as db:
            db.execute("""
                ALTER TABLE addresses ADD COLUMN customer_xx INTEGER;
                UPDATE addresses SET customer_xx = CASE WHEN address_id = 91 THEN 99 ELSE customer_id END;
            """)
        old_path, new_path = demo / "old.sql", fact_only
    else:
        old_path, new_path = demo / "old.sql", demo / "new.sql"
    review = demo / "review.duckdb"
    args = Namespace(
        sql=[str(old_path), str(new_path)], db=str(demo / "snap.duckdb"), fact="orders.order_id",
        by="region", measure="revenue", out=None, unit=None, parquet=[], threads=None,
        evidence_budget=5_000_000,
    )

    def mutate_in_place(old, left, new, right, summary, limit):
        e1 = run_phase2(old, left, new, right, summary, limit)
        if mode in ("cte_filter_in_place", "cte_filter_and_sql_in_place"):
            # Equal-length alternate predicate: attributes a false filter rejection to address 88.
            alt_sql = new.sql.replace("is_current = TRUE", "address_id !=  88")
            assert len(alt_sql) == len(new.sql)
            alt_new = Query(alt_sql, "new", new.snap, args)
            assert alt_new.sources == new.sources
            alt_right = prepare(alt_new)
            assert run_phase1(old, left, alt_new, alt_right) == summary
            e_alt = run_phase2(old, left, alt_new, alt_right, summary, limit)
            span, = alt_new.filters["picked"]
            addr88 = next(b for b in e_alt.new.stages[0].operation.candidates if b.business == {"address_id": 88})
            assert addr88.filters[span] is False
            new.filters["picked"].clear()
            new.filters["picked"].update(alt_new.filters["picked"])
            if mode == "cte_filter_and_sql_in_place":
                new.inputs["picked"] = alt_new.inputs["picked"]
                new.sql = alt_sql
            rebound = e_alt.new._replace(query=new)
            assert rebound.query is new
            check_b(rebound, summary.new_contributions, summary.changed_facts)
            return Evidence(e1.bases, e1.old, rebound, e1.retained), rebound, new
        if mode in ("join_and_order_in_place", "join_and_sql_in_place"):
            alt_sql = old.sql.replace("PARTITION BY customer_id", "PARTITION BY customer_xx").replace("a.customer_id", "a.customer_xx")
            alt_old = Query(alt_sql, "old", old.snap, args)
            assert alt_old.sources == old.sources
            alt_left = prepare(alt_old)
            assert run_phase1(alt_old, alt_left, new, right) == summary
            e_alt = run_phase2(alt_old, alt_left, new, right, summary, limit)
            assert [b.business["address_id"] for b in e_alt.old.stages[0].operation.partitions[1]] == [88]
            old.joins.clear()
            old.joins.update(alt_old.joins)
            old.orders.clear()
            old.orders.update(alt_old.orders)
            if mode == "join_and_sql_in_place":
                old.sql = alt_sql
            rebound = e_alt.old._replace(query=old)
            assert rebound.query is old
            check_b(rebound, summary.old_contributions, summary.changed_facts)
            return Evidence(e1.bases, rebound, e1.new, e1.retained), rebound, old
        if mode == "dedupe_order_in_place":
            col, direction, nulls = old.orders["picked"][0]
            old.orders["picked"][0] = (col, "asc" if direction == "desc" else "desc", nulls)
            return e1, e1.old, old
        if mode == "root_filter_in_place":
            span, pred = next(iter(new.filters[""].items()))
            alt_pred = pred._replace(test="!= 'cancelled'")
            new.filters[""][span] = alt_pred
            new.predicates[0] = alt_pred
            return e1, e1.new, new
        if mode == "qualify_in_place":
            qspan = old.qualifies["picked"]
            old.qualifies["picked"] = qspan._replace(line=True)
            return e1, e1.old, old
        if mode == "snap_table_sql_in_place":
            t = old.snap.tables["addresses"]
            old.snap.tables["addresses"] = Table('(SELECT * FROM "snap".main."addresses")', t.columns, t.identity, t.filename, t.kind)
            return e1, e1.old, old
        old.snap.tables["addresses"].columns["extra_col"] = "VARCHAR"
        return e1, e1.old, old

    with snapshot(args) as snap:
        old = Query(old_path.read_text(), "old", snap, args)
        new = Query(new_path.read_text(), "new", snap, args)
        old_b, new_b = bind_query(old), bind_query(new)
        left, right = prepare(old), prepare(new)
        s1 = run_phase1(old, left, new, right)
        mixed, bad_trace, mutated_q = mutate_in_place(old, left, new, right, s1, 5_000_000)
        expected_b = old_b if mutated_q is old else new_b
        # Both construction-time query bindings and pre-captured QueryBinding reject every mutation,
        # including simultaneous SQL + metadata updates on the original Query object.
        with pytest.raises(ReplayError, match="^CHECK_C$") as err:
            bind_query(mutated_q)
        assert err.value.exit_code == 4
        for kwargs in ({}, {"query": mutated_q}, {"query": expected_b}):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                check_c(bad_trace, s1.changed_facts, s1.scale, **kwargs)
            assert err.value.exit_code == 4
        for qs in ((old_b, new_b), (old, new)):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                core.reconcile(s1, mixed, queries=qs, snap=snap)
            assert err.value.exit_code == 4
        if mode in ("join_and_sql_in_place", "cte_filter_and_sql_in_place"):
            # Even constructing a forged uninitialized Query clone cannot bypass construction bindings.
            forged = Query.__new__(Query)
            forged.__dict__.update(mutated_q.__dict__)
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                bind_query(forged)
            assert err.value.exit_code == 4
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                check_c(bad_trace._replace(query=forged), s1.changed_facts, s1.scale)
            assert err.value.exit_code == 4

    def cli_mutate(old, left, new, right, summary, limit):
        return mutate_in_place(old, left, new, right, summary, limit)[0]

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(old_path), str(new_path), "--db", str(demo / "snap.duckdb"),
         "--fact", "orders.order_id", "--by", "region", "--measure", "revenue", "--out", str(review)],
        review, cli_mutate,
    )


@pytest.mark.parametrize("mode", ["cte_filter_in_place", "cte_filter_and_sql_in_place", "snap_table_columns_in_place"])
def test_check_c_and_cli_reject_parquet_in_place_mutations(case, mode, monkeypatch, capsys):
    path = case.root / "addresses.parquet"
    case.execute("insert into addresses values (1, 'X', NULL, 3, 6.00)")
    with connect(str(case.db), read_only=True) as db:
        db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(path))
    new_sql = ("with d as (select * from parquet_addresses where priority != 3 "
               "qualify row_number() over (partition by customer order by priority asc) = 1) "
               "select d.label as region, sum(o.amount) as revenue from orders o "
               "left join d on o.customer = d.customer group by d.label")
    alt_sql = new_sql.replace("priority != 3", "priority != 2")
    assert len(alt_sql) == len(new_sql)
    case.queries(SIMPLE, new_sql)
    args = case.args(f"parquet_addresses={path}")
    args.out = None

    def mutate_in_place(old, left, new, right, summary, limit):
        e1 = run_phase2(old, left, new, right, summary, limit)
        if mode == "snap_table_columns_in_place":
            new.snap.tables["parquet_addresses"].columns["extra_col"] = "VARCHAR"
            return e1, e1.new
        alt_new = Query(alt_sql, "new", new.snap, args)
        assert alt_new.sources == new.sources
        alt_right = prepare(alt_new)
        assert run_phase1(old, left, alt_new, alt_right) == summary
        e_alt = run_phase2(old, left, alt_new, alt_right, summary, limit)
        span, = alt_new.filters["d"]
        row2 = next(b for b in e_alt.new.stages[0].operation.candidates if b.values["priority"] == 2)
        assert row2.filters[span] is False
        new.filters["d"].clear()
        new.filters["d"].update(alt_new.filters["d"])
        if mode == "cte_filter_and_sql_in_place":
            new.inputs["d"] = alt_new.inputs["d"]
            new.sql = alt_sql
        rebound = e_alt.new._replace(query=new)
        check_b(rebound, summary.new_contributions, summary.changed_facts)
        return Evidence(e1.bases, e1.old, rebound, e1.retained), rebound

    with snapshot(args) as snap:
        old, new = Query(SIMPLE, "old", snap, args), Query(new_sql, "new", snap, args)
        old_b, new_b = bind_query(old), bind_query(new)
        left, right = prepare(old), prepare(new)
        s1 = run_phase1(old, left, new, right)
        mixed, bad_trace = mutate_in_place(old, left, new, right, s1, 5_000_000)
        with pytest.raises(ReplayError, match="^CHECK_C$") as err:
            bind_query(new)
        assert err.value.exit_code == 4
        for kwargs in ({}, {"query": new}, {"query": new_b}):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                check_c(bad_trace, s1.changed_facts, s1.scale, **kwargs)
            assert err.value.exit_code == 4
        for qs in ((old_b, new_b), (old, new)):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                core.reconcile(s1, mixed, queries=qs, snap=snap)
            assert err.value.exit_code == 4

    def cli_mutate(old, left, new, right, summary, limit):
        return mutate_in_place(old, left, new, right, summary, limit)[0]

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out),
         "--parquet", f"parquet_addresses={path}"],
        case.out, cli_mutate,
    )


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
@pytest.mark.parametrize("omission", ["losing_competitor", "filtered_row"])
def test_check_c_rejects_omitted_dimension_candidate(case, kind, omission, monkeypatch, capsys):
    relation, flags = "addresses", []
    if kind == "parquet":
        path = case.root / "addresses.parquet"
        with connect(str(case.db), read_only=True) as db:
            db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(path))
        relation, flags = "parquet_addresses", ["--parquet", f"parquet_addresses={path}"]
    if omission == "losing_competitor":
        new = (f"with d as (select * from {relation} qualify row_number() over "
               "(partition by customer order by priority asc) = 1) "
               "select d.label as region, sum(o.amount) as revenue from orders o "
               "join d on o.customer = d.customer group by d.label")
    else:
        new = (f"with d as (select * from {relation} where priority <> 2) "
               "select a.label as region, sum(o.amount) as revenue from orders o "
               "left join d a on o.customer=a.customer group by a.label")
    case.queries(SIMPLE, new)

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        dim = evidence.new.stages[0].operation
        target = next(b for b in dim.candidates if b.values["priority"] == 2)
        if omission == "losing_competitor":
            assert target.ranks[dim.lookup.qualify] == 2 and target.identity not in dim.winners[1]
            dim.partitions[1].remove(target)
        else:
            assert list(target.filters.values()) == [False]
        dim.candidates.remove(target)
        assert_only_c_fails(evidence.new, summary.new_contributions, summary)
        assert_only_c_fails(evidence.new, summary.new_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags],
        case.out, corrupt_phase2,
    )


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
@pytest.mark.parametrize("tamper", [
    "reordered_forged", "reordered_only", "forged_later_filter", "dict_subclass",
    "tuple_condition", "tuple_column", "filtered_rank",
])
def test_check_c_rejects_reordered_or_forged_cte_filter_tests(case, kind, tamper, monkeypatch, capsys):
    relation, flags = "addresses", []
    if kind == "parquet":
        path = case.root / "addresses.parquet"
        with connect(str(case.db), read_only=True) as db:
            db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(path))
        relation, flags = "parquet_addresses", ["--parquet", f"parquet_addresses={path}"]
    qualify = (" qualify row_number() over (partition by customer order by priority asc) = 1"
               if tamper == "filtered_rank" else "")
    new = (f"with d as (select * from {relation} where priority > 1 and label = 'E'{qualify}) "
           "select a.label as region, sum(o.amount) as revenue from orders o "
           "left join d a on o.customer=a.customer group by a.label")
    case.queries(SIMPLE, new)

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        dim = evidence.new.stages[0].operation
        first, second = list(dim.tests)
        row = next(b for b in dim.candidates if b.values["priority"] == 1 and b.values["label"] == "E")
        assert row.filters == {first: False} and second not in row.filters
        if tamper == "reordered_forged":
            dim.tests = {second: dim.tests[second], first: dim.tests[first]}
            row.filters[second] = False
        elif tamper == "reordered_only":
            dim.tests = {second: dim.tests[second], first: dim.tests[first]}
        elif tamper == "forged_later_filter":
            row.filters[second] = False
        elif tamper == "filtered_rank":
            assert dim.lookup.qualify is not None and not row.ranks
            row.ranks[dim.lookup.qualify] = 1
        elif tamper == "dict_subclass":
            dim.tests = OrderedDict(dim.tests)
        else:
            test = dim.tests[first]
            condition = test.condition
            if tamper == "tuple_condition":
                condition = tuple(condition)
            else:
                condition = condition._replace(column=tuple(condition.column))
            dim.tests[first] = test._replace(condition=condition)
            assert dim.tests[first] == test
        assert_only_c_fails(evidence.new, summary.new_contributions, summary)
        assert_only_c_fails(evidence.new, summary.new_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags],
        case.out, corrupt_phase2,
    )


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
@pytest.mark.parametrize("corruption", ["nonexistent_fact", "swapped_fact", "nonexistent_dimension"])
def test_check_c_rejects_nonexistent_or_swapped_snapshot_identity(case, kind, corruption, monkeypatch, capsys):
    case.execute("update orders set customer=1")
    old, new = SIMPLE, JOIN.format("")
    source = "addresses" if corruption == "nonexistent_dimension" else "orders"
    fact, flags = "orders.id", []
    if kind == "parquet":
        path = case.root / f"{source}.parquet"
        order = "priority" if source == "addresses" else "id"
        with connect(str(case.db), read_only=True) as db:
            db.sql(f"SELECT * FROM {source} ORDER BY {order}").write_parquet(str(path))
        relation = "parquet_" + source
        flags = ["--parquet", f"{relation}={path}"]
        old, new = old.replace(source, relation), new.replace(source, relation)
        if source == "orders":
            fact = f"{relation}.id"
    case.queries(old, new)

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        if corruption == "nonexistent_dimension":
            trace, states = evidence.new, summary.new_contributions
            witness = trace.stages[0].operation.candidates[0]
            witness.identity = (*witness.identity[:-1], 999)
        else:
            trace, states = evidence.old, summary.old_contributions
            b0, b1 = (r.bindings[trace.query.base] for r in trace.roots)
            if corruption == "swapped_fact":
                b0.identity, b1.identity = b1.identity, b0.identity
            else:
                b0.identity = (*b0.identity[:-1], 999)
        assert_only_c_fails(trace, states, summary)
        assert_only_c_fails(trace, states, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", fact,
         "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags],
        case.out, corrupt_phase2,
    )


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
@pytest.mark.parametrize("corruption", [
    "fact_value", "fact_bool_int", "fact_temporal", "fact_business", "fact_signaling_nan",
    "dim_value", "dim_temporal", "dim_business",
])
def test_check_c_rejects_tampered_snapshot_values_and_business_keys(case, kind, corruption, monkeypatch, capsys):
    case.execute("""
        create or replace table orders(id integer primary key, customer integer, region varchar,
                                       amount decimal(12,2), quantity integer, placed date);
        insert into orders values (10, 1, 'East', 12.30, 1, date '2025-01-15'),
                                  (20, 2, 'West', 5.00, 2, date '2025-01-16');
        create or replace table addresses(aid integer primary key, customer integer, label varchar,
                                          updated timestamp, priority integer);
        insert into addresses values (88, 1, 'E', timestamp '2025-02-01 01:02:03', 1),
                                     (91, 1, 'W', timestamp '2025-02-02 04:05:06', 2);
    """)
    old, new = SIMPLE, JOIN.format("")
    is_fact = corruption.startswith("fact_")
    source = "orders" if is_fact else "addresses"
    fact, flags = "orders.id", []
    if kind == "parquet":
        path = case.root / f"{source}.parquet"
        order = "id" if is_fact else "aid"
        with connect(str(case.db), read_only=True) as db:
            db.sql(f"SELECT * FROM {source} ORDER BY {order}").write_parquet(str(path))
        relation = "parquet_" + source
        flags = ["--parquet", f"{relation}={path}"]
        old, new = old.replace(source, relation), new.replace(source, relation)
        if is_fact:
            fact = f"{relation}.id"
    case.queries(old, new)

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        if is_fact:
            trace, states = evidence.old, summary.old_contributions
            witness = trace.roots[0].bindings[trace.query.base]
            if corruption == "fact_value":
                witness.values["quantity"] = 999
            elif corruption == "fact_bool_int":
                witness.values["quantity"] = True
            elif corruption == "fact_temporal":
                witness.values["placed"] = (0, "1999-01-01")
            elif corruption == "fact_signaling_nan":
                witness.values["amount"] = Decimal("sNaN")
            else:
                witness.business["id"] = 999
        else:
            trace, states = evidence.new, summary.new_contributions
            witness = trace.stages[0].operation.candidates[0]
            if corruption == "dim_value":
                witness.values["label"] = "Tampered"
            elif corruption == "dim_temporal":
                witness.values["updated"] = (b"\x00", "1999-01-01 00:00:00")
            else:
                witness.business["aid"] = 999
        assert_only_c_fails(trace, states, summary)
        assert_only_c_fails(trace, states, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", fact,
         "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags],
        case.out, corrupt_phase2,
    )


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
@pytest.mark.parametrize("mode", [
    "valid", "omit_other_side", "extra_unreferenced", "corrupt_other_side_id", "corrupt_other_side_value",
])
def test_check_c_shared_lookup_occurrences(case, kind, mode, monkeypatch, capsys):
    case.execute("""
        create or replace table orders(id integer primary key, bill_id integer, ship_id integer, amount decimal(12,2));
        insert into orders values (10, 88, 91, 50.00);
        create or replace table addresses(aid integer primary key, label varchar);
        insert into addresses values (88, 'East'), (91, 'West'), (99, 'Unused');
    """)
    relation, files, flags = "addresses", (), []
    path = case.root / "addresses.parquet"
    if kind == "parquet":
        with connect(str(case.db), read_only=True) as db:
            db.sql("SELECT * FROM addresses ORDER BY aid").write_parquet(str(path))
        relation = "parquet_addresses"
        files = (f"{relation}={path}",)
        flags = ["--parquet", files[0]]
    old = f"select a.label as region, sum(o.amount) as revenue from orders o join {relation} a on o.bill_id = a.aid group by a.label"
    new = f"select a.label as region, sum(o.amount) as revenue from orders o join {relation} a on o.ship_id = a.aid group by a.label"
    if mode == "valid":
        with reconstructed(case, old, new, *files) as (s, e):
            assert [b.values["aid"] for b in e.bases[relation]] == [88, 91]
            check_c(e.old, s.changed_facts, s.scale)
            check_c(e.new, s.changed_facts, s.scale)
            core.reconcile(s, e, queries=(bind_query(e.old.query), bind_query(e.new.query)))
        run = case.cli(*flags, out=case.out)
        assert run.returncode == 1 and not run.stderr and "Check C: passed\n" in run.stdout and case.out.exists()
        return
    case.queries(old, new)

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        dim = evidence.old.stages[0].operation
        if mode == "omit_other_side":
            dim.candidates = [b for b in dim.candidates if b.values["aid"] == 88]
        elif mode == "extra_unreferenced":
            unused_id = (relation, path.name, 2) if kind == "parquet" else (relation, 2)
            business = {} if kind == "parquet" else {"aid": 99}
            dim.candidates = [*dim.candidates, Base(unused_id, {"aid": 99, "label": "Unused"}, business=business)]
        elif mode == "corrupt_other_side_id":
            dim.candidates = [
                replace(b, identity=(*b.identity[:-1], 999)) if b.values["aid"] == 91 else b
                for b in dim.candidates
            ]
        else:
            dim.candidates = [
                replace(b, values={"aid": 91, "label": "Tampered"}) if b.values["aid"] == 91 else b
                for b in dim.candidates
            ]
        if mode in ("corrupt_other_side_id", "corrupt_other_side_value"):
            assert_only_c_fails(evidence.old, summary.old_contributions, summary)
        assert_only_c_fails(evidence.old, summary.old_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags],
        case.out, corrupt_phase2,
    )


def test_check_c_streams_overlapping_lookup_candidates_within_limit(case):
    competitors = 4097
    case.execute(f"""
        create or replace table orders as select 10 id, 1 bill_id, 1 ship_id, 50 amount;
        create or replace table addresses as
        select 1 customer, i priority, i::varchar as label from range({competitors}) t(i);
    """)
    sql = ("with d as (select * from addresses qualify row_number() over "
           "(partition by customer order by priority {}) = 1) "
           "select d.label as region, sum(o.amount) as revenue from orders o "
           "join d on o.{}=d.customer group by d.label")
    with reconstructed(case, sql.format("asc", "bill_id"), sql.format("desc", "ship_id")) as (s, e):
        assert s.changed_facts == {10} and len(e.bases["addresses"]) == competitors
        assert e.retained == competitors + 9
        lookups = prepare(e.old.query) + prepare(e.new.query)
        for trace in (e.old, e.new):
            check_c(trace, s.changed_facts, s.scale, lookups, limit=competitors + 1)
            with pytest.raises(ReplayError, match="^CHECK_C$"):
                check_c(trace, s.changed_facts, s.scale, lookups, limit=competitors)


def test_check_c_rejects_closed_snapshot_and_budget_limit(case, monkeypatch, capsys):
    s, e = reconstruct(case, SIMPLE, JOIN.format(""))
    for trace in (e.old, e.new):
        with pytest.raises(ReplayError, match="^CHECK_C$") as error:
            check_c(trace, s.changed_facts, s.scale)
        assert error.value.exit_code == 4
    same, empty = reconstruct(case, SIMPLE, SIMPLE)
    with pytest.raises(ReplayError, match="^CHECK_C$") as error:
        check_c(empty.old, same.changed_facts, same.scale)
    assert error.value.exit_code == 4

    with reconstructed(case, SIMPLE, JOIN.format("")) as (s, e):
        check_c(e.new, s.changed_facts, s.scale, limit=12)
        with pytest.raises(ReplayError, match="^CHECK_C$"):
            check_c(e.new, s.changed_facts, s.scale, limit=1)
        with pytest.raises(ReplayError, match="^CHECK_C$"):
            check_c(e.old, s.changed_facts, s.scale, limit=0)

    case.queries(SIMPLE, JOIN.format(""))

    def close_snapshot(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        evidence.old.query.snap.db.close()
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out)],
        case.out, close_snapshot,
    )


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
def test_check_c_rejects_malformed_lookup_metadata_with_replay_error(case, kind):
    relation, files = "addresses", ()
    if kind == "parquet":
        path = case.root / "addresses.parquet"
        with connect(str(case.db), read_only=True) as db:
            db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(path))
        relation = "parquet_addresses"
        files = (f"{relation}={path}",)
    new = JOIN.format("").replace("addresses", relation)
    with reconstructed(case, SIMPLE, new, *files) as (s, e):
        assert s.scale == 2
        valid_lookup = e.new.stages[0].operation.lookup
        malformed_cases = [
            [valid_lookup._replace(key=valid_lookup.key._replace(name=None))],
            [valid_lookup._replace(key=valid_lookup.key._replace(name=["customer"]))],
            [valid_lookup._replace(key=valid_lookup.key._replace(name=123))],
            [valid_lookup._replace(key=valid_lookup.key._replace(name="bad-col"))],
            [valid_lookup._replace(key=valid_lookup.key._replace(name="missing"))],
            [valid_lookup._replace(key=tuple(valid_lookup.key))],
            [valid_lookup._replace(fact_key=valid_lookup.fact_key._replace(name=None))],
            [valid_lookup._replace(fact_key=valid_lookup.fact_key._replace(name=["customer"]))],
            [valid_lookup._replace(fact_key=valid_lookup.fact_key._replace(name="missing"))],
            [valid_lookup._replace(fact_key=tuple(valid_lookup.fact_key))],
            [valid_lookup._replace(relation=[relation])],
            [valid_lookup._replace(relation=None)],
            [valid_lookup._replace(relation=123)],
            [valid_lookup._replace(relation="bad-rel")],
            [valid_lookup._replace(relation="missing")],
            [None],
            [tuple(valid_lookup)],
            relation,
            b"addresses",
            123,
        ]
        for trace in (e.old, e.new):
            for bad_lookups in malformed_cases:
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    check_c(trace, s.changed_facts, s.scale, lookups=bad_lookups)
                assert err.value.exit_code == 4
            for bad_scale in (-1, 0, 1, 3, 39, True, "2"):
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    check_c(trace, s.changed_facts, bad_scale)
                assert err.value.exit_code == 4
            for bad_changed in (None, [10], {True}):
                with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                    check_c(trace, bad_changed, s.scale)
                assert err.value.exit_code == 4
        bindings = bind_query(e.old.query), bind_query(e.new.query)
        for bad_scale in (0, 1):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                core.reconcile(s._replace(scale=bad_scale), e, queries=bindings)
            assert err.value.exit_code == 4

        class LookupSub(Lookup):
            pass

        class ColumnSub(Column):
            pass

        for bad_sub in (
            [LookupSub(*valid_lookup)],
            [valid_lookup._replace(key=ColumnSub(*valid_lookup.key))],
            [valid_lookup._replace(fact_key=ColumnSub(*valid_lookup.fact_key))],
        ):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                check_c(e.new, s.changed_facts, s.scale, lookups=bad_sub)
            assert err.value.exit_code == 4


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
@pytest.mark.parametrize("corruption", ["append_none", "append_none_empty", "prepend_none", "append_extra_row", "append_non_row"])
def test_check_c_rejects_extra_none_and_non_row_in_stage_rows(case, kind, corruption, monkeypatch, capsys):
    relation, flags = "addresses", []
    if kind == "parquet":
        path = case.root / "addresses.parquet"
        with connect(str(case.db), read_only=True) as db:
            db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(path))
        relation, flags = "parquet_addresses", ["--parquet", f"parquet_addresses={path}"]
    clause = "where o.amount > 100" if corruption == "append_none_empty" else ""
    case.queries(SIMPLE, JOIN.format(clause).replace("addresses", relation))

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        trace = evidence.new
        stage = trace.stages[-1]
        if corruption == "append_none":
            assert stage.rows
            stage.rows.append(None)
        elif corruption == "append_none_empty":
            assert stage.rows == []
            stage.rows.append(None)
        elif corruption == "prepend_none":
            stage.rows.insert(0, None)
        elif corruption == "append_extra_row":
            stage.rows.append(stage.rows[0])
        else:
            stage.rows.append("extra")
        assert_only_c_fails(trace, summary.new_contributions, summary)
        assert_only_c_fails(trace, summary.new_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags],
        case.out, corrupt_phase2,
    )


@pytest.mark.parametrize("corruption", ["extra_binding", "duplicate_fact_witness", "wrong_relation"])
def test_check_c_rejects_invalid_root_without_joins(case, corruption):
    case.execute("update orders set customer=1")
    with reconstructed(case, SIMPLE, JOIN.format("")) as (s, e):
        if corruption == "extra_binding":
            e.old.roots[0].bindings["a"] = e.bases["addresses"][0]
        elif corruption == "duplicate_fact_witness":
            e.bases["orders"][1].identity = e.bases["orders"][0].identity
        else:
            e.bases["orders"][0].identity = ("addresses", 0)
        assert_only_c_fails(e.old, s.old_contributions, s)


@pytest.mark.parametrize("matched", [True, False])
def test_check_c_rejects_candidate_from_wrong_relation(case, matched):
    old = SIMPLE.replace("group by", "where id < 0 group by")
    new = "with d as (select * from addresses where priority <> 2) " + JOIN.format("").replace("addresses a", "d a")
    with reconstructed(case, old, new) as (s, e):
        kept, rejected = e.bases["addresses"]
        candidate = kept if matched else rejected
        assert e.new.stages[0].matched(e.new.roots[0], candidate) is matched
        candidate.identity = ("orders", candidate.identity[-1])
        assert_only_c_fails(e.new, s.new_contributions, s)


@pytest.mark.parametrize("role", ["fact", "dimension"])
@pytest.mark.parametrize("kind,corruption", [
    (kind, corruption)
    for kind in ("duckdb", "parquet")
    for corruption in ("swapped", "relation", "negative", "true", "false", "non_integer", "list", "empty")
] + [("parquet", "filename")])
def test_check_c_rejects_invalid_physical_identity(case, role, kind, corruption, monkeypatch, capsys):
    old, new = SIMPLE, JOIN.format("")
    source = "orders" if role == "fact" else "addresses"
    relation, fact, flags = source, "orders.id", []
    path = case.root / "source.parquet"
    if kind == "parquet":
        order = "id" if role == "fact" else "priority"
        with connect(str(case.db), read_only=True) as db:
            db.sql(f"SELECT * FROM {source} ORDER BY {order}").write_parquet(str(path))
        relation = "parquet_" + source
        flags = ["--parquet", f"{relation}={path}"]
        old, new = old.replace(source, relation), new.replace(source, relation)
        if role == "fact":
            fact = f"{relation}.id"
    case.queries(old, new)

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        if role == "fact":
            trace, states = evidence.old, summary.old_contributions
            witness = trace.roots[0].bindings[trace.query.base]
        else:
            trace, states = evidence.new, summary.new_contributions
            index = 1 if corruption == "true" else 0
            witness = trace.stages[0].operation.candidates[index]
        identity = witness.identity
        row = identity[-1]
        assert identity == ((relation, path.name, row) if kind == "parquet" else (relation, row))
        witness.identity = {
            "swapped": (relation, row) if kind == "parquet" else (relation, path.name, row),
            "relation": ("other", *identity[1:]),
            "negative": (*identity[:-1], -1),
            "true": (*identity[:-1], True),
            "false": (*identity[:-1], False),
            "non_integer": (*identity[:-1], float(row)),
            "list": list(identity),
            "empty": (),
            "filename": (relation, str(path), row),
        }[corruption]
        assert_only_c_fails(trace, states, summary)
        return evidence

    monkeypatch.setattr(command, "run_phase2", corrupt_phase2)
    monkeypatch.setattr(sys, "argv", [
        "tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", fact,
        "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags,
    ])
    assert command.main() == 4
    out, err = capsys.readouterr()
    assert not err and out.endswith("CHECK_C\n")
    assert "Cohort" not in out and "Check C: passed" not in out
    assert not case.out.exists()


@pytest.mark.parametrize("kind", ["duckdb", "parquet"])
@pytest.mark.parametrize("target", ["binding", "binding_list", "parent", "outcome", "death",
                                    "terminal_binding", "terminal_parent", "partition", "winner"])
def test_check_c_rejects_invalid_recorded_identity(case, kind, target, monkeypatch, capsys):
    relation, flags = "addresses", []
    if kind == "parquet":
        path = case.root / "addresses.parquet"
        with connect(str(case.db), read_only=True) as db:
            db.sql("SELECT * FROM addresses ORDER BY priority").write_parquet(str(path))
        relation, flags = "parquet_addresses", ["--parquet", f"parquet_addresses={path}"]
    if target in ("partition", "winner"):
        new = (f"with d as (select * from {relation} qualify row_number() over "
               "(partition by customer order by priority desc)=1) "
               + JOIN.format("where o.id = 10").replace("addresses a", "d a"))
    else:
        new = JOIN.format("where a.priority = 1").replace("addresses", relation)
    case.queries(SIMPLE.replace("group by", "where id < 0 group by"), new)

    def wrong_key(key, convert):
        fact, source, (root, witness) = key
        return fact, source, (root, (*witness[:-1], convert(witness[-1])))

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        trace = evidence.new
        join, test = trace.stages
        terminal, = trace.terminal
        if target in ("binding", "binding_list", "terminal_binding"):
            row = terminal.row if target == "terminal_binding" else join.rows[0]
            base = row.bindings["a"]
            identity = base.identity
            invalid = list(identity) if target == "binding_list" else (*identity[:-1], bool(identity[-1]))
            altered = row._replace(bindings=row.bindings | {"a": replace(base, identity=invalid)})
            if target == "terminal_binding":
                trace.terminal[0] = terminal._replace(row=altered)
            else:
                join.rows[0] = altered
        elif target == "parent":
            row = test.rows[0]
            test.rows[0] = row._replace(parent=wrong_key(row.parent, bool))
        elif target == "terminal_parent":
            trace.terminal[0] = terminal._replace(row=terminal.row._replace(parent=wrong_key(terminal.row.parent, bool)))
        elif target == "outcome":
            key = join.rows[0].id
            test.outcomes[wrong_key(key, float)] = test.outcomes.pop(key)
        elif target == "death":
            key = join.rows[1].id
            test.deaths.remove(key)
            test.deaths.add(wrong_key(key, bool))
        elif target == "partition":
            rows = join.operation.partitions[1]
            base = rows[0]
            rows[0] = replace(base, identity=(*base.identity[:-1], True))
        else:
            winner, = join.operation.winners[1]
            join.operation.winners[1] = ((*winner[:-1], True),)
        check_b(trace, summary.new_contributions, summary.changed_facts)
        return evidence

    monkeypatch.setattr(command, "run_phase2", corrupt_phase2)
    monkeypatch.setattr(sys, "argv", [
        "tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
        "--by", "region", "--measure", "revenue", "--out", str(case.out), *flags,
    ])
    assert command.main() == 4
    out, err = capsys.readouterr()
    assert not err and out.endswith("CHECK_C\n")
    assert "Cohort" not in out and "Check C: passed" not in out
    assert not case.out.exists()


@pytest.mark.parametrize("subst", ["bool", "float"])
@pytest.mark.parametrize("target", [
    "root_stage", "stage_source", "child_stage", "child_binding_source",
    "child_parent_stage", "child_parent_witness", "outcome_stage", "outcome_witness",
    "death_stage", "death_witness", "terminal_stage", "terminal_parent_stage",
    "terminal_parent_witness", "terminal_binding_source", "base_filter_key",
    "base_rank_key", "dim_tests_key", "lookup_qualify",
])
def test_check_c_rejects_non_int_source_coordinates(case, subst, target, monkeypatch, capsys):
    case.execute("insert into orders(id, customer, region, amount, quantity) values (30, 3, 'b', 1.00, 1)")
    new = ("with d as (select * from addresses where priority >= 1 qualify row_number() over "
           "(partition by customer order by priority desc) = 1) "
           "select o.region, sum(o.amount) as revenue from orders o "
           "left join d a on o.customer = a.customer where o.id <= 20 group by o.region")
    case.queries(SIMPLE.replace("group by", "where id = 30 group by"), new)

    def bad_source(src):
        altered = src._replace(line=True) if subst == "bool" else src._replace(start=float(src.start))
        assert altered == src and hash(altered) == hash(src)
        return altered

    def bad_key_stage(key):
        fact, src, witnesses = key
        return fact, bad_source(src), witnesses

    def bad_key_witness(key):
        fact, src, (root, witness) = key
        return fact, src, (root, bad_source(witness))

    def corrupt_phase2(old, left, new, right, summary, limit):
        evidence = run_phase2(old, left, new, right, summary, limit)
        trace = evidence.new
        join, test = trace.stages
        dim = join.operation
        if target == "root_stage":
            trace.roots[0] = trace.roots[0]._replace(stage=bad_source(trace.roots[0].stage))
        elif target == "stage_source":
            test.source = bad_source(test.source)
        elif target == "child_stage":
            join.rows[0] = join.rows[0]._replace(stage=bad_source(join.rows[0].stage))
        elif target == "child_binding_source":
            row = test.rows[1]
            test.rows[1] = row._replace(bindings=row.bindings | {"a": bad_source(row.bindings["a"])})
        elif target == "child_parent_stage":
            test.rows[1] = test.rows[1]._replace(parent=bad_key_stage(test.rows[1].parent))
        elif target == "child_parent_witness":
            test.rows[1] = test.rows[1]._replace(parent=bad_key_witness(test.rows[1].parent))
        elif target == "outcome_stage":
            key = join.rows[1].id
            test.outcomes[bad_key_stage(key)] = test.outcomes.pop(key)
        elif target == "outcome_witness":
            key = join.rows[1].id
            test.outcomes[bad_key_witness(key)] = test.outcomes.pop(key)
        elif target == "death_stage":
            key = join.rows[2].id
            test.deaths.remove(key)
            test.deaths.add(bad_key_stage(key))
        elif target == "death_witness":
            key = join.rows[2].id
            test.deaths.remove(key)
            test.deaths.add(bad_key_witness(key))
        elif target == "terminal_stage":
            t = trace.terminal[1]
            trace.terminal[1] = t._replace(row=t.row._replace(stage=bad_source(t.row.stage)))
        elif target == "terminal_parent_stage":
            t = trace.terminal[1]
            trace.terminal[1] = t._replace(row=t.row._replace(parent=bad_key_stage(t.row.parent)))
        elif target == "terminal_parent_witness":
            t = trace.terminal[1]
            trace.terminal[1] = t._replace(row=t.row._replace(parent=bad_key_witness(t.row.parent)))
        elif target == "terminal_binding_source":
            t = trace.terminal[1]
            row = t.row
            trace.terminal[1] = t._replace(row=row._replace(bindings=row.bindings | {"a": bad_source(row.bindings["a"])}))
        elif target == "base_filter_key":
            cand = dim.candidates[0]
            span, = cand.filters
            cand.filters[bad_source(span)] = cand.filters.pop(span)
        elif target == "base_rank_key":
            cand = dim.candidates[0]
            span, = cand.ranks
            cand.ranks[bad_source(span)] = cand.ranks.pop(span)
        elif target == "dim_tests_key":
            span, = dim.tests
            dim.tests = {bad_source(span): dim.tests[span]}
        else:
            dim.lookup = dim.lookup._replace(qualify=bad_source(dim.lookup.qualify))
        assert_only_c_fails(trace, summary.new_contributions, summary)
        assert_only_c_fails(trace, summary.new_contributions, summary, left + right, limit)
        return evidence

    assert_cli_check_c_failure(
        monkeypatch, capsys,
        ["tieout", str(case.old), str(case.new), "--db", str(case.db), "--fact", "orders.id",
         "--by", "region", "--measure", "revenue", "--out", str(case.out)],
        case.out, corrupt_phase2,
    )


@pytest.mark.parametrize("same_key", [True, False])
def test_check_c_rejects_duplicate_physical_witness(case, same_key):
    if not same_key:
        case.execute("update addresses set customer=2 where priority=2")
    with reconstructed(case, SIMPLE.replace("group by", "where id < 0 group by"), JOIN.format("")) as (s, e):
        e.bases["addresses"][1].identity = e.bases["addresses"][0].identity
        assert (e.new.terminal[0].row.id == e.new.terminal[1].row.id) is same_key
        assert_only_c_fails(e.new, s.new_contributions, s)


@pytest.mark.parametrize("terminal_only", [False, True])
def test_check_c_rejects_duplicate_stage_identity_with_distinct_witnesses(case, terminal_only):
    with reconstructed(case, SIMPLE, JOIN.format("join addresses b on b.customer=o.customer")) as (s, e):
        t = e.new.terminal
        if terminal_only:
            t[2] = t[2]._replace(row=t[2].row._replace(bindings=t[2].row.bindings.copy()))
        t[2].row.bindings["a"] = t[2].row.bindings.pop("a")
        assert t[2].row.id == t[1].row.id
        assert_only_c_fails(e.new, s.new_contributions, s)


def test_million_order_snapshot_and_restricted_evidence(case, record_property):
    started = perf_counter()
    case.execute("""
        create or replace table orders as
        select i id, if(i < 100, i, 100 + i % 900) customer, 1 amount from range(1000000) t(i);
        create or replace table addresses as
        select k customer, n priority, if(k<100 and n=2, 'West', 'East') as label
        from range(1000) keys(k) cross join range(1,3) t(n) order by k, n;
        create table copies as select k from range(1000) keys(k) cross join range(2) order by k
    """)
    sql = """with d as (select * from addresses qualify row_number() over
        (partition by customer order by priority {})=1)
        select d.label as region, sum(o.amount) as revenue from orders o
        join copies c on c.k=o.customer join d on o.customer=d.customer group by d.label"""
    s, e = reconstruct(case, sql.format("asc"), sql.format("desc"))
    assert len(s.old_contributions) == len(s.new_contributions) == 1_000_000
    assert s.old_outputs == {"East": 2_000_000}
    assert s.new_outputs == {"East": 1_999_800, "West": 200}
    assert s.changed_facts == set(range(100)) and s.gross == 200 and s.net == 0
    assert [b.values["id"] for b in e.bases["orders"]] == list(range(100))
    assert [(b.values["customer"], b.values["priority"]) for b in e.bases["addresses"]] == [
        (k, rank) for k in range(100) for rank in (1, 2)
    ]
    assert [b.values["k"] for b in e.bases["copies"]] == [k for k in range(100) for _ in range(2)]
    for trace in (e.old, e.new):
        assert trace.stage_counts == [100, 200, 200] and len(trace.terminal) == 200
        ordinary, deduped = (stage.operation for stage in trace.stages)
        assert set(ordinary.partitions) == set(deduped.partitions) == set(range(100))
        assert all(len(rows) == 2 for dim in (ordinary, deduped) for rows in dim.partitions.values())
    assert e.retained == 2700 <= 32 * len(s.changed_facts)
    assert cli(case, s, 2700, timeout=None) == cli(case, s, 2699, True, timeout=None)
    elapsed = perf_counter() - started
    record_property("million_order_seconds", elapsed)
    print(f"Million-order verification ran in {elapsed:.2f} seconds")


def test_role_specific_keys_and_predicates(case):
    case.execute("""
        update addresses set label='O''Brien  East' where priority=1;
        update addresses set customer=2 where priority=2;
        update orders set quantity=3-customer, amount=-12.30;
        alter table orders alter id type hugeint;
        update orders set id='170141183460469231731687303715884105727' where id=10
    """)
    sql = """select {}.label as region, sum(o.amount) as revenue from orders o
        join addresses a on o.customer=a.customer join addresses b on o.quantity=b.customer
        where o.amount < -12.29 and a.label <> 'Other' and b.label is not null group by {}.label"""
    s, e = reconstruct(case, sql.format("a", "a"), sql.format("b", "b"))
    assert s.changed_facts == {2**127-1, 20}
    first, second, *_ = e.new.stages
    candidate = e.bases["addresses"][0]
    assert first.matched(e.new.roots[0], candidate) and not second.matched(first.rows[0], candidate)
    assert [t.origins(t.terminal[0])[0].column.alias for t in (e.old, e.new)] == ["a", "b"]
    changed = sql.format("b", "b").replace("a.label <> 'Other'", "a.label = 'O''Brien  East'")
    s, e = reconstruct(case, SIMPLE, changed)
    assert e.new.dropped == {20} and e.new.terminal[0].group == "W"
    cli(case, s)


@pytest.mark.parametrize("layout", ["duckdb", "parquet_dim", "parquet_both"])
@pytest.mark.parametrize("corruption", ["omit_losing_competitor", "omit_filtered_candidate", "forged_identity"])
def test_installed_cli_parquet_and_duckdb_check_c_exit_4(case, layout, corruption, monkeypatch):
    case.execute("""
        create or replace table orders(id int, customer int, region varchar, amount decimal(12,2));
        insert into orders values (10, 1, 'East', 40.00), (20, 2, 'South', 15.00);
        create or replace table addresses(aid int, customer int, label varchar, priority int);
        insert into addresses values (1, 1, 'East', 1), (2, 1, 'West', 2), (3, 1, 'FilteredOut', 0), (4, 2, 'South', 1);
    """)
    fact_rel, dim_rel, flags = "orders", "addresses", []
    ord_path, addr_path = case.root / "orders.parquet", case.root / "addresses.parquet"
    with connect(str(case.db), read_only=True) as db:
        if layout in ("parquet_dim", "parquet_both"):
            db.sql("SELECT * FROM addresses ORDER BY rowid").write_parquet(str(addr_path))
            dim_rel = "pq_addresses"
            flags.extend(["--parquet", f"{dim_rel}={addr_path}"])
        if layout == "parquet_both":
            db.sql("SELECT * FROM orders ORDER BY rowid").write_parquet(str(ord_path))
            fact_rel = "pq_orders"
            flags.extend(["--parquet", f"{fact_rel}={ord_path}"])

    tpl = (
        f"with picked as (select customer, label from {dim_rel} where priority >= 1 "
        "qualify row_number() over (partition by customer order by priority {order}) = 1) "
        f"select a.label as region, sum(o.amount) as revenue from {fact_rel} o "
        "join picked a on o.customer = a.customer group by a.label"
    )
    case.queries(tpl.format(order="asc"), tpl.format(order="desc"))
    fact_arg = f"{fact_rel}.id"

    valid = case.cli(*flags, fact=fact_arg, out="review.duckdb")
    assert valid.returncode == 1 and not valid.stderr, (valid.stdout, valid.stderr)
    assert valid.stdout.startswith("Phase 1 summary: changes detected\nCheck A: passed\n")
    assert "Check B: passed\nCheck C: passed\n" in valid.stdout and case.out.exists()
    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr
    expected_fact = (fact_rel, ord_path.name, 0) if layout == "parquet_both" else ("orders", 0)
    expected_dim0 = (dim_rel, addr_path.name, 0) if layout != "duckdb" else ("addresses", 0)
    assert f"physical_identity={expected_fact!r}" in shown.stdout
    assert f"physical_identity={expected_dim0!r}" in shown.stdout
    expected_phase1 = valid.stdout.split("Unexplained ")[0]
    case.out.unlink()

    hook = f"""
import tieout.cli as _cli

_real_run_phase2 = _cli.run_phase2

def _tampered_run_phase2(old, left, new, right, summary, limit=5_000_000):
    ev = _real_run_phase2(old, left, new, right, summary, limit)
    dim = ev.old.stages[0].operation
    mode = {corruption!r}
    if mode == "omit_losing_competitor":
        loser = next(b for b in dim.candidates if b.values["priority"] == 2)
        dim.candidates.remove(loser)
        dim.partitions[1].remove(loser)
    elif mode == "omit_filtered_candidate":
        dropped = next(b for b in dim.candidates if b.values["priority"] == 0)
        dim.candidates.remove(dropped)
    else:
        target = dim.candidates[0]
        target.identity = (*target.identity[:-1], 999999)
    return ev

_cli.run_phase2 = _tampered_run_phase2
"""
    (case.root / "sitecustomize.py").write_text(hook)
    existing = os.environ.get("PYTHONPATH")
    monkeypatch.setenv("PYTHONPATH", f"{case.root}{os.pathsep}{existing}" if existing else str(case.root))

    failed = case.cli(*flags, fact=fact_arg, out="review.duckdb")
    assert failed.returncode == 4 and not failed.stderr, (failed.stdout, failed.stderr)
    assert failed.stdout.startswith(expected_phase1)
    assert "\nMetadata " in failed.stdout and failed.stdout.endswith("\nCHECK_C\n")
    assert "Cohort" not in failed.stdout and "Unexplained" not in failed.stdout
    assert "Check B: passed" not in failed.stdout and "Check C: passed" not in failed.stdout
    assert not case.out.exists() and not list(case.root.glob(".tieout-*"))

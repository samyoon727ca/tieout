"""Real-path Phase 1, check A, exactness, and movement ledger tests (V01, V02, V08, V10)."""
from decimal import Decimal

import pytest
from conftest import SIMPLE

from tieout.core.frontend import Query
from tieout.core.phase1 import (
    ABSENT,
    Phase1Error,
    SideResult,
    State,
    check_a,
    common_scale,
    compare_sides,
    contribution_sql,
    execute_contributions,
    read_outputs,
    reassemble,
    run_phase1,
    summarize_phase1,
    to_units,
)
from tieout.core.preflight import prepare
from tieout.core.snapshot import snapshot


def run_cli(case, *extra, **kwargs):
    run = case.cli(*extra, **kwargs)
    assert run.returncode == 4 and run.stderr == "" and not case.out.exists(), (run.stdout, run.stderr)
    assert "Phase 1 summary (intermediate; checks B/C and reconciliation not implemented):" in run.stdout
    assert "Check A: passed\n" in run.stdout
    return run.stdout


def test_v01_self_diff_and_alias_rewrites(case):
    case.execute("""
        create or replace table orders(id int, customer int, region varchar, amount decimal(12,2));
        insert into orders values (-5, 1, 'East', -10.50), (0, 2, 'West', 25.00), (10, 3, NULL, NULL);
        create or replace table addresses(customer int, label varchar, updated int, priority int);
        insert into addresses values (1, 'East', 2, 1), (1, 'West', 1, 2), (2, 'West', 3, 1);
    """)
    old = ("with latest as (select customer as k, label as place from addresses where priority > 0 "
           "qualify row_number() over (partition by customer order by updated desc) = 1) "
           "select d.place as region, sum(o.amount) as revenue from orders o left join latest d on o.customer = d.k group by d.place")
    rewritten = ("with current_addr as (select customer as cid, label as reg from addresses where priority > 0 "
                 "qualify row_number() over (partition by customer order by updated desc) = 1) "
                 "select sum(ord.amount) as revenue, addr.reg as region from orders ord left outer join current_addr addr on addr.cid = ord.customer group by addr.reg")
    by_alias = "select o.region as area, sum(o.amount) as revenue from orders o group by area"
    for left, right, extra in ((SIMPLE, SIMPLE, ()), (old, old, ()), (old, rewritten, ()),
                               (SIMPLE.replace("region,", "region as area,"), by_alias, ("--by", "area"))):
        case.queries(left, right)
        out = run_cli(case, "--unit", "$", *extra)
        assert ": identical\n" in out and "Net $0.00\nGross $0.00\nChanged facts 0\nStructural-only facts 0\n" in out
        assert case.cli("--unit", "$", "--threads", "1", *extra, raw=True).stdout == case.cli("--unit", "$", "--threads", "4", *extra, raw=True).stdout


def test_v02_cancelling_equal_transfers_and_signed_gross(case):
    case.execute("""
        create or replace table orders(id int, customer int, region varchar, amount decimal(12,2));
        insert into orders values
            (1, 1, 'East', 100.50), (2, 2, 'East', 49.50), (3, 3, 'West', 70.00), (4, 4, 'West', 50.00),
            (5, 5, 'West', 30.00), (6, 6, 'East', 1000.00), (7, 7, 'West', 2000.00), (8, 8, 'North', -25.25);
        create or replace table addresses(customer int, label varchar, created int, updated int);
        insert into addresses values
            (1, 'East', 2, 1), (1, 'West', 1, 2), (2, 'East', 2, 1), (2, 'West', 1, 2), (3, 'West', 2, 1), (3, 'East', 1, 2),
            (4, 'West', 2, 1), (4, 'East', 1, 2), (5, 'West', 2, 1), (5, 'East', 1, 2), (6, 'East', 2, 2), (7, 'West', 2, 2),
            (8, 'North', 2, 1), (8, 'South', 1, 2);
    """)
    tpl = ("with addr as (select customer, label from addresses qualify row_number() over (partition by customer order by {col} desc) = 1) "
           "select a.label as region, sum(o.amount) as revenue from orders o join addr a on o.customer = a.customer {where} group by a.label")
    old_c, new_c = tpl.format(col="created", where="where o.id <= 7"), tpl.format(col="updated", where="where o.id <= 7")
    case.queries(old_c, new_c)
    with snapshot(case.args()) as snap:
        assert sorted(snap.db.execute(old_c).fetchall()) == sorted(snap.db.execute(new_c).fetchall())
    out = run_cli(case, "--unit", "$")
    assert ": changes detected\n" in out and "Net $0.00\nGross $300.00\nChanged facts 5\nStructural-only facts 0\n" in out
    assert "Group 'East' $0.00\nGroup 'West' $0.00\n" in out
    assert case.cli("--unit", "$", "--threads", "1", raw=True).stdout == case.cli("--unit", "$", "--threads", "4", raw=True).stdout

    case.queries(tpl.format(col="created", where=""), tpl.format(col="updated", where=""))
    signed = run_cli(case, "--unit", "$")
    assert "Net $0.00\nGross $325.25\nChanged facts 6\nStructural-only facts 0\n" in signed
    assert "Group 'North' +$25.25\nGroup 'South' -$25.25\n" in signed


def test_v08_null_zero_absence_fanout_and_count(case):
    case.execute("""
        create or replace table orders(id int, customer int, region varchar, amount decimal(12,2), alt decimal(12,2));
        insert into orders values (1, 1, 'East', 10.00, 10.00), (2, 2, 'East', 0.00, NULL), (3, 3, 'Ghost', NULL, NULL), (4, 4, NULL, NULL, NULL);
        create or replace table aux(customer int);
        insert into aux values (1), (2), (2), (3), (3);
    """)
    for old, new, expected in [
        ("select region, sum(amount) as revenue from orders where id = 1 group by region",
         "select region, sum(amount) as revenue from orders where id <= 2 group by region",
         "Net 0.00\nGross 0.00\nChanged facts 1\nStructural-only facts 1\n"),
        ("select region, sum(alt) as revenue from orders where id = 2 group by region",
         "select region, sum(amount) as revenue from orders where id = 2 group by region",
         "Net 0.00\nGross 0.00\nChanged facts 1\nStructural-only facts 1\n"),
        ("select region, sum(alt) as revenue from orders where id <= 2 group by region",
         "select region, sum(amount) as revenue from orders where id <= 2 group by region",
         "Net 0.00\nGross 0.00\nChanged facts 1\nStructural-only facts 1\n"),
        ("select region, sum(amount) as revenue from orders where id <= 3 group by region",
         "select region, sum(amount) as revenue from orders where id <= 2 group by region",
         "Net 0.00\nGross 0.00\nChanged facts 1\nStructural-only facts 1\n"),
        ("select region, sum(amount) as revenue from orders where id >= 3 group by region",
         "select region, sum(amount) as revenue from orders where id = 3 group by region",
         "Net 0.00\nGross 0.00\nChanged facts 1\nStructural-only facts 1\n"),
        ("select o.region, sum(o.amount) as revenue from orders o where o.id <= 3 group by o.region",
         "select o.region, sum(o.amount) as revenue from orders o join aux a on o.customer = a.customer where o.id <= 3 group by o.region",
         "Net 0.00\nGross 0.00\nChanged facts 2\nStructural-only facts 2\n"),
        ("select region, count(*) as revenue from orders where id <= 2 group by region",
         "select region, count(alt) as revenue from orders where id <= 2 group by region",
         "Net -1\nGross 1\nChanged facts 1\nStructural-only facts 0\n"),
        ("select region, count(alt) as revenue from orders where id = 1 group by region",
         "select region, count(alt) as revenue from orders where id <= 2 group by region",
         "Net 0\nGross 0\nChanged facts 1\nStructural-only facts 1\n"),
    ]:
        case.queries(old, new)
        out = run_cli(case)
        assert ": changes detected\n" in out and expected in out, out


def test_v10_n1_price_lookup_signed_scales_and_exactness(case):
    case.execute("""
        create or replace table orders(id int, sku int, region varchar, qty bigint, flat decimal(12,2), units int);
        insert into orders values (1, 10, 'East', 3, 12.00, 12), (2, 10, 'East', -2, -8.00, -8),
            (3, 20, NULL, 4, 10.00, 10), (4, 30, NULL, 0, 0.00, 0), (5, 99, '', 5, NULL, NULL), (6, 20, 'NULL', NULL, NULL, NULL);
        create or replace table prices(sku int, price decimal(9,4), active boolean);
        insert into prices values (10, 4.1250, true), (10, 9.9999, false), (20, -2.5000, true), (30, NULL, true);
    """)
    old = "select region, sum(flat) as revenue from orders group by region"
    new = ("with p as (select sku, price from prices where active = true) "
           "select o.region, sum(o.qty * p.price) as revenue from orders o left join p on o.sku = p.sku group by o.region")
    case.queries(old, new)
    out = run_cli(case, "--unit", "$")
    assert ": changes detected\n" in out and "Net -$19.8750\nGross $20.6250\nChanged facts 4\nStructural-only facts 1\n" in out
    assert "Group '' $0.0000\nGroup 'East' +$0.1250\nGroup 'NULL' $0.0000\nGroup NULL -$20.0000\n" in out
    case.queries("select region, sum(units) as revenue from orders group by region", new)
    assert "Net -$19.8750\nGross $20.6250\n" in run_cli(case, "--unit", "$")

    case.execute("""
        create or replace table orders(id int, sku int, region varchar, qty bigint);
        insert into orders values (1, 1, 'E', 1000000000000000000);
        create or replace table prices(sku int, price decimal(19,2));
        insert into prices values (1, 12345678901234567.89);
    """)
    big = "select o.region, sum(o.qty * p.price) as revenue from orders o join prices p on o.sku = p.sku group by o.region"
    case.queries(big, big)
    with snapshot(case.args()) as snap:
        q = Query(big, "old", snap, case.args())
        summary = run_phase1(q, prepare(q), q, prepare(q))
        assert summary.old_outputs == {"E": 1234567890123456789000000000000000000} and summary.identical

    case.execute("create or replace table orders(id int, region varchar, amount hugeint);"
                 "insert into orders values (1, 'E', '170141183460469231731687303715884105727'), (2, 'E', 1);")
    case.queries(SIMPLE, SIMPLE)
    assert case.reject(4) == "OVERFLOW\n"
    case.execute("create or replace table orders(id int, region varchar, amount decimal(38,2));"
                 "insert into orders values (1, 'E', 999999999999999999999999999999999999.99), (2, 'E', 999999999999999999999999999999999999.99);")
    assert case.reject(4) == "OVERFLOW\n"

    for val, sc, code in [
        (Decimal("1.235"), 2, "ROUNDING"), (Decimal("1.230"), 2, "ROUNDING"), (1.5, 2, "PROMOTION"), (True, 0, "PROMOTION"),
        ("1", 0, "PROMOTION"), (Decimal("NaN"), 2, "PROMOTION"), (Decimal("Infinity"), 2, "PROMOTION"), (1, -1, "SCALE"), (1, 39, "SCALE"),
    ]:
        with pytest.raises(Phase1Error, match=f"^{code}$"):
            to_units(val, sc)
    for args, code in [
        (("sum", "DOUBLE", "sum", "INTEGER"), "PROMOTION"), (("sum", "UBIGINT", "sum", "INTEGER"), "PROMOTION"),
        (("sum", "INTEGER", "count", "BIGINT"), "PROMOTION"), (("sum", "DECIMAL(39,2)", "sum", "INTEGER"), "SCALE"),
        (("sum", "DECIMAL(5,6)", "sum", "INTEGER"), "SCALE"), (("count", "DECIMAL(5,2)", "count", "BIGINT"), "SCALE"),
    ]:
        with pytest.raises(Phase1Error, match=f"^{code}$"):
            common_scale(*args)


def test_check_a_real_duckdb_negative_and_invariants(case):
    case.execute("create or replace table orders(id int, region varchar, amount decimal(12,2));"
                 "insert into orders values (0, 'E', 10.00), (1, 'E', 5.00), (2, 'N', NULL);")
    with snapshot(case.args()) as snap:
        q = Query(SIMPLE, "old", snap, case.args())
        orig = read_outputs(snap.db, q.sql, "sum", 2, q.group_index, q.measure_index)
        good = execute_contributions(snap.db, contribution_sql(q, prepare(q)), "sum", 2)
        assert all(type(fid) is int for fid, _ in good)
        check_a(orig, good, "sum")
        for wrong_sql in [
            "select id, region, count(*), count(amount), sum(amount) from orders where id > 0 group by id, region",
            "select id, region, count(*), count(amount), sum(amount) + 1 from orders group by id, region",
            "select id, region, count(*), count(*), coalesce(sum(amount), 0) from orders group by id, region",
        ]:
            with pytest.raises(Phase1Error, match="^CHECK_A$"):
                check_a(orig, execute_contributions(snap.db, wrong_sql, "sum", 2), "sum")
        with pytest.raises(Phase1Error, match="^NULL_FACT_ID$"):
            execute_contributions(snap.db, "select NULL::int, region, count(*), count(amount), sum(amount) from orders group by region", "sum", 2)
        with pytest.raises(Phase1Error, match="^DUPLICATE_CONTRIBUTION_KEY$"):
            execute_contributions(snap.db, "select id, region, 1, 1, amount from orders where id = 0 union all select id, region, 1, 1, amount from orders where id = 0", "sum", 2)
        with pytest.raises(Phase1Error, match="^DUPLICATE_OUTPUT_KEY$"):
            read_outputs(snap.db, "select 'E'::varchar, 10.00::decimal(12,2) union all select 'E'::varchar, 5.00::decimal(12,2)", "sum", 2)

    base = SideResult({"E": 100}, {(1, "E"): State(True, 1, 1, 100)})
    diverged = SideResult({"E": 200}, {(1, "E"): State(True, 1, 1, 100)})
    with pytest.raises(Phase1Error, match="^CHECK_A$"):
        compare_sides(base, diverged, "sum", 2)
    with pytest.raises(Phase1Error, match="^OUTPUT_DIVERGENCE$"):
        summarize_phase1(base, diverged, 2)
    with pytest.raises(Phase1Error, match="^NULL_FACT_ID$"):
        reassemble({(None, "E"): State(True, 1, 1, 100)}, "sum")  # type: ignore[dict-item]
    with pytest.raises(Phase1Error, match="^NULL_FACT_ID$"):
        summarize_phase1(base, SideResult({"E": 100}, {(True, "E"): State(True, 1, 1, 100)}), 2)
    structural = compare_sides(SideResult({"E": 0}, {(1, "E"): State(True, 1, 1, 0)}), SideResult({"E": 0}, {(1, "E"): State(True, 2, 2, 0)}), "sum", 2)
    assert structural.outputs_equal and not structural.identical and structural.structural_only_facts == frozenset({1}) and ABSENT == State(False, 0, 0, None)

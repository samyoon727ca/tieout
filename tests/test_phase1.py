"""Real-path Phase 1, check A, exactness, and movement ledger tests (V01, V02, V08, V10)."""
import json
from decimal import Decimal

import pytest
from conftest import SIMPLE
from test_reconcile import compare_threads

from tieout.core import phase1 as p1
from tieout.core.frontend import Query
from tieout.core.phase1 import Phase1Error, SideResult, State
from tieout.core.preflight import prepare
from tieout.core.snapshot import snapshot


def run_cli(case, *extra, status=1, **kwargs):
    run = case.cli(*extra, **kwargs)
    assert run.returncode == status and run.stderr == "" and not case.out.exists(), (run.stdout, run.stderr)
    assert "Phase 1 summary:" in run.stdout
    assert "Check A: passed\n" in run.stdout and "Check B: passed\nCheck C: passed\n" in run.stdout
    return run.stdout


def test_v01_self_diff_and_alias_rewrites(case):
    case.execute("create or replace table orders(id int, customer int, region varchar, amount decimal(12,2));"
                 "insert into orders values (-5, 1, 'East', -10.50), (0, 2, 'West', 25.00), (10, 3, NULL, NULL);"
                 "create or replace table addresses(customer int, label varchar, updated int, priority int);"
                 "insert into addresses values (1, 'East', 2, 1), (1, 'West', 1, 2), (2, 'West', 3, 1);")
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
        out = run_cli(case, "--unit", "$", *extra, status=0)
        assert out.startswith("Phase 1 summary: identical\nCheck A: passed\nGrouped output: identical\n")
        assert "Net $0.00\nGross $0.00\nChanged facts 0\nStructural-only facts 0\n" in out
        for threads in ("1", "4"):
            assert run_cli(case, "--unit", "$", "--threads", threads, *extra, status=0) == out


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
    assert out.count("\nCohort ") == 1 and "Offset:" not in out
    assert "Cohort 1: gross $300.00 facts=5 shape=transfer_1_to_1 vector 'East' $0.00, 'West' $0.00" in out
    assert ("Grouped output: identical\n"
            "Group 'East' $1,150.00 → $1,150.00 (delta $0.00)\n"
            "Group 'West' $2,150.00 → $2,150.00 (delta $0.00)\n") in out
    for threads in ("1", "4"):
        assert run_cli(case, "--unit", "$", "--threads", threads) == out

    case.queries(tpl.format(col="created", where=""), tpl.format(col="updated", where=""))
    signed = run_cli(case, "--unit", "$")
    assert "Net $0.00\nGross $325.25\nChanged facts 6\nStructural-only facts 0\n" in signed
    assert ("Group 'North' -$25.25 → absent (delta +$25.25)\n"
            "Group 'South' absent → -$25.25 (delta -$25.25)\n") in signed
    assert "->" not in signed and "vector 'East' $0.00, 'North' +$25.25, 'South' -$25.25, 'West' $0.00" in signed


def test_v08_null_zero_absence_fanout_and_count(case):
    case.execute("create or replace table orders(id int, customer int, region varchar, amount decimal(12,2), alt decimal(12,2));"
                 "insert into orders values (1, 1, 'East', 10.00, 10.00), (2, 2, 'East', 0.00, NULL), (3, 3, 'Ghost', NULL, NULL), (4, 4, NULL, NULL, NULL);"
                 "create or replace table aux(customer int); insert into aux values (1), (2), (2), (3), (3);")
    q = "select region, {} as revenue from orders where {} group by region"
    s1 = "Net 0.00\nGross 0.00\nChanged facts 1\nStructural-only facts 1\n"
    for old, new, expected in [
        (q.format("sum(amount)", "id = 1"), q.format("sum(amount)", "id <= 2"), s1),
        (q.format("sum(alt)", "id = 2"), q.format("sum(amount)", "id = 2"), s1),
        (q.format("sum(alt)", "id <= 2"), q.format("sum(amount)", "id <= 2"), s1),
        (q.format("sum(amount)", "id <= 3"), q.format("sum(amount)", "id <= 2"), s1),
        (q.format("sum(amount)", "id >= 3"), q.format("sum(amount)", "id = 3"), s1),
        ("select o.region, sum(o.amount) as revenue from orders o where o.id <= 3 group by o.region",
         "select o.region, sum(o.amount) as revenue from orders o join aux a on o.customer = a.customer where o.id <= 3 group by o.region",
         "Net 0.00\nGross 0.00\nChanged facts 2\nStructural-only facts 2\n"),
        (q.format("count(*)", "id <= 2"), q.format("count(alt)", "id <= 2"), "Net -1\nGross 1\nChanged facts 1\nStructural-only facts 0\n"),
        (q.format("count(alt)", "id = 1"), q.format("count(alt)", "id <= 2"), "Net 0\nGross 0\nChanged facts 1\nStructural-only facts 1\n"),
    ]:
        case.queries(old, new)
        out = run_cli(case)
        assert ": changes detected\n" in out and expected in out, out


def test_group_output_verdict_distinguishes_zero_gross_reports(case):
    case.execute("create or replace table orders(id int, region varchar, amount int);"
                 "insert into orders values (1, 'East', 0), (2, 'East', 10)")
    query = "select region, sum(amount) as revenue from orders where {} group by region"
    reports = []
    for old, new, equal, transition, states in (
        ("id <= 2", "id = 2", True, "10 → 10", [[True, 10], [True, 10]]),
        ("id <= 1", "id = 3", False, "0 → absent", [[True, 0], [False, None]]),
    ):
        case.queries(query.format(old), query.format(new))
        status, report, stderr, tables, _ = compare_threads(case)
        assert status == 1 and stderr == b""
        verdict = "identical" if equal else "differs"
        assert report.startswith((
            "Phase 1 summary: changes detected\nCheck A: passed\n"
            f"Grouped output: {verdict}\nGroup 'East' {transition} (delta 0)\n"
            "Net 0\nGross 0\nChanged facts 1\nStructural-only facts 1\n"
        ).encode())
        meta = dict(tables["meta"])
        assert json.loads(meta["schema_version"]) == 5
        assert json.loads(meta["summary"]) == {
            "gross": 0, "net": 0, "changed_facts": 1, "groups": [["East", 0]],
            "outputs_equal": equal, "group_transitions": [["East", *states]],
        }
        reports.append(report)
    assert reports[0] != reports[1]


def test_group_output_transitions_preserve_null_and_presence(case):
    case.execute("""create or replace table orders(id int, region varchar, amount decimal(12,2), alt decimal(12,2));
                    insert into orders values (1, 'Changed', NULL, 0), (2, 'NULL', NULL, NULL),
                        (3, NULL, NULL, NULL), (4, 'Added', 0, 0)""")
    query = "select region, sum({}) as revenue from orders where {} group by region"
    case.queries(query.format("amount", "id <= 3"), query.format("alt", "id <> 3"))
    status, report, stderr, tables, _ = compare_threads(case, "--unit", "$")
    assert status == 1 and stderr == b""
    assert (
        "Grouped output: differs\n"
        "Group 'Added' absent → $0.00 (delta $0.00)\n"
        "Group 'Changed' NULL → $0.00 (delta $0.00)\n"
        "Group 'NULL' NULL → NULL (delta $0.00)\n"
        "Group NULL NULL → absent (delta $0.00)\n"
        "Net $0.00\nGross $0.00\nChanged facts 3\nStructural-only facts 3\n"
    ).encode() in report
    meta = dict(tables["meta"])
    assert json.loads(meta["schema_version"]) == 5
    assert json.loads(meta["summary"]) == {
        "gross": 0, "net": 0, "changed_facts": 3, "outputs_equal": False,
        "groups": [["Added", 0], ["Changed", 0], ["NULL", 0], [None, 0]],
        "group_transitions": [
            ["Added", [False, None], [True, 0]],
            ["Changed", [True, None], [True, 0]],
            ["NULL", [True, None], [True, None]],
            [None, [True, None], [False, None]],
        ],
    }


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
    assert ("Group '' NULL → NULL (delta $0.0000)\n"
            "Group 'East' $4.0000 → $4.1250 (delta +$0.1250)\n"
            "Group 'NULL' NULL → NULL (delta $0.0000)\n"
            "Group NULL $10.0000 → -$10.0000 (delta -$20.0000)\n") in out
    case.queries("select region, sum(units) as revenue from orders group by region", new)
    assert "Net -$19.8750\nGross $20.6250\n" in run_cli(case, "--unit", "$")

    case.execute("create or replace table orders(id int, sku int, region varchar, qty bigint); insert into orders values (1, 1, 'E', 1000000000000000000);"
                 "create or replace table prices(sku int, price decimal(19,2)); insert into prices values (1, 12345678901234567.89);")
    big = "select o.region, sum(o.qty * p.price) as revenue from orders o join prices p on o.sku = p.sku group by o.region"
    case.queries(big, big)
    with snapshot(case.args()) as snap:
        q = Query(big, "old", snap, case.args())
        summary = p1.run_phase1(q, prepare(q), q, prepare(q))
        assert summary.old_outputs == {"E": 1234567890123456789000000000000000000} and summary.identical

    case.execute("create or replace table orders(id int, region varchar, amount hugeint);"
                 "insert into orders values (1, 'E', '170141183460469231731687303715884105727'), (2, 'E', 1);")
    case.queries(SIMPLE, SIMPLE)
    assert case.reject(4) == "OVERFLOW\n"
    for val in ("999999999999999999999999999999999999.99", "600000000000000000000000000000000000.00",
                "-600000000000000000000000000000000000.00", "500000000000000000000000000000000000.00"):
        case.execute(f"create or replace table orders(id int, region varchar, amount decimal(38,2));"
                     f"insert into orders values (1, 'E', {val}), (2, 'E', {val});")
        assert case.reject(4) == "OVERFLOW\n"
    case.execute("create or replace table orders(id int, gate int, region varchar, amount decimal(38,2));"
                 "insert into orders values (1, 1, 'E', 600000000000000000000000000000000000.00), (2, 2, 'E', -600000000000000000000000000000000000.00);"
                 "create or replace table gates(k int); insert into gates values (1), (1), (2);")
    fan = "select o.region, sum(o.amount) as revenue from orders o join gates g on o.gate = g.k group by o.region"
    case.queries(fan, fan)
    assert case.reject(4) == "OVERFLOW\n"
    case.execute("create or replace table orders(id int, region varchar, amount decimal(38,2), alt decimal(12,4));"
                 "insert into orders values (1, 'E', 500000000000000000000000000000000000.00, -0.0001),"
                 " (2, 'E', 499999999999999999999999999999999999.99, 0.0000), (3, 'W', -999999999999999999999999999999999999.99, 0.0000);")
    case.queries(SIMPLE, "select region, sum(alt) as revenue from orders group by region")
    assert "Net -0.0001\nGross 1,999,999,999,999,999,999,999,999,999,999,999,999.9801\n" in run_cli(case)

    for val, sc, code in [
        (Decimal("1.235"), 2, "ROUNDING"), (Decimal("1.230"), 2, "ROUNDING"), (1.5, 2, "PROMOTION"), (True, 0, "PROMOTION"),
        ("1", 0, "PROMOTION"), (Decimal("NaN"), 2, "PROMOTION"), (Decimal("Infinity"), 2, "PROMOTION"), (1, -1, "SCALE"), (1, 39, "SCALE"),
    ]:
        with pytest.raises(Phase1Error, match=f"^{code}$"):
            p1.to_units(val, sc)
    for args, code in [
        (("sum", "DOUBLE", "sum", "INTEGER"), "PROMOTION"), (("sum", "UBIGINT", "sum", "INTEGER"), "PROMOTION"),
        (("sum", "INTEGER", "count", "BIGINT"), "PROMOTION"), (("sum", "DECIMAL(39,2)", "sum", "INTEGER"), "SCALE"),
        (("sum", "DECIMAL(5,6)", "sum", "INTEGER"), "SCALE"), (("count", "DECIMAL(5,2)", "count", "BIGINT"), "SCALE"),
    ]:
        with pytest.raises(Phase1Error, match=f"^{code}$"):
            p1.common_scale(*args)


def test_multi_group_fact_gross_sums_same_sign_movements(case):
    case.execute("create or replace table orders(id int, gate int, amount decimal(12,2));"
                 "insert into orders values (1, 10, 10.00), (2, 20, 15.00);"
                 "create or replace table tags(k int, region varchar, version int);"
                 "insert into tags values (10,'East',1),(10,'West',1),(20,'East',1),(20,'West',1),(20,'West',1),"
                 "(10,'East',2),(10,'North',2),(10,'North',2),(10,'South',2),(20,'North',2);")
    tpl = "with t as (select k, region from tags where version = {}) select t.region, sum(o.amount) as revenue from orders o join t on o.gate = t.k group by t.region"
    old, new = tpl.format(1), tpl.format(2)
    case.queries(old, new)
    with snapshot(case.args()) as snap:
        oq, nq = Query(old, "old", snap, case.args()), Query(new, "new", snap, case.args())
        s = p1.run_phase1(oq, prepare(oq), nq, prepare(nq))
    assert s.old_contributions == {(1, "East"): State(True, 1, 1, 1000), (1, "West"): State(True, 1, 1, 1000), (2, "East"): State(True, 1, 1, 1500), (2, "West"): State(True, 2, 2, 3000)}
    assert s.new_contributions == {(1, "East"): State(True, 1, 1, 1000), (1, "North"): State(True, 2, 2, 2000), (1, "South"): State(True, 1, 1, 1000), (2, "North"): State(True, 1, 1, 1500)}
    assert s.fact_gross == {1: 3000, 2: 4500} and s.group_deltas == {"East": -1500, "North": 3500, "South": 1000, "West": -4000} and (s.net, s.gross) == (-1000, 7500)
    assert "Net -$10.00\nGross $75.00\nChanged facts 2\nStructural-only facts 0\n" in run_cli(case, "--unit", "$")


def test_check_a_real_duckdb_negative_and_invariants(case):
    case.execute("create or replace table orders(id int, region varchar, amount decimal(12,2));"
                 "insert into orders values (0, 'E', 10.00), (1, 'E', 5.00), (2, 'N', NULL);")
    with snapshot(case.args()) as snap:
        q = Query(SIMPLE, "old", snap, case.args())
        orig = p1.read_outputs(snap.db, q.sql, "sum", 2, q.group_index, q.measure_index)
        good = p1.execute_contributions(snap.db, p1.contribution_sql(q, prepare(q)), "sum", 2)
        assert all(type(fid) is int for fid, _ in good)
        p1.check_a(orig, good, "sum")
        for wrong_sql in [
            "select id, region, count(*), count(amount), sum(amount) from orders where id > 0 group by id, region",
            "select id, region, count(*), count(amount), sum(amount) + 1 from orders group by id, region",
            "select id, region, count(*), count(*), coalesce(sum(amount), 0) from orders group by id, region",
        ]:
            with pytest.raises(Phase1Error, match="^CHECK_A$"):
                p1.check_a(orig, p1.execute_contributions(snap.db, wrong_sql, "sum", 2), "sum")
        with pytest.raises(Phase1Error, match="^NULL_FACT_ID$"):
            p1.execute_contributions(snap.db, "select NULL::int, region, count(*), count(amount), sum(amount) from orders group by region", "sum", 2)
        with pytest.raises(Phase1Error, match="^DUPLICATE_CONTRIBUTION_KEY$"):
            p1.execute_contributions(snap.db, "select id, region, 1, 1, amount from orders where id = 0 union all select id, region, 1, 1, amount from orders where id = 0", "sum", 2)
        with pytest.raises(Phase1Error, match="^DUPLICATE_OUTPUT_KEY$"):
            p1.read_outputs(snap.db, "select 'E'::varchar, 10.00::decimal(12,2) union all select 'E'::varchar, 5.00::decimal(12,2)", "sum", 2)

    base = SideResult({"E": 100}, {(1, "E"): State(True, 1, 1, 100)})
    diverged = SideResult({"E": 200}, {(1, "E"): State(True, 1, 1, 100)})
    with pytest.raises(Phase1Error, match="^CHECK_A$"):
        p1.compare_sides(base, diverged, "sum", 2)
    with pytest.raises(Phase1Error, match="^OUTPUT_DIVERGENCE$"):
        p1.summarize_phase1(base, diverged, 2)
    with pytest.raises(Phase1Error, match="^NULL_FACT_ID$"):
        p1.reassemble({(None, "E"): State(True, 1, 1, 100)}, "sum")  # type: ignore[dict-item]
    with pytest.raises(Phase1Error, match="^NULL_FACT_ID$"):
        p1.summarize_phase1(base, SideResult({"E": 100}, {(True, "E"): State(True, 1, 1, 100)}), 2)
    structural = p1.compare_sides(SideResult({"E": 0}, {(1, "E"): State(True, 1, 1, 0)}), SideResult({"E": 0}, {(1, "E"): State(True, 2, 2, 0)}), "sum", 2)
    assert structural.outputs_equal and not structural.identical and structural.structural_only_facts == frozenset({1}) and p1.ABSENT == State(False, 0, 0, None)

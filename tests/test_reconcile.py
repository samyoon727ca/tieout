"""Installed-CLI and core tests for cohorts, offsets, reconciliation, artifacts, and show."""
import json

import pytest
from conftest import SIMPLE
from test_replay import reconstruct

from tieout.core import reconcile as core
from tieout.core.phase1 import Phase1Summary, State
from tieout.core.snapshot import connect


def dump_artifact(path):
    keys = {"meta": "key", "sources": "side, source_id", "cohort": "cohort_id", "fact_delta": "fact_id", "evidence": "fact_id", "partitions": "partition_id"}
    with connect(str(path), read_only=True) as db:
        return {table: db.execute(f"SELECT * FROM {table} ORDER BY {key}").fetchall() for table, key in keys.items()}


def test_v07_billing_shipping_role_swap_identical_witnesses(case):
    case.execute("""
        create or replace table orders(id int, bill_id int, ship_id int, customer int, amount decimal(12,2));
        insert into orders values (10, 88, 91, 1, 120.00), (20, 88, 91, 1, 80.00);
        create or replace table addresses(aid int, customer int, role varchar, label varchar);
        insert into addresses values (88, 1, 'billing', 'East'), (91, 1, 'shipping', 'West');
    """)
    tpl = ("select {0}.label as region, sum(o.amount) as revenue from orders o "
           "left join addresses bill on o.{1}_id=bill.aid left join addresses ship on o.{2}_id=ship.aid group by {0}.label")
    case.queries(tpl.format("bill", "bill", "ship"), tpl.format("ship", "bill", "ship"))
    run = case.cli("--unit", "$", out="review.duckdb")
    assert run.returncode == 1 and not run.stderr and case.out.exists()
    assert "Net $0.00\nGross $200.00\nChanged facts 2\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in run.stdout
    assert "Cohort 1: gross $200.00 facts=2 shape=transfer_1_to_1 transfer 'East' -> 'West'" in run.stdout
    assert "ORIGIN_CHANGE(group," in run.stdout and "WITNESS_DIFF" not in run.stdout
    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr
    assert all(text in shown.stdout for text in ("Side old:", "Side new:", "'bill.label'", "'ship.label'"))
    assert "('addresses', 0)" in shown.stdout and "('addresses', 1)" in shown.stdout

    case.execute("update orders set ship_id=NULL where id=20")  # Swap a surviving witness with a LEFT miss too.
    cte = ("with b as (select * from addresses where {}), s as (select * from addresses where {}) "
           "select a.label as region, sum(o.amount) as revenue from orders o join {} a on o.customer=a.customer "
           "join {} other on o.customer=other.customer group by a.label")
    bill, ship = "role='billing'", "role='shipping'"
    for old, new in [(tpl.format("bill", "bill", "ship"), tpl.format("bill", "ship", "bill")),
                     (cte.format(bill, ship, "b", "s"), cte.format(bill, ship, "s", "b")),
                     (cte.format(bill, ship, "b", "s"), cte.format(ship, bill, "b", "s")),
                     (cte.format("aid<=88", "aid<=91", "b", "s"), cte.format("aid<=91", "aid<=88", "b", "s"))]:
        case.queries(old, new)
        swap = case.cli("--unit", "$")
        assert swap.returncode == 1 and not swap.stderr and "Gross $200.00" in swap.stdout
        assert "ORIGIN_CHANGE(group," in swap.stdout and "WITNESS_DIFF" not in swap.stdout
    old = tpl.format("bill", "bill", "ship").replace("sum(o.amount)", "count(*)")
    case.queries(old, old.replace(" bill ", " addr ").replace("bill.", "addr.").replace("count(*)", "count(o.ship_id)"))
    renamed = case.cli()
    assert renamed.returncode == 1 and "ORIGIN_CHANGE(measure," in renamed.stdout and "ORIGIN_CHANGE(group," not in renamed.stdout


def test_v12_one_to_many_without_invented_transfer(case):
    case.execute("""
        create or replace table orders(id int, customer int, region varchar, amount decimal(12,2));
        insert into orders values (10, 1, 'East', 10.00);
        create or replace table splits(customer int, label varchar);
        insert into splits values (1, 'North'), (1, 'South');
    """)
    new = "select s.label as region, sum(o.amount) as revenue from orders o join splits s on o.customer = s.customer group by s.label"
    case.queries(SIMPLE, new)
    run = case.cli("--unit", "$")
    assert run.returncode == 1 and not run.stderr
    assert "shape=one_to_many vector 'East' -$10.00, 'North' +$10.00, 'South' +$10.00" in run.stdout
    assert "->" not in run.stdout


def test_v17_thousand_facts_single_cohort(case):
    case.execute("""
        create or replace table orders as
        select i + 1000 as id, i + 1 as customer, cast((i + 1) * 1.25 as decimal(12,2)) as amount from range(1050) t(i);
        create or replace table addresses as
        select id - 999 as customer, id * 10 + n as aid, if(n = 1, 'East', 'West') as label,
               timestamp '2025-01-01 00:00:00' + interval (id * 2 + (2 - n)) minute as created_at,
               timestamp '2025-01-01 00:00:00' + interval (id * 2 + n) minute as updated_at
        from orders cross join range(1, 3) t(n);
    """)
    tpl = ("with a as (select customer, label from addresses where aid > 0 qualify row_number() over (partition by customer order by {} desc)=1) "
           "select a.label as region, sum(o.amount) as revenue from orders o join a on o.customer=a.customer group by a.label")
    case.queries(tpl.format("created_at"), tpl.format("updated_at"))
    run = case.cli("--unit", "$", out="review.duckdb")
    assert run.returncode == 1 and not run.stderr
    assert "Changed facts 1050\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in run.stdout
    assert "Cohort 1:" in run.stdout and "facts=1050" in run.stdout and "Cohort 2:" not in run.stdout
    tables = dump_artifact(case.out)
    assert len(tables["cohort"]) == 1 and tables["cohort"][0][2] == 1050
    assert len(tables["fact_delta"]) == len(tables["evidence"]) == 1050
    sig = tables["cohort"][0][4]
    for forbidden in ("1000", "2049", "1.25", "East", "West", "2025-01-01"):
        assert forbidden not in sig
    assert "WITNESS_DIFF" in sig and "ORIGIN_CHANGE" not in sig

    # All facts now share one large partition, including a harmless tie and a filtered row.
    case.out.unlink()
    case.execute("""update orders set customer=1;
        create or replace table addresses as select 1 customer, i aid, if(i<128,'E','W') as label,
        i<128 as created_at, i>=128 as updated_at from range(256) t(i)""")
    assert case.cli(out=case.out).returncode == 1
    tables = dump_artifact(case.out)
    assert len(tables["partitions"]) == 2 and len(tables["evidence"]) == 1050
    for _, events in tables["partitions"]:
        assert events.count('"Competitor"') == 255 and events.count('"Filtered"') == 1
    assert all(data.count('["addresses",') == 4 for _, data in tables["evidence"])
    assert case.show(1000).stdout.count("Competitor:") == 510
    with connect(str(case.out)) as db:
        db.execute("DELETE FROM partitions")
    assert case.show(1000).stderr == "INVALID_ARTIFACT\n"


def test_offsets_sorting_and_exit_codes(case):
    case.execute("""
        create or replace table orders(id int, customer int, region varchar, amount decimal(12,2), status varchar);
        insert into orders values (1, 1, 'North', 25.00, NULL), (2, 2, 'North', 25.00, 'ok'), (3, 3, 'South', 10.00, 'ok');
        create or replace table aux(customer int);
        insert into aux values (1), (2), (2), (3);
    """)
    new = "select o.region, sum(o.amount) as revenue from orders o join aux a on o.customer=a.customer where o.status = 'ok' group by o.region"
    case.queries(SIMPLE, new)
    run = case.cli("--unit", "$", out="review.duckdb")
    assert run.returncode == 1 and not run.stderr
    assert "Net $0.00\nGross $50.00\nChanged facts 2\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in run.stdout
    assert "Offset: Cohort 1 and Cohort 2 have opposite group vectors" in run.stdout
    assert all(kind in run.stdout for kind in ("MULT_CHANGE", "WITNESS_DIFF", "STATE_CHANGE", "CASUALTY"))
    tables = dump_artifact(case.out)
    assert json.loads(dict(tables["meta"])["offsets"]) == [[1, 2]]
    cohorts = tables["cohort"]
    assert [(int(c[1]), c[4]) for c in cohorts] == sorted([(int(c[1]), c[4]) for c in cohorts], key=lambda x: (-x[0], x[1]))

    # Partial vector overlap must NOT report an offset.
    case.execute("insert into orders values (4, 4, 'South', 5.00, NULL); insert into aux values (4);")
    partial = case.cli("--unit", "$")
    assert partial.returncode == 1 and "Offset:" not in partial.stdout

    # Clean self-diff exits 0 after A, B, C and reconciliation pass, and writes a valid empty-delta artifact.
    case.out.unlink()
    case.queries(SIMPLE, SIMPLE)
    clean = case.cli("--unit", "$", out="review.duckdb")
    assert clean.returncode == 0 and not clean.stderr and "Unexplained $0.00 (0 facts)\nCheck B: passed\nCheck C: passed\n" in clean.stdout
    empty = dump_artifact(case.out)
    assert empty["cohort"] == [] and empty["fact_delta"] == [] and empty["evidence"] == [] and len(empty["sources"]) > 0
    assert case.show(1).returncode == 2 and case.show(1).stderr == "FACT_NOT_FOUND\n"


def test_uncovered_zero_gross_and_invariants():
    s = Phase1Summary(2, True, False, {"E": 0}, {"E": 0}, {(1, "E"): State(True, 1, 1, 0)}, {(1, "E"): State(True, 2, 2, 0)},
                      frozenset({1}), frozenset({1}), {1: 0}, {"E": 0}, 0, 0)
    weak = {1: core.FactEvidence(0, "structural_change", (("STATE_CHANGE", "present_zero", "present_zero", "nonnull_inc"),), {"E": 0}, {"old": [], "new": []})}
    for facts in (weak, {}):
        with pytest.raises(core.ReconcileError, match=r"^Unexplained \$0\.00 \(1 facts\)$") as err:
            core.reconcile_evidence(s, facts, "$")
        assert err.value.exit_code == 4
    nonzero = s._replace(gross=100, fact_gross={1: 100}, structural_only_facts=frozenset())
    with pytest.raises(core.ReconcileError, match=r"^Unexplained 1\.00 \(1 facts\)$") as err:
        core.reconcile_evidence(nonzero, {})
    assert err.value.exit_code == 4
    with pytest.raises(core.ReconcileError, match="^RECONCILE_INVARIANT$"):
        core.reconcile_evidence(s._replace(identical=True), weak)


def test_artifact_roundtrip_show_read_only_and_no_overwrite(case):
    case.execute("""
        create or replace table orders(id hugeint, customer int, region varchar, amount decimal(12,2), status varchar);
        insert into orders values (10482, 1, 'East', 612.00, 'ok'), (20, 2, 'North', 50.00, NULL),
                                  ('170141183460469231731687303715884105727', 3, 'South', 10.00, 'ok');
        create or replace table addresses(aid int, customer int, label varchar, created int, updated int, active boolean);
        insert into addresses values (88, 1, 'East', 2, 1, true), (91, 1, 'West', 1, 2, true), (99, 1, 'Bad', 9, 9, false),
                                     (77, 3, 'South', 1, 1, true), (78, 3, 'South', 1, 1, true);
    """)
    old = ("with a as (select customer, label from addresses where active=true qualify row_number() over (partition by customer order by created desc)=1) "
           "select a.label as region, sum(o.amount) as revenue from orders o left join a on o.customer=a.customer group by a.label")
    new = ("with a as (select customer, label from addresses where active=true qualify row_number() over (partition by customer order by updated desc)=1) "
           "select a.label as region, sum(o.amount) as revenue from orders o left join a on o.customer=a.customer where o.status = 'ok' group by a.label")
    case.queries(old, new)
    r1 = case.cli("--unit", "$", "--threads", "1", out="r1.duckdb", raw=True)
    r4 = case.cli("--unit", "$", "--threads", "4", out="r4.duckdb", raw=True)
    assert r1.returncode == r4.returncode == 1 and r1.stdout == r4.stdout and r1.stderr == r4.stderr == b""
    assert dump_artifact(case.root / "r1.duckdb") == dump_artifact(case.root / "r4.duckdb")

    review = case.root / "r1.duckdb"
    before = review.read_bytes()
    s1 = case.show(10482, review="r1.duckdb")
    assert s1.returncode == 0 and not s1.stderr and review.read_bytes() == before
    for needle in ("Fact 10482:", "Side old:", "Side new:", "'a.label'", "'sum(o.amount)'", "order by created desc", "order by updated desc",
                   "physical_identity=('addresses', 0)", "physical_identity=('addresses', 1)", "'aid': 88", "'aid': 91", "rank=1", "rank=2", "Filtered:", "physical_identity=('addresses', 2)"):
        assert needle in s1.stdout, (needle, s1.stdout)
    s2 = case.show(20, review="r1.duckdb")
    assert s2.returncode == 0 and "Casualty:" in s2.stdout and "truth='NULL'" in s2.stdout and "base_null:orders.status" in s2.stdout and "dropped=True" in s2.stdout

    # COUNT(*) row membership and HUGEINT fact ID inspection.
    case.queries("select region, count(*) as revenue from orders group by region",
                 "select region, count(status) as revenue from orders where id <= 10482 group by region")
    rc = case.cli(out="cnt.duckdb")
    assert rc.returncode == 1
    sh = case.show(2**127 - 1, review="cnt.duckdb")
    assert sh.returncode == 0 and "count_star" in sh.stdout and "membership=" in sh.stdout and "dropped=True" in sh.stdout

    # Stored SQL is NEVER executed by show, even if SQL text contains DDL/INSTALL.
    with connect(str(review)) as db:
        db.execute("UPDATE meta SET value = ? WHERE key = 'sql'", [json.dumps({"old": "INSTALL httpfs; CREATE TABLE pwned(x INT)", "new": "DROP TABLE meta"})])
    after_tamper = review.read_bytes()
    assert case.show(10482, review="r1.duckdb").returncode == 0 and review.read_bytes() == after_tamper

    # Atomic no-overwrite: existing destination untouched both via CLI and direct core.write_artifact race.
    sentinel = b"do not overwrite"
    case.out.write_bytes(sentinel)
    case.queries(old, new)
    assert case.cli(out="review.duckdb").returncode == 2 and case.out.read_bytes() == sentinel
    case.out.unlink()
    summ, ev = reconstruct(case, old, new)
    case.out.write_bytes(sentinel)
    rec = core.reconcile(summ, ev)
    for result, error in ((rec, "OUTPUT_EXISTS"), (rec._replace(facts={}), "UNRECONCILED"),
                          (rec._replace(cohorts=()), "UNRECONCILED")):
        with pytest.raises(ValueError, match=error):
            core.write_artifact(case.out, ev.old.query, ev.new.query, summ, result, [], {}, case.args())
    assert case.out.read_bytes() == sentinel and not list(case.root.glob(".tieout-*"))


def test_malformed_artifacts_rejected(case):
    case.queries(SIMPLE, SIMPLE.replace("group by", "where id = 10 group by"))
    assert case.cli(out="good.duckdb").returncode == 1
    good = (case.root / "good.duckdb").read_bytes()

    for bad_fact in ("abc", "1.5", "1_0", str(2**127)):
        r = case.show(bad_fact, review="good.duckdb")
        assert r.returncode == 2 and r.stderr == "CONTRACT\n"
    for bad_path in ("missing.duckdb", "s3://bucket/a.duckdb", "*.duckdb"):
        r = case.show(20, review=bad_path)
        assert r.returncode == 2 and r.stderr == "LOCAL_PATH\n"

    corrupt = case.root / "corrupt.duckdb"
    corrupt.write_bytes(b"not a duckdb file")
    assert case.show(20, review="corrupt.duckdb").returncode == 2

    mutations = [
        "DROP TABLE evidence",
        "CREATE TABLE extra(x INT)",
        "CREATE VIEW sneaky AS SELECT 1 AS x",
        "CREATE MACRO evil(x) AS x + 1",
        "DROP TABLE meta; CREATE VIEW meta AS SELECT 'format' AS key, '\"tieout.review\"' AS value",
        "DROP TABLE evidence; CREATE TABLE evidence(fact_id BIGINT, categories_json VARCHAR, payload_json VARCHAR)",
        "UPDATE meta SET value = '1' WHERE key = 'schema_version'",
        "UPDATE meta SET value = '\"other\"' WHERE key = 'format'",
        "UPDATE meta SET value = '{\"check_a\":\"passed\",\"check_b\":\"failed\",\"check_c\":\"passed\",\"reconciled\":false}' WHERE key = 'checks'",
        "UPDATE meta SET value = '{bad json' WHERE key = 'summary'",
        "UPDATE evidence SET payload_json = '{bad json' WHERE fact_id = 20",
        "DELETE FROM evidence WHERE fact_id = 20",
        "DELETE FROM cohort",
        "DELETE FROM sources",
        "UPDATE meta SET value = '[]' WHERE key = 'versions'",
        "UPDATE fact_delta SET states_json = '[]'",
        "DELETE FROM meta WHERE key = 'contract'",
    ]
    for i, sql in enumerate(mutations):
        p = case.root / f"bad_{i}.duckdb"
        p.write_bytes(good)
        with connect(str(p)) as db:
            db.execute(sql)
        r = case.show(20, review=p.name)
        assert r.returncode == 2 and not r.stdout and r.stderr == "INVALID_ARTIFACT\n", (sql, r.stdout, r.stderr)

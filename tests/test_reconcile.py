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
def compare_threads(case, *extra):
    runs = []
    for threads in ("1", "4"):
        case.out.unlink(missing_ok=True)
        r = case.cli("--threads", threads, *extra, out=case.out, raw=True)
        runs.append((r.returncode, r.stdout, r.stderr, dump_artifact(case.out) if case.out.exists() else None))
    assert runs[0] == runs[1]
    return runs[0]
def changed(case, out=None):
    run = case.cli("--unit", "$", out=out)
    assert run.returncode == 1 and not run.stderr, (run.stdout, run.stderr)
    return run.stdout

def test_v07_billing_shipping_role_swap_identical_witnesses(case):
    case.execute("""create or replace table orders(id int, bill_id int, ship_id int, customer int, amount decimal(12,2));
        insert into orders values (10, 88, 91, 1, 120.00), (20, 88, 91, 1, 80.00);
        create or replace table addresses as select * from (values (88,1,'billing','East'), (91,1,'shipping','West')) t(aid,customer,role,label)""")
    tpl = "select {0}.label as region, sum(o.amount) as revenue from orders o left join addresses bill on o.{1}_id=bill.aid left join addresses ship on o.{2}_id=ship.aid group by {0}.label"
    case.queries(tpl.format("bill", "bill", "ship"), tpl.format("ship", "bill", "ship"))
    report = changed(case, case.out)
    assert case.out.exists() and "Net $0.00\nGross $200.00\nChanged facts 2\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in report
    assert "Cohort 1: gross $200.00 facts=2 shape=transfer_1_to_1(-,+) transfer 'East' -> 'West'" in report
    assert "ORIGIN_CHANGE(group," in report and "WITNESS_DIFF" not in report
    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr and all(text in shown.stdout for text in ("Side old:", "Side new:", "'bill.label'", "'ship.label'", "('addresses', 0)", "('addresses', 1)"))
    case.execute("update orders set ship_id=NULL where id=20")  # Swap a surviving witness with a LEFT miss too.
    cte = "with b as (select * from addresses where {}), s as (select * from addresses where {}) select a.label as region, sum(o.amount) as revenue from orders o join {} a on o.customer=a.customer join {} other on o.customer=other.customer group by a.label"
    bill, ship = "role='billing'", "role='shipping'"
    for old, new in [(tpl.format("bill", "bill", "ship"), tpl.format("bill", "ship", "bill")), (cte.format(bill, ship, "b", "s"), cte.format(bill, ship, "s", "b")),
                     (cte.format(bill, ship, "b", "s"), cte.format(ship, bill, "b", "s")), (cte.format("aid<=88", "aid<=91", "b", "s"), cte.format("aid<=91", "aid<=88", "b", "s"))]:
        case.queries(old, new)
        swap = changed(case)
        assert "Gross $200.00" in swap and "ORIGIN_CHANGE(group," in swap and "WITNESS_DIFF" not in swap
    old = tpl.format("bill", "bill", "ship").replace("sum(o.amount)", "count(*)")
    case.queries(old, old.replace(" bill ", " addr ").replace("bill.", "addr.").replace("count(*)", "count(o.ship_id)"))
    renamed = changed(case)
    assert "ORIGIN_CHANGE(measure," in renamed and "ORIGIN_CHANGE(group," not in renamed

def test_zero_and_nonzero_gains_share_cohort(case):
    case.execute("alter table orders add alt int; update orders set amount=quantity-1, alt=quantity+4")
    case.queries(SIMPLE, SIMPLE.replace("amount", "alt"))
    assert "gross $10.00 facts=2 shape=gain" in (report := changed(case)) and "STATE_CHANGE" not in report

def test_v12_one_to_many_without_invented_transfer(case):
    case.execute("delete from orders where id=20; update orders set region='East', amount=10.00; create table splits as select * from (values (1,'North'), (1,'South')) t(customer,label)")
    case.queries(SIMPLE, "select s.label as region, sum(o.amount) as revenue from orders o join splits s on o.customer = s.customer group by s.label")
    report = changed(case)
    assert "->" not in report and "shape=one_to_many vector 'East' -$10.00, 'North' +$10.00, 'South' +$10.00" in report

def test_v17_thousand_facts_single_cohort(case):
    case.execute("""create or replace table orders as select i + 1000 as id, i + 1 as customer, cast((i + 1) * 1.25 as decimal(12,2)) as amount from range(1050) t(i);
        create or replace table addresses as select id - 999 as customer, id * 10 + n as aid, if(n = 1, 'East', 'West') as label, timestamp '2025-01-01 00:00:00' + interval (id * 2 + (2 - n)) minute as created_at, timestamp '2025-01-01 00:00:00' + interval (id * 2 + n) minute as updated_at from orders cross join range(1, 3) t(n)""")
    tpl = "with a as (select customer, label from addresses where aid > 0 qualify row_number() over (partition by customer order by {} desc)=1) select a.label as region, sum(o.amount) as revenue from orders o join a on o.customer=a.customer group by a.label"
    case.queries(tpl.format("created_at"), tpl.format("updated_at"))
    report = changed(case, case.out)
    assert "Changed facts 1050\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in report
    assert "Cohort 1:" in report and "facts=1050" in report and "Cohort 2:" not in report
    tables = dump_artifact(case.out)
    assert len(tables["cohort"]) == 1 and tables["cohort"][0][2] == len(tables["fact_delta"]) == len(tables["evidence"]) == 1050
    sig = tables["cohort"][0][4]
    assert all(token not in sig for token in ("1000", "2049", "1.25", "East", "West", "2025-01-01"))
    assert "WITNESS_DIFF" in sig and "ORIGIN_CHANGE" not in sig
    # All facts now share one large partition, including a harmless tie and a filtered row.
    case.out.unlink()
    case.execute("update orders set customer=1; create or replace table addresses as select 1 customer, i aid, if(i<128,'E','W') as label, i<128 as created_at, i>=128 as updated_at from range(256) t(i)")
    assert case.cli(out=case.out).returncode == 1
    tables = dump_artifact(case.out)
    assert len(tables["partitions"]) == 2 and len(tables["evidence"]) == 1050
    assert all(e.count('"Competitor"') == 255 and e.count('"Filtered"') == 1 for _, e in tables["partitions"])
    assert all(data.count('["addresses",') == 4 for _, data in tables["evidence"])
    assert case.show(1000).stdout.count("Competitor:") == 510
    part = json.loads(tables["partitions"][0][1])
    invalid(case, 1000, "UPDATE partitions SET events_json=? WHERE partition_id=0", [[json.dumps(part[:1] + part[2:])]])
    invalid(case, 1000, "DELETE FROM partitions")

def test_offsets_sorting_and_exit_codes(case):
    case.execute("create or replace table orders(id int, customer int, region varchar, amount decimal(12,2), status varchar); insert into orders values (1, 1, 'North', 25.00, NULL), (2, 2, 'North', 25.00, 'ok'), (3, 3, 'South', 10.00, 'ok'); create or replace table aux as select * from (values (1), (2), (2), (3)) t(customer)")
    new = "select o.region, sum(o.amount) as revenue from orders o join aux a on o.customer=a.customer where o.status = 'ok' group by o.region"
    case.queries(SIMPLE, new)
    report = changed(case, case.out)
    assert "Net $0.00\nGross $50.00\nChanged facts 2\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in report
    assert "Offset: Cohort 1 and Cohort 2 have opposite group vectors" in report
    assert all(kind in report for kind in ("MULT_CHANGE", "WITNESS_DIFF", "STATE_CHANGE", "CASUALTY"))
    tables = dump_artifact(case.out)
    assert json.loads(dict(tables["meta"])["offsets"]) == [[1, 2]]
    order = [(-int(c[1]), c[4]) for c in tables["cohort"]]
    assert order == sorted(order)
    # Partial vector overlap must NOT report an offset.
    case.execute("insert into orders values (4, 4, 'South', 5.00, NULL); insert into aux values (4);")
    assert "Offset:" not in changed(case)
    # Two half-price South copies change multiplicity but leave the North offset intact.
    case.execute("delete from orders where id>2; update orders set region='South', amount=50 where id=2; alter table orders add alt decimal(12,2) default 25; create or replace table aux as select * from (values (2,'South'), (2,'South'), (2,'North')) t(customer,region)")
    case.queries(SIMPLE, new.replace("o.region", "a.region").replace("o.amount", "o.alt"))
    zero = changed(case)
    assert "Offset:" in zero and "vector 'North' +$25.00, 'South' $0.00" in zero
    case.out.unlink()
    case.queries(SIMPLE, SIMPLE)
    clean = case.cli("--unit", "$", out="review.duckdb")
    assert clean.returncode == 0 and not clean.stderr and "Unexplained $0.00 (0 facts)\nCheck B: passed\nCheck C: passed\n" in clean.stdout
    empty = dump_artifact(case.out)
    assert empty["cohort"] == [] and empty["fact_delta"] == [] and empty["evidence"] == [] and len(empty["sources"]) > 0
    assert (run := case.show(1)).returncode == 2 and run.stderr == "FACT_NOT_FOUND\n"

def test_uncovered_zero_gross_and_invariants():
    s = Phase1Summary(2, True, False, {"E": 0}, {"E": 0}, {(1, "E"): State(True, 1, 1, 0)}, {(1, "E"): State(True, 2, 2, 0)}, frozenset({1}), frozenset({1}), {1: 0}, {"E": 0}, 0, 0)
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

def invalid(case, fact, sql, params=None, review="review.duckdb"):
    with connect(str(case.root / review)) as db:
        db.executemany(sql, params or [[]])
    run = case.show(fact, review=review)
    assert run.returncode == 2 and not run.stdout and run.stderr == "INVALID_ARTIFACT\n", (sql, run.stdout, run.stderr)

@pytest.mark.parametrize("old", [SIMPLE, "with a as (select * from addresses where priority=1) select o.region, sum(o.quantity*a.price) as revenue from orders o join a on o.customer=a.customer group by o.region",
                                 "select a.label as region, sum(o.amount) as revenue from orders o join addresses a on o.customer=a.customer group by a.label"])
def test_incomplete_zero_disappearance(case, old):
    case.execute("delete from orders where id=10; update orders set amount=0, quantity=0, customer=1")
    summary, ev = reconstruct(case, old, SIMPLE.replace("group by", "where id=10 group by"))
    rec = core.reconcile(summary, ev)
    assert summary.fact_gross == {20: 0}
    ev.old.terminal.pop()  # Lose the only group or one of two zero-value groups.
    with pytest.raises(core.ReconcileError) as err:
        core.reconcile(summary, ev)
    assert err.value.exit_code == 4
    fact, events = rec.facts[20], rec.facts[20].payload["old"]
    incomplete = [events[:3], *(events[:i] + events[i+1:] for i, e in enumerate(events) if e[0].startswith("Origin"))]
    for bad in (fact._replace(group_deltas={}), *(fact._replace(payload=dict(fact.payload, old=e)) for e in incomplete)):
        with pytest.raises(core.ReconcileError) as err:
            core.write_artifact(case.out, ev.old.query, ev.new.query, summary, rec._replace(facts={20: bad}), [], {}, case.args())
        assert err.value.exit_code == 4 and not case.out.exists()

def test_artifact_roundtrip_show_read_only_and_no_overwrite(case):
    case.execute("""create or replace table orders(id hugeint, customer int, region varchar, amount decimal(12,2), status varchar);
        insert into orders values (10482, 1, 'East', 612.00, 'ok'), (20, 2, 'North', 50.00, NULL), (40, 4, 'West', 612.00, 'ok'),
            (50, 5, 'North', 50.00, 'ok'), ('170141183460469231731687303715884105727', 3, 'South', 10.00, 'ok');
        create or replace table addresses(aid int, customer int, label varchar, created int, updated int, active boolean);
        insert into addresses values (88, 1, 'East', 3, 1, true), (91, 1, 'West', 1, 3, true), (90, 1, 'Mid', 2, 2, true), (99, 1, 'Bad', 9, 9, false), (60, 4, 'West', 2, 1, true),
            (61, 4, 'East', 1, 2, true), (62, 2, 'North', 1, 1, true), (63, 5, 'North', 1, 1, true), (77, 3, 'South', 1, 1, true), (78, 3, 'South', 1, 1, true);
        create table copies as select * from (values (5), (5)) t(customer)""")
    old = "with a as (select customer, label from addresses where active=true qualify row_number() over (partition by customer order by created desc)=1) select a.label as region, sum(o.amount) as revenue from orders o left join a on o.customer=a.customer group by a.label"
    new = old.replace("created", "updated").replace("group by", "left join copies c on o.customer=c.customer where o.status = 'ok' group by")
    summ, ev = reconstruct(case, old, new)
    status, report, err, tables = compare_threads(case, "--unit", "$")
    assert status == 1 and not err and len(tables["cohort"]) == report.count(b"\nCohort ") == 4
    assert json.loads(dict(tables["meta"])["offsets"]) == [[1, 2], [3, 4]] and report.count(b"Offset:") == 2
    before = case.out.read_bytes()
    s1 = case.show(10482)
    assert s1.returncode == 0 and not s1.stderr and case.out.read_bytes() == before
    for needle in ("Fact 10482:", "Side old:", "Side new:", "'a.label'", "'sum(o.amount)'", "order by created desc", "order by updated desc",
                   "physical_identity=('addresses', 0)", "physical_identity=('addresses', 1)", "'aid': 88", "'aid': 91", "rank=1", "rank=2", "rank=3", "Filtered:", "physical_identity=('addresses', 3)"):
        assert needle in s1.stdout, (needle, s1.stdout)
    s2 = case.show(20)
    assert s2.returncode == 0 and "Casualty:" in s2.stdout and "truth='NULL'" in s2.stdout and "base_null:orders.status" in s2.stdout and "dropped=True" in s2.stdout
    # Incomplete dedupe partitions and missing competitor/lookup records must fail inspection with exit 2.
    def lose_opposing_winner(p):
        return [e for e in p if "join old:" not in p[0][1] or e[2].get("rank") != 3]
    for edit in (lose_opposing_winner,
        lambda p: [p[0]], lambda p: [e for e in p if e[0] != "Competitor"],
        lambda p: [e for e in p if e[0] != "Competitor" or e[2]["rank"] > 1], lambda p: [e for e in p if e[0] != "Competitor" or e[2]["rank"] == 1],
        lambda p: [[p[0][0], p[0][1], dict(p[0][2], winner_class=[])]], lambda p: [p[0], *(["Competitor", p[0][1], e[2]] if e[0] == "Competitor" else e for e in p[1:])],
    ):
        case.out.write_bytes(before)
        edits = [(json.dumps(edit(p)), pid) for pid, raw in tables["partitions"] if (p := json.loads(raw))[0][2]["winner_class"]]
        invalid(case, 10482, "UPDATE partitions SET events_json=? WHERE partition_id=?", edits)
    case.out.write_bytes(before)
    invalid(case, 10482, "UPDATE evidence SET payload_json=replace(payload_json, '\"Lookup\"', '\"Other\"') WHERE fact_id=10482")
    case.out.write_bytes(before)
    # COUNT(*) row membership and HUGEINT fact ID inspection.
    case.queries("select region, count(*) as revenue from orders group by region",
                 "select region, count(status) as revenue from orders where id <= 10482 group by region")
    assert case.cli(out="cnt.duckdb").returncode == 1
    sh = case.show(2**127 - 1, review="cnt.duckdb")
    assert sh.returncode == 0 and "count_star" in sh.stdout and "membership=" in sh.stdout and "dropped=True" in sh.stdout
    invalid(case, 2**127 - 1, "UPDATE evidence SET payload_json=replace(payload_json, 'membership', 'missing')", review="cnt.duckdb")
    # Stored SQL is NEVER executed by show, even if SQL text contains DDL/INSTALL.
    with connect(str(case.out)) as db:
        db.execute("UPDATE meta SET value = ? WHERE key = 'sql'", [json.dumps({"old": "INSTALL httpfs; CREATE TABLE pwned(x INT)", "new": "DROP TABLE meta"})])
    sentinel = case.out.read_bytes()
    assert case.show(10482).returncode == 0 and case.out.read_bytes() == sentinel
    # Atomic no-overwrite and publication guards (exit 4 with no artifact for dangling/incomplete partitions).
    assert case.cli(out="review.duckdb").returncode == 2 and case.out.read_bytes() == sentinel
    rec, missing = core.reconcile(summ, ev), case.root / "missing.duckdb"
    for bad in (rec._replace(partitions=tuple(map(lose_opposing_winner, rec.partitions))), rec._replace(partitions=()), rec._replace(partitions=rec.partitions[:1]),
                rec._replace(partitions=tuple(p[:1] for p in rec.partitions)), rec._replace(partitions=tuple(reversed(rec.partitions)))):
        with pytest.raises(core.ReconcileError) as err:
            core.write_artifact(missing, ev.old.query, ev.new.query, summ, bad, [], {}, case.args())
        assert err.value.exit_code == 4 and not missing.exists()
    for result, error in ((rec, "OUTPUT_EXISTS"), (rec._replace(facts={}), "UNRECONCILED"), (rec._replace(cohorts=()), "UNRECONCILED")):
        with pytest.raises(ValueError, match=error):
            core.write_artifact(case.out, ev.old.query, ev.new.query, summ, result, [], {}, case.args())
    assert case.out.read_bytes() == sentinel and not list(case.root.glob(".tieout-*"))

def test_unsupported_link(case, monkeypatch):
    (case.root / "sitecustomize.py").write_text("import errno, os\ndef fail(*args): raise OSError(errno.ENOTSUP, 'unsupported')\nos.link = fail\n")
    monkeypatch.setenv("PYTHONPATH", str(case.root))
    assert case.reject(2) == "OUTPUT_PUBLISH\n" and not list(case.root.glob(".tieout-*"))

def test_malformed_artifacts_rejected(case):
    case.queries(SIMPLE, SIMPLE.replace("group by", "where id = 10 group by"))
    assert case.cli(out="good.duckdb").returncode == 1
    good = (case.root / "good.duckdb").read_bytes()
    for bad_fact in ("abc", "1.5", "1_0", str(2**127)):
        assert (r := case.show(bad_fact, review="good.duckdb")).returncode == 2 and r.stderr == "CONTRACT\n"
    for bad_path in ("missing.duckdb", "s3://bucket/a.duckdb", "*.duckdb"):
        assert (r := case.show(20, review=bad_path)).returncode == 2 and r.stderr == "LOCAL_PATH\n"
    (case.root / "corrupt.duckdb").write_bytes(b"not a duckdb file")
    assert case.show(20, review="corrupt.duckdb").returncode == 2
    mutations = [
        "UPDATE meta SET value='true' WHERE key='summary'", "UPDATE meta SET value='\"abc\"' WHERE key='versions'",
        "UPDATE meta SET value=replace(value, 'orders.id', 'orders') WHERE key='contract'", "UPDATE fact_delta SET gross='-1'", "UPDATE fact_delta SET gross='00'",
        *(f"UPDATE evidence SET payload_json=replace(payload_json, 'Origin {role}', 'Other')" for role in ("group", "measure")),
        "DROP TABLE evidence", "CREATE TABLE extra(x INT)", "CREATE VIEW sneaky AS SELECT 1 AS x", "CREATE MACRO evil(x) AS x + 1",
        "DROP TABLE meta; CREATE VIEW meta AS SELECT 'format' AS key, '\"tieout.review\"' AS value",
        "DROP TABLE evidence; CREATE TABLE evidence(fact_id BIGINT, categories_json VARCHAR, payload_json VARCHAR)",
        "UPDATE meta SET value = '1' WHERE key = 'schema_version'", "UPDATE meta SET value = '\"other\"' WHERE key = 'format'",
        "UPDATE meta SET value = '{\"check_a\":\"passed\",\"check_b\":\"failed\",\"check_c\":\"passed\",\"reconciled\":false}' WHERE key = 'checks'",
        "UPDATE meta SET value = '{bad json' WHERE key = 'summary'", "UPDATE evidence SET payload_json = '{bad json' WHERE fact_id = 20",
        "DELETE FROM evidence WHERE fact_id = 20", "DELETE FROM cohort", "DELETE FROM sources", "UPDATE sources SET text=NULL", "UPDATE sources SET text=' ' WHERE side='new'",
        *(f"UPDATE fact_delta SET states_json='[[null,[{state}],[false,0,0,null]]]'"
          for state in ("true,-7,0,null", "true,1,2,1", "true,1,0,false", "1,1,0,null", "true,true,0,null", "true,1,0.0,null")),
        "UPDATE meta SET value = '[]' WHERE key = 'versions'", "UPDATE fact_delta SET states_json = '[]'", "DELETE FROM meta WHERE key = 'contract'",
    ]
    for sql in mutations:
        case.out.write_bytes(good)
        invalid(case, 20, sql)

def test_null_join_key_ignores_shared_filtered_candidate(case):
    case.execute("create or replace table orders(id int, f1 int, f2 int, f3 int, region varchar, amount decimal(12,2));"
                 "insert into orders values (1, 99, NULL, 7, 'East', 50.00), (2, 10, 20, 8, 'East', 10.00);"
                 "create or replace table dim(k1 int, k2 int, k3 int, label varchar, active boolean);"
                 "insert into dim values (10, NULL, 7, 'West', false)")
    old = "select o.region, sum(o.amount) as revenue from orders o left join dim d on o.f3 = d.k3 group by o.region"
    for joins in ("left join c c1 on o.f1 = c1.k1 left join c c2 on o.f2 = c2.k2", "left join c c2 on o.f2 = c2.k2 left join c c1 on o.f1 = c1.k1"):
        case.out.unlink(missing_ok=True)
        case.queries(old, f"with c as (select * from dim where active = true) select c2.label as region, sum(o.amount) as revenue from orders o {joins} group by c2.label")
        report = changed(case, case.out)
        assert "Cohort 1: gross $50.00" in report and report.count("unmatched_key") == 2 and "filtered_in_dim" not in report
        s1, s2 = case.show(1), case.show(2)
        assert s1.returncode == 0 and "counter_witnesses=[] key=None occurrence='c2'" in s1.stdout and "Filtered:" not in s1.stdout and "filtered_in_dim" not in s1.stdout
        assert s2.returncode == 0 and "key=10 occurrence='c1'" in s2.stdout and "Filtered:" in s2.stdout and "('dim', 0)" in s2.stdout

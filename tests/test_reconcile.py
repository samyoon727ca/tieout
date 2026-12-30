"""Installed-CLI and core tests for cohorts, offsets, reconciliation, artifacts, and show."""
import json
import sys
from functools import partial
from unittest.mock import MagicMock

import pytest
from conftest import SIMPLE
from test_replay import reconstructed

from tieout import cli
from tieout.core import reconcile as core
from tieout.core.phase1 import Phase1Summary, State
from tieout.core.replay import bind_query
from tieout.core.snapshot import SETTINGS, connect


def bound(ev):
    return bind_query(ev.old.query), bind_query(ev.new.query)


def dump_artifact(path):
    keys = {"meta": "key", "sources": "side, source_id", "cohort": "cohort_id", "fact_delta": "fact_id", "evidence": "fact_id", "partitions": "partition_id"}
    with connect(str(path), read_only=True) as db:
        return {table: db.execute(f"SELECT * FROM {table} ORDER BY {key}").fetchall() for table, key in keys.items()}
def compare_threads(case, *extra, show_fact=None, show_cohorts=(), **kwargs):
    runs = []
    for threads in ("1", "4"):
        case.out.unlink(missing_ok=True)
        r = case.cli("--threads", threads, *extra, out=case.out, raw=True, **kwargs)
        inspection = None
        if show_fact is not None:
            shown = case.show(show_fact, review=case.out, raw=True)
            inspection = (shown.returncode, shown.stdout, shown.stderr)
        listings = []
        if show_cohorts:
            before = case.out.read_bytes()
            for cid in show_cohorts:
                listed = case.show_cohort(cid, review=case.out, raw=True)
                listings.append((listed.returncode, listed.stdout, listed.stderr))
            assert case.out.read_bytes() == before
        runs.append((r.returncode, r.stdout, r.stderr, dump_artifact(case.out) if case.out.exists() else None, inspection, tuple(listings)))
    assert runs[0] == runs[1]
    return runs[0][:5]
def changed(case, out=None):
    run = case.cli("--unit", "$", out=out)
    assert run.returncode == 1 and not run.stderr and "Phase 1 summary: changes detected\nCheck A: passed\n" in run.stdout and "Check B: passed\nCheck C: passed\n" in run.stdout, (run.stdout, run.stderr)
    if out is not None:
        assert (case.root / out).is_file()
    return run.stdout
def invalid(case, fact, sql, params=None, review="review.duckdb"):
    with connect(str(case.root / review)) as db:
        db.executemany(sql, params or [[]])
    assert (run := case.show(fact, review=review)).returncode == 2 and not run.stdout and run.stderr == "INVALID_ARTIFACT\n", (sql, run.stdout, run.stderr)
def reject_publish(case, ev, summary, bad, dest=None):
    with pytest.raises(core.ReconcileError) as err:
        core.write_artifact(dest or case.out, ev.old.query, ev.new.query, summary, bad, [], {}, case.args())
    assert err.value.exit_code == 4 and not (dest or case.out).exists()

def test_v07_billing_shipping_role_swap_identical_witnesses(case):
    case.execute("""create or replace table orders(id int, bill_id int, ship_id int, customer int, amount decimal(12,2));
        insert into orders values (10, 88, 91, 1, 120.00), (20, 88, 91, 1, 80.00);
        create or replace table addresses as select * from (values (88,1,'billing','East','top-secret'), (91,1,'shipping','West','top-secret')) t(aid,customer,role,label,personal_note)""")
    tpl = "select {0}.label as region, sum(o.amount) as revenue from orders o left join addresses bill on o.{1}_id=bill.aid left join addresses ship on o.{2}_id=ship.aid group by {0}.label"
    case.queries(tpl.format("bill", "bill", "ship"), tpl.format("ship", "bill", "ship"))
    assert "Net $0.00\nGross $200.00\nChanged facts 2\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in (report := changed(case, case.out)) and case.out.exists()
    assert "Cohort 1: gross $200.00 facts=2 shape=transfer_1_to_1 transfer 'East' -> 'West'" in report and "ORIGIN_CHANGE(group," in report and "WITNESS_DIFF" not in report
    assert (shown := case.show(10)).returncode == 0 and not shown.stderr and all(text in shown.stdout for text in ("Side old:", "Side new:", "'bill.label'", "'ship.label'", "('addresses', 0)", "('addresses', 1)"))
    assert all(s not in shown.stdout and s not in str(dump_artifact(case.out)) for s in ("personal_note", "top-secret"))
    case.execute("update orders set ship_id=NULL where id=20")
    cte = "with b as (select * from addresses where {}), s as (select * from addresses where {}) select a.label as region, sum(o.amount) as revenue from orders o join {} a on o.customer=a.customer join {} other on o.customer=other.customer group by a.label"
    bill, ship = "role='billing'", "role='shipping'"
    for old, new in [(tpl.format("bill", "bill", "ship"), tpl.format("bill", "ship", "bill")), (cte.format(bill, ship, "b", "s"), cte.format(bill, ship, "s", "b")),
                     (cte.format(bill, ship, "b", "s"), cte.format(ship, bill, "b", "s")), (cte.format("aid<=88", "aid<=91", "b", "s"), cte.format("aid<=91", "aid<=88", "b", "s"))]:
        case.queries(old, new)
        assert "Gross $200.00" in (swap := changed(case)) and "ORIGIN_CHANGE(group," in swap and "WITNESS_DIFF" not in swap
    old = tpl.format("bill", "bill", "ship").replace("sum(o.amount)", "count(*)")
    case.queries(old, old.replace(" bill ", " addr ").replace("bill.", "addr.").replace("count(*)", "count(o.ship_id)"))
    assert "ORIGIN_CHANGE(measure," in (renamed := changed(case)) and "ORIGIN_CHANGE(group," not in renamed

def test_zero_and_nonzero_gains_share_cohort(case):
    case.execute("alter table orders add alt int; update orders set amount=quantity-1, alt=quantity+4")
    case.queries(SIMPLE, SIMPLE.replace("amount", "alt"))
    assert "gross $10.00 facts=2 shape=gain" in (report := changed(case)) and "STATE_CHANGE" not in report

def test_v12_one_to_many_without_invented_transfer(case):
    case.execute("delete from orders where id=20; update orders set region='East', amount=10.00; create table splits as select * from (values (1,'North'), (1,'South')) t(customer,label)")
    case.queries(SIMPLE, "select s.label as region, sum(o.amount) as revenue from orders o join splits s on o.customer = s.customer group by s.label")
    assert "->" not in (report := changed(case)) and "shape=one_to_many vector 'East' -$10.00, 'North' +$10.00, 'South' +$10.00" in report

def test_v17_thousand_facts_single_cohort(case):
    case.execute("""create or replace table orders as select i + 1000 as id, i + 1 as customer, cast((i + 1) * 1.25 as decimal(12,2)) as amount from range(1050) t(i);
        create or replace table addresses as select id - 999 as customer, id * 10 + n as aid, if(n = 1, 'East', 'West') as label, timestamp '2025-01-01 00:00:00' + interval (id * 2 + (2 - n)) minute as created_at, timestamp '2025-01-01 00:00:00' + interval (id * 2 + n) minute as updated_at from orders cross join range(1, 3) t(n)""")
    tpl = "with a as (select customer, label from addresses where aid > 0 qualify row_number() over (partition by customer order by {} desc)=1) select a.label as region, sum(o.amount) as revenue from orders o join a on o.customer=a.customer group by a.label"
    case.queries(tpl.format("created_at"), tpl.format("updated_at"))
    assert "Changed facts 1050\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in (report := changed(case, case.out)) and "Cohort 1:" in report and "facts=1050" in report and "Cohort 2:" not in report
    sig = (tables := dump_artifact(case.out))["cohort"][0][4]
    assert len(tables["cohort"]) == 1 and tables["cohort"][0][2] == len(tables["fact_delta"]) == len(tables["evidence"]) == 1050
    assert all(token not in sig for token in ("1000", "2049", "1.25", "East", "West", "2025-01-01")) and "WITNESS_DIFF" in sig and "ORIGIN_CHANGE" not in sig
    case.out.unlink()
    case.execute("update orders set customer=1; create or replace table addresses as select 1 customer, i aid, if(i<128,'E','W') as label, i<128 as created_at, i>=128 as updated_at from range(256) t(i)")
    with reconstructed(case, tpl.format("created_at"), tpl.format("updated_at")) as (s17, e17):
        r17, parts = core.reconcile(s17, e17, queries=bound(e17)), MagicMock()
        parts.__getitem__.side_effect = r17.partitions.__getitem__
        core.check_coverage(s17, r17.facts, parts, (e17.old.query, e17.new.query))
        assert parts.__getitem__.call_count == len(r17.partitions) == 2
    assert "facts=1050" in changed(case, case.out)
    tables = dump_artifact(case.out)
    assert len(tables["partitions"]) == 2 and len(tables["evidence"]) == 1050 and all(e.count('"Competitor"') == 255 and e.count('"Filtered"') == 1 for _, e in tables["partitions"])
    assert all(data.count('["addresses",') == 4 for _, data in tables["evidence"])
    shown = case.show(1000)
    assert shown.returncode == 0 and not shown.stderr and shown.stdout.count("Competitor:") == 510
    invalid(case, 1000, "UPDATE partitions SET events_json=? WHERE partition_id=0", [[json.dumps([e for i, e in enumerate(json.loads(tables["partitions"][0][1])) if i != 1])]])
    invalid(case, 1000, "DELETE FROM partitions")

def test_offsets_sorting_and_exit_codes(case):
    case.execute("create or replace table orders(id int, customer int, region varchar, amount decimal(12,2), status varchar); insert into orders values (1, 1, 'North', 25.00, NULL), (2, 2, 'North', 25.00, 'ok'), (3, 3, 'South', 10.00, 'ok'); create or replace table aux as select * from (values (1), (2), (2), (3)) t(customer)")
    new = "select o.region, sum(o.amount) as revenue from orders o join aux a on o.customer=a.customer where o.status = 'ok' group by o.region"
    case.queries(SIMPLE, new)
    assert "Net $0.00\nGross $50.00\nChanged facts 2\nStructural-only facts 0\nUnexplained $0.00 (0 facts)\n" in (report := changed(case, case.out)) and "Offset: Cohort 1 and Cohort 2 have opposite group vectors" in report
    assert all(kind in report for kind in ("MULT_CHANGE", "WITNESS_DIFF", "STATE_CHANGE", "CASUALTY"))
    assert json.loads(dict((tables := dump_artifact(case.out))["meta"])["offsets"]) == [[1, 2]] and (order := [(-int(c[1]), c[4]) for c in tables["cohort"]]) == sorted(order)
    case.execute("insert into orders values (4, 4, 'South', 5.00, NULL); insert into aux values (4);")
    assert "Offset:" not in changed(case)
    case.execute("delete from orders where id>2; update orders set region='South', amount=50 where id=2; alter table orders add alt decimal(12,2) default 25; create or replace table aux as select * from (values (2,'South'), (2,'South'), (2,'North')) t(customer,region)")
    case.queries(SIMPLE, new.replace("o.region", "a.region").replace("o.amount", "o.alt"))
    assert "Offset:" in (zero := changed(case)) and "vector 'North' +$25.00, 'South' $0.00" in zero
    case.out.unlink()
    case.queries(SIMPLE, SIMPLE)
    assert (clean := case.cli("--unit", "$", out="review.duckdb")).returncode == 0 and not clean.stderr and "Unexplained $0.00 (0 facts)\nCheck B: passed\nCheck C: passed\n" in clean.stdout
    assert (empty := dump_artifact(case.out))["cohort"] == [] and empty["fact_delta"] == [] and empty["evidence"] == [] and len(empty["sources"]) > 0
    assert (run := case.show(1)).returncode == 2 and not run.stdout and run.stderr == "FACT_NOT_FOUND\n"
    assert (miss := case.show_cohort(1)).returncode == 2 and not miss.stdout and miss.stderr == "COHORT_NOT_FOUND\n"

def test_uncovered_zero_gross_and_invariants():
    s = Phase1Summary(2, True, False, {"E": 0}, {"E": 0}, {(1, "E"): State(True, 1, 1, 0)}, {(1, "E"): State(True, 2, 2, 0)}, frozenset({1}), frozenset({1}), {1: 0}, {"E": 0}, 0, 0)
    weak = {1: core.FactEvidence(0, "structural_change", (("STATE_CHANGE", "present_zero", "present_zero", "nonnull_inc"),), {"E": 0}, {"old": [], "new": []})}
    for facts in (weak, {}):
        with pytest.raises(core.ReconcileError, match=r"^Unexplained \$0\.00 \(1 facts\)$") as err:
            core.reconcile_evidence(s, facts, "$")
        assert err.value.exit_code == 4
    with pytest.raises(core.ReconcileError, match=r"^Unexplained 1\.00 \(1 facts\)$") as err:
        core.reconcile_evidence(s._replace(gross=100, fact_gross={1: 100}, structural_only_facts=frozenset()), {})
    assert err.value.exit_code == 4
    with pytest.raises(core.ReconcileError, match="^RECONCILE_INVARIANT$"):
        core.reconcile_evidence(s._replace(identical=True), weak)

@pytest.mark.parametrize("old", [SIMPLE, "with a as (select * from addresses where priority=1) select o.region, sum(o.quantity*a.price) as revenue from orders o join a on o.customer=a.customer group by o.region", "select a.label as region, sum(o.amount) as revenue from orders o join addresses a on o.customer=a.customer group by a.label"])
def test_incomplete_zero_disappearance(case, old):
    case.execute("delete from orders where id=10; update orders set amount=0, quantity=0, customer=1")
    with reconstructed(case, old, SIMPLE.replace("group by", "where id=10 group by")) as (summary, ev):
        rec = core.reconcile(summary, ev, queries=bound(ev))
        assert summary.fact_gross == {20: 0}
        ev.old.terminal.pop()
        with pytest.raises(core.ReconcileError) as err:
            core.reconcile(summary, ev, queries=bound(ev))
        assert err.value.exit_code == 4
        fact, events = rec.facts[20], rec.facts[20].payload["old"]
        incomplete = [events[:3], *(events[:i] + events[i+1:] for i, e in enumerate(events) if e[0].startswith("Origin"))]
        for bad in (fact._replace(group_deltas={}), *(fact._replace(payload=dict(fact.payload, old=e)) for e in incomplete)):
            reject_publish(case, ev, summary, rec._replace(facts={20: bad}))

def test_artifact_roundtrip_show_read_only_and_no_overwrite(case):
    case.execute("""create or replace table orders(id hugeint, customer int, region varchar, amount decimal(12,2), status varchar); insert into orders values (10482, 1, 'East', 612.00, 'ok'), (20, 2, 'North', 50.00, NULL), (40, 4, 'West', 612.00, 'ok'), (50, 5, 'North', 50.00, 'ok'), ('170141183460469231731687303715884105727', 3, 'South', 10.00, 'ok');
        create or replace table addresses(aid int, customer int, label varchar, created int, updated int, active boolean, personal_note varchar, "address id" int, uid uuid, primary key(aid, "address id", uid));
        insert into addresses select *, aid, lpad(aid::varchar,32,'0')::uuid from (values (88, 1, 'East', 3, 1, true, 'secret-note'), (91, 1, 'West', 1, 3, true, 'secret-note'), (90, 1, 'Mid', 2, 2, true, 'secret-note'), (99, 1, 'Bad', 9, 9, false, 'secret-note'), (60, 4, 'West', 2, 1, true, 'secret-note'), (61, 4, 'East', 1, 2, true, 'secret-note'), (62, 2, 'North', 1, 1, true, 'secret-note'), (63, 5, 'North', 1, 1, true, 'secret-note'), (77, 3, 'South', 1, 1, true, 'secret-note'), (78, 3, 'South', 1, 1, true, 'secret-note')) t(aid,customer,label,created,updated,active,note);
        alter table addresses add eligible boolean default true;
        update addresses set eligible=false where aid=60;
        create table copies as select * from (values (5), (5)) t(customer)""")
    old = "with a as (select customer, label from addresses where active=true qualify row_number() over (partition by customer order by created desc)=1) select a.label as region, sum(o.amount) as revenue from orders o left join a on o.customer=a.customer group by a.label"
    new = old.replace("created", "updated").replace("active=true", "active=true and eligible=true").replace("group by", "left join copies c on o.customer=c.customer where o.status = 'ok' group by")
    case.queries(old, new)
    status, report, err, tables, _ = compare_threads(case, "--unit", "$", show_cohorts=(1, 2, 3, 4))
    assert status == 1 and not err and len(tables["cohort"]) == report.count(b"\nCohort ") == 4 and json.loads(dict(tables["meta"])["offsets"]) == [[1, 2], [3, 4]] and report.count(b"Offset:") == 2
    before, s1 = case.out.read_bytes(), case.show(10482)
    cohorts_before = [case.show_cohort(i, raw=True) for i in range(1, 5)]
    assert all(r.returncode == 0 and r.stderr == b"" for r in cohorts_before)
    assert sorted(int(line) for r in cohorts_before for line in r.stdout.decode().splitlines()) == [20, 40, 50, 10482]
    assert s1.returncode == 0 and not s1.stderr and case.out.read_bytes() == before
    assert all(needle in s1.stdout for needle in ("Fact 10482:", "Side old:", "Side new:", "'a.label'", "'sum(o.amount)'", "order by created desc", "order by updated desc", "physical_identity=('addresses', 0)", "physical_identity=('addresses', 1)", "'aid': 88", "'aid': 91", "rank=1", "rank=2", "rank=3", "Filtered:", "physical_identity=('addresses', 3)"))
    assert all(x in s1.stdout for x in ("'address id': 88", "'address id': 91", "00000000-0000-0000-0000-000000000088", "00000000-0000-0000-0000-000000000091"))
    assert all(secret not in s1.stdout and secret not in str(tables["partitions"]) and secret not in str(tables["evidence"]) for secret in ("personal_note", "secret-note"))
    assert (s2 := case.show(20)).returncode == 0 and not s2.stderr and "Casualty:" in s2.stdout and "truth='NULL'" in s2.stdout and "base_null:orders.status" in s2.stdout and "dropped=True" in s2.stdout
    with connect(str(case.out)) as db:
        db.execute("""UPDATE cohort SET movement_shape='transfer_1_to_1(-,+)',
                    signature=replace(signature,'transfer_1_to_1','transfer_1_to_1(-,+)')
                    WHERE cohort_id=(SELECT cohort_id FROM fact_delta WHERE fact_id=10482)""")
    legacy = case.show(10482)
    assert legacy.returncode == 0 and not legacy.stderr
    assert legacy.stdout == s1.stdout.replace("shape=transfer_1_to_1\n", "shape=transfer_1_to_1(-,+)\n", 1)
    def lose_opposing_winner(p):
        return [e for e in p if "join old:" not in p[0][1] or e[2].get("rank") != 3]
    for edit in (lose_opposing_winner, lambda p: [p[0]], lambda p: [e for e in p if e[0] != "Competitor"], lambda p: [e for e in p if e[0] != "Competitor" or e[2]["rank"] > 1], lambda p: [e for e in p if e[0] != "Competitor" or e[2]["rank"] == 1], lambda p: [[p[0][0], p[0][1], dict(p[0][2], winner_class=[])]], lambda p: [p[0], *(["Competitor", p[0][1], e[2]] if e[0] == "Competitor" else e for e in p[1:])]):
        case.out.write_bytes(before)
        invalid(case, 10482, "UPDATE partitions SET events_json=? WHERE partition_id=?", [(json.dumps(edit(p)), pid) for pid, raw in tables["partitions"] if (p := json.loads(raw))[0][2]["winner_class"]])
    case.out.write_bytes(before)
    invalid(case, 10482, "UPDATE evidence SET payload_json=replace(payload_json, '\"Lookup\"', '\"Other\"') WHERE fact_id=10482")
    case.out.write_bytes(before)
    case.queries("select region, count(*) as revenue from orders group by region", "select region, count(status) as revenue from orders where id <= 10482 group by region")
    assert (cnt := case.cli(out="cnt.duckdb")).returncode == 1 and not cnt.stderr and cnt.stdout.startswith("Phase 1 summary: changes detected\nCheck A: passed\n") and "Check B: passed\nCheck C: passed\n" in cnt.stdout and (case.root / "cnt.duckdb").is_file()
    assert (sh := case.show(2**127 - 1, review="cnt.duckdb")).returncode == 0 and not sh.stderr and "count_star" in sh.stdout and "membership=" in sh.stdout and "dropped=True" in sh.stdout
    cnt_cohorts = [case.show_cohort(i, review="cnt.duckdb") for i in range(1, len(dump_artifact(case.root / "cnt.duckdb")["cohort"]) + 1)]
    assert all(r.returncode == 0 and not r.stderr for r in cnt_cohorts)
    assert str(2**127 - 1) in [line for r in cnt_cohorts for line in r.stdout.splitlines()]
    invalid(case, 2**127 - 1, "UPDATE evidence SET payload_json=replace(payload_json, 'membership', 'missing')", review="cnt.duckdb")
    # Append statements after all recorded spans to keep the source slices intact.
    stored_sql = {"old": old + "; INSTALL httpfs; CREATE TABLE pwned(x INT)", "new": new + "; DROP TABLE meta"}
    with connect(str(case.out)) as db:
        db.execute("UPDATE meta SET value = ? WHERE key = 'sql'", [json.dumps(stored_sql)])
    sentinel = case.out.read_bytes()
    show = case.show(10482)
    assert show.returncode == 0 and show.stdout == s1.stdout and not show.stderr and case.out.read_bytes() == sentinel
    cohorts_after = [case.show_cohort(i, raw=True) for i in range(1, 5)]
    assert [(r.returncode, r.stdout, r.stderr) for r in cohorts_after] == [(r.returncode, r.stdout, r.stderr) for r in cohorts_before]
    assert case.out.read_bytes() == sentinel
    with core.open_review(str(case.out)) as review:
        settings = dict(review.db.execute("SELECT name, value FROM duckdb_settings()").fetchall())
        assert all(settings.get(k) == "false" for k in SETTINGS)
        assert review.db.execute("SELECT current_setting('enable_external_access')").fetchone() == (False,)
        assert review.db.execute("SELECT readonly FROM duckdb_databases() WHERE database_name='review'").fetchone() == (True,)
    assert case.out.read_bytes() == sentinel
    assert (dup := case.cli(out="review.duckdb")).returncode == 2 and not dup.stdout and dup.stderr == "OUTPUT_EXISTS\n" and case.out.read_bytes() == sentinel
    with reconstructed(case, old, new) as (summ, ev):
        rec, missing = core.reconcile(summ, ev, queries=bound(ev)), case.root / "missing.duckdb"
        for bad in (rec._replace(partitions=tuple(map(lose_opposing_winner, rec.partitions))), rec._replace(partitions=()), rec._replace(partitions=rec.partitions[:1]), rec._replace(partitions=tuple(p[:1] for p in rec.partitions)), rec._replace(partitions=tuple(reversed(rec.partitions)))):
            reject_publish(case, ev, summ, bad, missing)
        for result, error in ((rec, "OUTPUT_EXISTS"), (rec._replace(facts={}), "UNRECONCILED"), (rec._replace(cohorts=()), "UNRECONCILED")):
            with pytest.raises(ValueError, match=error):
                core.write_artifact(case.out, ev.old.query, ev.new.query, summ, result, [], {}, case.args())
        assert case.out.read_bytes() == sentinel and not list(case.root.glob(".tieout-*"))
        ev.old.stages[0].operation.partitions[1].pop()
        with pytest.raises(core.ReconcileError, match="CHECK_C") as err:
            core.write_artifact(missing, ev.old.query, ev.new.query, summ, core.reconcile(summ, ev, queries=bound(ev)), [], {}, case.args())
        assert err.value.exit_code == 4 and not missing.exists()

def test_parquet_fact_artifact_roundtrip(case):
    path = case.root / "orders.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("select * from orders order by id desc").write_parquet(str(path))
    old = SIMPLE.replace("orders", "sales")
    case.queries(old, old.replace("group by", "where id = 20 group by"))
    run = case.cli("--parquet", f"sales={path}", fact="sales.id", out=case.out)
    assert run.returncode == 1 and not run.stderr, (run.stdout, run.stderr)

    identity = ("sales", path.name, 1)
    [(fact_id, raw)] = dump_artifact(case.out)["evidence"]
    assert fact_id == 10
    payload = json.loads(raw)
    for side in ("old", "new"):
        assert [fields["physical_identity"] for kind, _, fields in payload[side] if kind == "Fact"] == [list(identity)]

    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr, (shown.stdout, shown.stderr)
    facts = [line for line in shown.stdout.splitlines() if line.startswith("  Fact:")]
    assert len(facts) == 2 and all(f"physical_identity={identity!r}" in line for line in facts)


def test_show_accepts_version_suffixes(case):
    case.queries(SIMPLE, SIMPLE.replace("group by", "where id = 20 group by"))
    changed(case, case.out)
    versions = ["0.1.0rc1", "1.4.3.post1", "28.0.0.dev0"]
    with connect(str(case.out)) as db:
        db.execute("UPDATE meta SET value=? WHERE key='versions'", [json.dumps(versions)])

    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr, (shown.stdout, shown.stderr)
    assert "Fact 10:" in shown.stdout


def test_show_roundtrips_v4_and_v5_reviews(case):
    case.queries(SIMPLE, SIMPLE.replace("group by", "where id = 10 group by"))
    changed(case, case.out)
    legacy = case.root / "legacy.duckdb"
    legacy.write_bytes(case.out.read_bytes())
    with connect(str(legacy)) as db:
        db.execute("UPDATE meta SET value='4' WHERE key='schema_version'")
        db.execute("UPDATE meta SET value=? WHERE key='summary'", [json.dumps({
            "gross": 0, "net": 0, "changed_facts": 1, "groups": [["a", 0], [None, 0]],
        })])

    v5_bytes, v4_bytes = case.out.read_bytes(), legacy.read_bytes()
    v5, v4 = case.show(20, raw=True), case.show(20, review=legacy, raw=True)
    assert v5.returncode == v4.returncode == 0 and v5.stderr == v4.stderr == b""
    assert v5.stdout == v4.stdout and v5.stdout.startswith(b"Fact 20:")
    c5, c4 = case.show_cohort(1, raw=True), case.show_cohort(1, review=legacy, raw=True)
    assert c5.returncode == c4.returncode == 0 and c5.stderr == c4.stderr == b""
    assert c5.stdout == c4.stdout == b"20\n"
    assert case.out.read_bytes() == v5_bytes and legacy.read_bytes() == v4_bytes


def test_show_validates_v5_summary(case):
    case.queries(SIMPLE, SIMPLE.replace("group by", "where id = 10 group by"))
    changed(case, case.out)
    summary = json.loads(dict(dump_artifact(case.out)["meta"])["summary"])
    first, last = summary["group_transitions"]
    invalid_summaries = [
        {k: v for k, v in summary.items() if k != "group_transitions"},
        {k: v for k, v in summary.items() if k != "outputs_equal"},
        dict(summary, outputs_equal=True),
        dict(summary, outputs_equal=0),
        dict(summary, group_transitions=[last, first]),
        dict(summary, group_transitions=[first, first]),
        dict(summary, group_transitions=[first]),
        *(dict(summary, group_transitions=[first, [None, old, new]]) for old, new in (
            ([1, None], [False, None]),
            ([True, False], [False, None]),
            ([True, 0.0], [False, None]),
            ([True, None], [False, 0]),
            ([False, None], [False, None]),
            ([True, 1], [False, None]),
        )),
    ]
    for bad in invalid_summaries:
        invalid(case, 20, "UPDATE meta SET value=? WHERE key='summary'", [[json.dumps(bad)]])
    with connect(str(case.out)) as db:
        db.execute("UPDATE meta SET value=? WHERE key='summary'", [json.dumps(summary)])
    for version in ("6", "5.0"):
        invalid(case, 20, "UPDATE meta SET value=? WHERE key='schema_version'", [[version]])


def test_show_rejects_differing_v5_outputs_without_changed_facts(case):
    case.execute("create or replace table orders(id int, region varchar, amount int);"
                 "insert into orders values (1, 'East', 0), (2, 'East', 10)")
    query = "select region, sum(amount) as revenue from orders where id <= 1 group by region"
    case.queries(query, query)
    assert (clean := case.cli(out="review.duckdb")).returncode == 0 and not clean.stderr
    empty = dump_artifact(case.out)
    summary = json.loads(dict(empty["meta"])["summary"])
    assert empty["fact_delta"] == empty["evidence"] == empty["cohort"] == []
    assert summary == {"gross": 0, "net": 0, "changed_facts": 0, "groups": [["East", 0]],
                       "outputs_equal": True, "group_transitions": [["East", [True, 0], [True, 0]]]}
    assert (run := case.show(1)).returncode == 2 and not run.stdout and run.stderr == "FACT_NOT_FOUND\n"
    assert (miss := case.show_cohort(1)).returncode == 2 and not miss.stdout and miss.stderr == "COHORT_NOT_FOUND\n"
    tampered = dict(summary, outputs_equal=False, group_transitions=[["East", [True, 0], [False, None]]])
    invalid(case, 1, "UPDATE meta SET value=? WHERE key='summary'", [[json.dumps(tampered)]])


@pytest.mark.parametrize("units", [None, -1], ids=["null", "negative"])
def test_show_rejects_invalid_v5_count_outputs(case, units):
    old = SIMPLE.replace("sum(amount)", "count(amount)")
    case.queries(old, old.replace("group by", "where id = 20 group by"))
    changed(case, case.out)
    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr

    summary = json.loads(dict(dump_artifact(case.out)["meta"])["summary"])
    unchanged = summary["group_transitions"][-1]
    assert unchanged == [None, [True, 0], [True, 0]]
    # Keep the transition unchanged and its delta zero while corrupting both outputs.
    unchanged[1:] = [[True, units], [True, units]]
    invalid(case, 10, "UPDATE meta SET value=? WHERE key='summary'", [[json.dumps(summary)]])


def test_unsupported_link(case, monkeypatch):
    case.queries(SIMPLE, SIMPLE.replace("group by", "where id = 10 group by"))
    assert (run := case.cli(out="good.duckdb")).returncode == 1 and not run.stderr and run.stdout.startswith("Phase 1 summary: changes detected\nCheck A: passed\n") and "Check B: passed\nCheck C: passed\n" in run.stdout and (case.root / "good.duckdb").is_file() and (sh := case.show(20, review="good.duckdb")).returncode == 0 and not sh.stderr and sh.stdout.startswith("Fact 20:")
    (case.root / "sitecustomize.py").write_text("import errno, os\ndef fail(*args): raise OSError(errno.ENOTSUP, 'unsupported')\nos.link = fail\n")
    monkeypatch.setenv("PYTHONPATH", str(case.root))
    assert case.reject(2) == "OUTPUT_PUBLISH\n" and not list(case.root.glob(".tieout-*"))

@pytest.mark.parametrize("selector", [("--fact", "20"), ("--cohort", "1")], ids=["fact", "cohort"])
@pytest.mark.parametrize("setting", SETTINGS)
def test_show_fence_propagates_exit_6(tmp_path, monkeypatch, capsys, selector, setting):
    setup = str(tmp_path / "setup.duckdb")
    rows = ", ".join(f"('{s}', '{'true' if s == setting else 'false'}')" for s in SETTINGS)
    with connect(setup) as db:
        db.execute(f"CREATE MACRO duckdb_settings() AS TABLE SELECT * FROM (VALUES {rows}) AS t(name, value)")
    monkeypatch.setattr(core, "connect", partial(connect, setup))
    monkeypatch.setattr(sys, "argv", ["tieout", "show", setup, *selector])
    assert cli.main() == 6 and capsys.readouterr() == ("", "EXTENSIONS\n")


def test_show_cohort_numeric_order_errors_and_settings(case, monkeypatch):
    case.execute("create or replace table orders(id hugeint, region varchar, amount decimal(12,2));"
                 "insert into orders values (10, 'East', 5.00), (-5, 'East', 5.00), (2, 'East', 5.00), ('170141183460469231731687303715884105727', 'East', 5.00), (99, 'West', 1.00)")
    case.queries(SIMPLE, SIMPLE.replace("group by", "where region = 'West' group by"))
    changed(case, case.out)
    before = case.out.read_bytes()
    listed = case.show_cohort(1, raw=True)
    assert listed.returncode == 0 and listed.stderr == b""
    assert listed.stdout == f"-5\n2\n10\n{2**127 - 1}\n".encode()
    assert case.out.read_bytes() == before

    observed: list[dict[str, str]] = []
    real_connect = core.connect
    def spy_connect(*args, **kwargs):
        db = real_connect(*args, **kwargs)
        observed.append(dict(db.execute("SELECT name, value FROM duckdb_settings()").fetchall()))
        return db
    monkeypatch.setattr(core, "connect", spy_connect)
    assert core.show_cohort(str(case.out), "1") == f"-5\n2\n10\n{2**127 - 1}"
    assert len(observed) == 1 and all(observed[0].get(k) == "false" for k in SETTINGS)
    assert case.out.read_bytes() == before

    assert (miss := case.show_cohort(2)).returncode == 2 and not miss.stdout and miss.stderr == "COHORT_NOT_FOUND\n"
    for bad in ("0", "-1", "01", "abc", "1.5", "", str(2**31)):
        assert (r := case.show_cohort(bad)).returncode == 2 and not r.stdout and r.stderr == "CONTRACT\n"
    for path in ("missing.duckdb", "s3://bucket/a.duckdb", "*.duckdb"):
        assert (r := case.show_cohort(1, review=path)).returncode == 2 and not r.stdout and r.stderr == "LOCAL_PATH\n"
    for args in ([case.out], [case.out, "--fact", "10", "--cohort", "1"], [case.out, "--cohort", "1", "--fact", "10"]):
        r = case.show_args(*args)
        assert r.returncode == 2 and not r.stdout and r.stderr
    for sql in (
        "DELETE FROM cohort",
        "DELETE FROM fact_delta WHERE fact_id = 10",
        "UPDATE cohort SET fact_count = 3 WHERE cohort_id = 1",
        "UPDATE cohort SET fact_count = 0 WHERE cohort_id = 1",
        "UPDATE cohort SET gross = '0' WHERE cohort_id = 1",
        "UPDATE cohort SET movement_shape = NULL WHERE cohort_id = 1",
        "UPDATE cohort SET vector_json = '[]' WHERE cohort_id = 1",
        "UPDATE meta SET value = '6' WHERE key = 'schema_version'",
    ):
        case.out.write_bytes(before)
        with connect(str(case.out)) as db:
            db.execute(sql)
        r = case.show_cohort(1)
        assert r.returncode == 2 and not r.stdout and r.stderr == "INVALID_ARTIFACT\n", (sql, r.stdout, r.stderr)


def test_malformed_artifacts_rejected(case):
    case.queries(SIMPLE, SIMPLE.replace("group by", "where id = 10 group by"))
    assert (run := case.cli(out="good.duckdb")).returncode == 1 and not run.stderr and run.stdout.startswith("Phase 1 summary: changes detected\nCheck A: passed\n") and "Check B: passed\nCheck C: passed\n" in run.stdout and (case.root / "good.duckdb").is_file()
    good = (case.root / "good.duckdb").read_bytes()
    assert all((r := case.show(f, review="good.duckdb")).returncode == 2 and not r.stdout and r.stderr == "CONTRACT\n" for f in ("abc", "1.5", "1_0", str(2**127)))
    assert all((r := case.show(20, review=p)).returncode == 2 and not r.stdout and r.stderr == "LOCAL_PATH\n" for p in ("missing.duckdb", "s3://bucket/a.duckdb", "*.duckdb"))
    (case.root / "corrupt.duckdb").write_bytes(b"not a duckdb file")
    assert (r := case.show(20, review="corrupt.duckdb")).returncode == 2 and not r.stdout and r.stderr == "INVALID_ARTIFACT\n"
    mutations = ["UPDATE meta SET value='true' WHERE key='summary'", "UPDATE meta SET value='\"abc\"' WHERE key='versions'", "UPDATE meta SET value=replace(value, 'orders.id', 'orders') WHERE key='contract'", "UPDATE fact_delta SET gross='-1'", "UPDATE fact_delta SET gross='00'", *(f"UPDATE evidence SET payload_json=replace(payload_json, 'Origin {role}', 'Other')" for role in ("group", "measure")), "UPDATE evidence SET payload_json=replace(payload_json, 'orders@orders:orders.region', 'orders.orders:orders@region')", "UPDATE evidence SET payload_json=replace(payload_json, 'orders@orders:orders.amount', 'orders.orders:orders@amount')",
        "DROP TABLE evidence", "CREATE TABLE extra(x INT)", "CREATE VIEW sneaky AS SELECT 1 AS x", "CREATE MACRO evil(x) AS x + 1", "DROP TABLE meta; CREATE VIEW meta AS SELECT 'format' AS key, '\"tieout.review\"' AS value", "DROP TABLE evidence; CREATE TABLE evidence(fact_id BIGINT, categories_json VARCHAR, payload_json VARCHAR)", "UPDATE meta SET value = '1' WHERE key = 'schema_version'", "UPDATE meta SET value = '\"other\"' WHERE key = 'format'", "UPDATE meta SET value = '{\"check_a\":\"passed\",\"check_b\":\"failed\",\"check_c\":\"passed\",\"reconciled\":false}' WHERE key = 'checks'", "UPDATE meta SET value = '{bad json' WHERE key = 'summary'", "UPDATE evidence SET payload_json = '{bad json' WHERE fact_id = 20", "DELETE FROM evidence WHERE fact_id = 20", "DELETE FROM cohort", "DELETE FROM sources", "UPDATE sources SET text=NULL", "UPDATE sources SET text=' ' WHERE side='new'",
        *(f"UPDATE fact_delta SET states_json='[[null,[{state}],[false,0,0,null]]]'" for state in ("true,-7,0,null", "true,1,2,1", "true,1,0,false", "1,1,0,null", "true,true,0,null", "true,1,0.0,null")), "UPDATE meta SET value = '[]' WHERE key = 'versions'", "UPDATE fact_delta SET states_json = '[]'", "DELETE FROM meta WHERE key = 'contract'", "UPDATE cohort SET vector_json='{bad'", "UPDATE cohort SET vector_json='[]'", "UPDATE cohort SET vector_json='[[null,1.5]]'", "UPDATE cohort SET vector_json='[[null,true]]'", "UPDATE cohort SET vector_json='[[null,999999]]'", "UPDATE cohort SET gross='-1'", "UPDATE cohort SET gross='00'", "UPDATE cohort SET gross='10'", "UPDATE cohort SET fact_count=0", "UPDATE cohort SET movement_shape='gain'", "UPDATE cohort SET signature=replace(signature,'structural','gain')"]
    for sql in mutations:
        case.out.write_bytes(good)
        invalid(case, 20, sql)

@pytest.mark.parametrize("edit", [
    pytest.param("text=replace(text, 'id=10', 'id=20')", id="opposite-side-predicate"),
    pytest.param("start_offset=start_offset+1000, end_offset=end_offset+1000", id="out-of-bounds"),
])
def test_inconsistent_source_slices_rejected(case, edit):
    old = SIMPLE.replace("group by", "where id=20 group by")
    new = SIMPLE.replace("group by", "where id=10 group by")
    case.queries(old, new)
    changed(case, "review.duckdb")
    invalid(case, 20, f"UPDATE sources SET {edit} WHERE side='new' AND kind='predicate'")

@pytest.mark.parametrize("mutation", [
    pytest.param("""
        UPDATE sources AS target
        SET start_offset=replacement.start_offset, end_offset=replacement.end_offset, text=replacement.text
        FROM sources AS replacement
        WHERE target.side='new' AND target.kind='predicate' AND target.text='id=10'
          AND replacement.side=target.side AND replacement.kind='predicate' AND replacement.text='amount>0'
    """, id="same-side-predicate-swap"),
    pytest.param("""
        UPDATE sources SET line=9999, col=9999, end_line=9999, end_col=9999
        WHERE side='new' AND kind='projection' AND text='region'
    """, id="out-of-range-coordinates"),
])
def test_inconsistent_source_coordinates_rejected(case, mutation):
    case.execute("UPDATE orders SET amount=5 WHERE id=20")
    new = SIMPLE.replace("group by", "\nwhere id=10\n  and amount>0\ngroup by")
    case.queries(SIMPLE, new)
    changed(case, "review.duckdb")
    show = case.show(20)
    assert show.returncode == 0 and not show.stderr and "Casualty: predicate new:2:7-2:12 'id=10'" in show.stdout
    invalid(case, 20, mutation)

def test_corrupted_joins_units_and_side_sources(case):
    def check_bad(s, ev, rec, raw, fid, side, bad_events, queries=None):
        bad_facts = rec.facts | {fid: rec.facts[fid]._replace(payload=rec.facts[fid].payload | {side: bad_events})}
        with pytest.raises(core.ReconcileError):
            core.check_coverage(s, bad_facts, rec.partitions, queries)
        reject_publish(case, ev, s, rec._replace(facts=bad_facts), case.root / "bad.duckdb")
        case.out.write_bytes(raw)
        invalid(case, fid, "UPDATE evidence SET payload_json=? WHERE fact_id=?", [[json.dumps({"old": rec.facts[fid].payload["old"], "new": rec.facts[fid].payload["new"]} | {side: bad_events}), fid]])
    # Missing Join and partial-pruning Casualty must fail both publication and show.
    case.execute("delete from orders where id=20; create table aux as select * from (values (1,'ok'), (1,'drop')) t(customer,flag)")
    old = "select o.region, sum(o.amount) as revenue from orders o join aux a on o.customer=a.customer group by o.region"
    with reconstructed(case, old, old.replace("group by", "where a.flag='ok' group by")) as (s, ev):
        rec = core.reconcile(s, ev, queries=bound(ev))
    changed(case, case.out)
    raw, evs = case.out.read_bytes(), rec.facts[10].payload["new"]
    assert any(e[0] == "Join" for e in evs) and any(e[0] == "Casualty" and e[2]["fatal"] == "copy_pruned_filter" for e in evs)
    for drop in ("Join", "Casualty"):
        check_bad(s, ev, rec, raw, 10, "new", [e for e in evs if e[0] != drop])
    # Altered SUM units, NULL units, and opposite-side / wrong-span source refs.
    case.out.unlink()
    case.execute("create or replace table orders(id int, region varchar, amount decimal(12,2), alt decimal(12,2), status varchar); insert into orders values (10,'East',10.00,15.00,'ok'), (20,'West',NULL,5.00,NULL)")
    with reconstructed(case, "select o.region, sum(o.amount) as revenue from orders o group by o.region", "select o.region, sum(o.alt) as revenue from orders o group by o.region") as (s, ev):
        rec = core.reconcile(s, ev, queries=bound(ev))
    changed(case, case.out)
    raw, old_e, new_e, old20 = case.out.read_bytes(), rec.facts[10].payload["old"], rec.facts[10].payload["new"], rec.facts[20].payload["old"]
    for u in (9001, None):
        check_bad(s, ev, rec, raw, 10, "new", [(k, r, dict(f, units=u) if k == "Terminal" else f) for k, r, f in new_e])
    check_bad(s, ev, rec, raw, 20, "old", [(k, r, dict(f, units=0) if k == "Terminal" else f) for k, r, f in old20])
    for idx in (1, 0):
        check_bad(s, ev, rec, raw, 10, "new", [(k, old_e[idx][1] if r == new_e[idx][1] else r, f) for k, r, f in new_e])
    wrong_col = core.span_ref(next(src for src in ev.new.query.sources if src.kind == "column" and src != ev.new.query.group_span))
    check_bad(s, ev, rec, raw, 10, "new", [(k, wrong_col if r == new_e[0][1] else r, f) for k, r, f in new_e], (ev.old.query, ev.new.query))
    case.out.unlink()
    case.execute("create or replace table orders(id int, customer int, region varchar, amount decimal(12,2), status varchar); insert into orders values (1,1,'East',10.00,'ok'), (20,2,'East',10.00,NULL); create or replace table dim as select * from (values (1,'East'), (2,'East')) t(customer,label)")
    with reconstructed(case, q_join := "select d.label as region, sum(o.amount) as revenue from orders o join dim d on o.customer=d.customer group by d.label", q_join.replace("group by", "where o.id<0 group by")) as (s, ev):
        rec = core.reconcile(s, ev, queries=bound(ev))
    changed(case, case.out)
    assert (s1 := case.show(1)).returncode == 0 and not s1.stderr and "fact_id=1 " in s1.stdout and "('dim', 0)" in s1.stdout
    raw, swapped = case.out.read_bytes(), rec.facts | {1: rec.facts[20], 20: rec.facts[1]}
    with pytest.raises(core.ReconcileError):
        core.check_coverage(s, swapped, rec.partitions, (ev.old.query, ev.new.query))
    for bad_facts in (swapped, rec.facts | {1: rec.facts[20]}, rec.facts | {1: rec.facts[1]._replace(categories=(("CASUALTY",),))}):
        reject_publish(case, ev, s, rec._replace(facts=bad_facts), case.root / "bad.duckdb")
    invalid(case, 1, "UPDATE evidence SET payload_json=CASE fact_id WHEN 1 THEN (SELECT payload_json FROM evidence WHERE fact_id=20) ELSE (SELECT payload_json FROM evidence WHERE fact_id=1) END")
    for side, bad_ev in (("new", rec.facts[20].payload["new"]), ("old", [(k, r, {kk: vv for kk, vv in f.items() if kk != "fact_id"} if k == "Fact" else f) for k, r, f in rec.facts[1].payload["old"]]), ("old", [(k, r, dict(f, fact_id=True) if k == "Fact" else f) for k, r, f in rec.facts[1].payload["old"]]), ("old", [(k, r, dict(f, columns=["d.dim:dim@label"]) if k == "Group source" else f) for k, r, f in rec.facts[1].payload["old"]]), *(("new", [(k, r, dict(f, columns=[c]) if k == sk else f) for k, r, f in rec.facts[1].payload["new"]]) for sk, c in (("Group source", "x:garbage"), ("Measure source", "x:garbage"), ("Group source", "bogus@bogus:bogus.label"), ("Group source", "d@dim:orders.label")))):
        check_bad(s, ev, rec, raw, 1, side, bad_ev)
    case.out.write_bytes(raw)
    invalid(case, 20, """UPDATE cohort SET signature='["loss",[["CASUALTY"]]]'""")
    # COUNT(*) membership/units and COUNT(col) NULL units without replaying stored SQL.
    case.out.unlink()
    with reconstructed(case, "select o.region, count(*) as revenue from orders o group by o.region", "select o.region, count(o.status) as revenue from orders o group by o.region") as (s, ev):
        rec = core.reconcile(s, ev, queries=bound(ev))
    changed(case, case.out)
    raw, old_c, new_c = case.out.read_bytes(), rec.facts[20].payload["old"], rec.facts[20].payload["new"]
    check_bad(s, ev, rec, raw, 20, "old", [(k, r, dict(f, units=0) if k == "Terminal" else f) for k, r, f in old_c])
    check_bad(s, ev, rec, raw, 20, "old", [(k, r, dict(f, membership={"o": ["orders", 99]}) if k == "Terminal" else f) for k, r, f in old_c])
    for u in (1, None):
        check_bad(s, ev, rec, raw, 20, "new", [(k, r, dict(f, units=u) if k == "Terminal" else f) for k, r, f in new_c])

def test_null_join_key_ignores_shared_filtered_candidate(case):
    case.execute("create or replace table orders(id int, f1 int, f2 int, f3 int, region varchar, amount decimal(12,2)); insert into orders values (1, 99, NULL, 7, 'East', 50.00), (2, 10, 20, 8, 'East', 10.00); create or replace table dim(k1 int, k2 int, k3 int, label varchar, active boolean); insert into dim values (10, NULL, 7, 'West', false)")
    old = "select o.region, sum(o.amount) as revenue from orders o left join dim d on o.f3 = d.k3 group by o.region"
    for joins in ("left join c c1 on o.f1 = c1.k1 left join c c2 on o.f2 = c2.k2", "left join c c2 on o.f2 = c2.k2 left join c c1 on o.f1 = c1.k1"):
        case.out.unlink(missing_ok=True)
        case.queries(old, f"with c as (select * from dim where active = true) select c2.label as region, sum(o.amount) as revenue from orders o {joins} group by c2.label")
        assert "Cohort 1: gross $50.00" in (report := changed(case, case.out)) and report.count("unmatched_key") == 2 and "filtered_in_dim" not in report
        s1, s2 = case.show(1), case.show(2)
        assert s1.returncode == 0 and not s1.stderr and "counter_witnesses=[] key=None occurrence='c2'" in s1.stdout and "Filtered:" not in s1.stdout and "filtered_in_dim" not in s1.stdout
        assert s2.returncode == 0 and not s2.stderr and "key=10 occurrence='c1'" in s2.stdout and "Filtered:" in s2.stdout and "('dim', 0)" in s2.stdout

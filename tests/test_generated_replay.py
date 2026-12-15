from pathlib import Path
from tempfile import TemporaryDirectory

from conftest import Case
from hypothesis import given, settings
from replay_fixtures import enumerate_copies
from test_generated_phase1 import load_pair
from test_replay import reconstruct
from tie_fixtures import pair_fixtures

from tieout.core.frontend import Source


def physical(row_id):
    fact, stage, path = row_id
    assert type(fact) is int and path[0] == ("orders", fact)
    assert stage.side == "new"
    return tuple(None if isinstance(w, Source) else w[-1] for w in path)


def test_generated_replay():
    with TemporaryDirectory() as folder:
        case = Case(Path(folder))
        checked = 0

        @given(pair_fixtures())
        @settings(max_examples=110, deadline=None, database=None, derandomize=True)
        def verify(pair):
            nonlocal checked
            dead, live = enumerate_copies(pair)
            load_pair(case, pair)
            # Disjoint labels force reconstruction for every fact including all-NULL losses.
            case.execute("alter table orders add column baseline varchar default 'before'")
            old = "select baseline as region, sum(amount) as revenue from orders group by baseline"
            alias, order = ("dim", "desc nulls first") if pair.new.descending else ("c", "asc")
            new = f"""with d as (select * from candidates where eligible=true
                qualify row_number() over(partition by customer order by priority {order})=1),
                gs as (select * from gates where eligible=true)
                select g.label as region, sum(o.amount) as revenue from orders o
                {"inner" if pair.new.gate_mode == "inner" else "left"} join gs g on g.k=o.gate
                {"inner" if pair.old.descending else "left"} join d {alias} on {alias}.customer=o.customer
                where o.eligible=true and g.flag is null group by g.label"""
            s, e = reconstruct(case, old, new)
            assert s.changed_facts == set(range(len(pair.facts)))
            assert all(type(f) is int for f, _ in s.old_contributions | s.new_contributions)
            assert [t.row.fact for t in e.old.terminal] == list(range(len(pair.facts)))
            assert [physical(t.row.id) for t in e.new.terminal] == live
            assert e.new.dropped == s.changed_facts - {path[0] for path in live}
            for i, stage in enumerate(e.new.stages):
                assert {physical(key) for key in stage.deaths} == set(dead[i])
                for row in stage.rows:
                    assert physical(row.parent)[0] == row.fact == physical(row.id)[0]
            checked += 1

        verify()
        assert checked >= 100

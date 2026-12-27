from collections import Counter

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from replay_fixtures import enumerate_copies
from test_generated_phase1 import load_pair
from test_replay import reconstruct, reconstructed
from tie_fixtures import Candidate, pair_fixtures

from tieout.core.frontend import Source
from tieout.core.replay import ReplayError, bind_query, check_b, check_c, query_lookups
from tieout.core.snapshot import connect


def physical(row_id, relation="orders", filename=None):
    fact, stage, path = row_id
    expected_root = (relation, filename, fact) if filename is not None else (relation, fact)
    assert type(fact) is int and path[0] == expected_root
    assert stage.side == "new"
    return tuple(None if isinstance(w, Source) else w[-1] for w in path)


def _prepare_replay_case(case, pair, layout):
    load_pair(case, pair)
    # Disjoint labels force reconstruction for every fact including all-NULL losses.
    case.execute("alter table orders add column baseline varchar default 'before'")
    rels = {"orders": "orders", "candidates": "candidates", "gates": "gates"}
    files, filenames, fact = (), {}, "orders.id"
    if layout != "duckdb":
        export = ["candidates", "gates"] if layout == "parquet_dim" else ["orders", "candidates", "gates"]
        regs = []
        with connect(str(case.db), read_only=True) as db:
            for name in export:
                path = case.root / f"{name}.parquet"
                db.sql(f"SELECT * FROM {name} ORDER BY rowid").write_parquet(str(path))
                relation = f"pq_{name}"
                rels[name] = relation
                filenames[relation] = path.name
                regs.append(f"{relation}={path}")
        files = tuple(regs)
        if layout == "parquet_both":
            fact = f"{rels['orders']}.id"
    old = f"select baseline as region, sum(amount) as revenue from {rels['orders']} group by baseline"
    alias, order = ("dim", "desc nulls first") if pair.new.descending else ("c", "asc")
    new = f"""with d as (select * from {rels['candidates']} where eligible=true
        qualify row_number() over(partition by customer order by priority {order})=1),
        gs as (select * from {rels['gates']} where eligible=true)
        select g.label as region, sum(o.amount) as revenue from {rels['orders']} o
        {"inner" if pair.new.gate_mode == "inner" else "left"} join gs g on g.k=o.gate
        {"inner" if pair.old.descending else "left"} join d {alias} on {alias}.customer=o.customer
        where o.eligible=true and g.flag is null group by g.label"""
    return old, new, files, fact, rels, filenames


def test_generated_replay(case):
    checked = 0

    @given(pair_fixtures())
    @settings(max_examples=110, deadline=None, database=None, derandomize=True)
    def verify(pair):
        nonlocal checked
        dead, live = enumerate_copies(pair)
        old, new, _, _, _, _ = _prepare_replay_case(case, pair, "duckdb")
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


def test_generated_replay_adversarial_tampering(case):
    stats: Counter[str] = Counter()

    def assert_rejected(trace, states, summary, lookups, binding):
        check_b(trace, states, summary.changed_facts)
        for extra in (None, lookups):
            with pytest.raises(ReplayError, match="^CHECK_C$") as err:
                check_c(trace, summary.changed_facts, summary.scale, lookups=extra, snap=trace.query.snap, query=binding)
            assert err.value.exit_code == 4

    def fabricated_identities(identity, is_parquet):
        rel, row = identity[0], identity[-1]
        if is_parquet:
            return [(rel, row), (rel, "wrong.parquet", row), (*identity[:-1], 999_999)]
        return [(rel, f"{rel}.parquet", row), (*identity[:-1], 999_999)]

    @st.composite
    def adversarial_cases(draw):
        pair = draw(pair_fixtures())
        layout = draw(st.sampled_from(["duckdb", "parquet_dim", "parquet_both"]))
        if draw(st.booleans()):
            cust = next((f[0] for f in pair.facts if f[0] is not None), 1)
            facts = list(pair.facts)
            if all(f[0] is None for f in facts):
                f0 = facts[0]
                facts[0] = (cust, *f0[1:])
            candidates = list(pair.candidates) + [
                Candidate(cust, "East", 1, 100, True),
                Candidate(cust, "West", 2, 200, True),
                Candidate(cust, "Drop", 1, 50, False),
            ]
            pair = pair._replace(facts=facts, candidates=candidates)
        return pair, layout

    @given(adversarial_cases())
    @settings(max_examples=120, deadline=None, database=None, derandomize=True)
    def verify(case_data):
        pair, layout = case_data
        backend = "duckdb" if layout == "duckdb" else "parquet"
        dead, live = enumerate_copies(pair)
        old, new, files, fact, rels, filenames = _prepare_replay_case(case, pair, layout)
        with reconstructed(case, old, new, *files, fact=fact) as (s, e):
            order_rel, order_file = rels["orders"], filenames.get(rels["orders"])
            assert [physical(t.row.id, order_rel, order_file) for t in e.new.terminal] == live
            assert e.new.dropped == s.changed_facts - {path[0] for path in live}
            for i, stage in enumerate(e.new.stages):
                assert {physical(key, order_rel, order_file) for key in stage.deaths} == set(dead[i])

            old_b, new_b = bind_query(e.old.query), bind_query(e.new.query)
            lookups = query_lookups(e.old.query) + query_lookups(e.new.query)
            check_c(e.old, s.changed_facts, s.scale, lookups=lookups, snap=e.old.query.snap, query=old_b)
            check_c(e.new, s.changed_facts, s.scale, lookups=lookups, snap=e.new.query.snap, query=new_b)

            # 1. Fact identity tampering: DuckDB/Parquet format swap, wrong filename, nonexistent row, and row swap.
            b0 = e.old.roots[0].bindings[e.old.query.base]
            orig = b0.identity
            for bad in fabricated_identities(orig, order_file is not None):
                b0.identity = bad
                assert_rejected(e.old, s.old_contributions, s, lookups, old_b)
            b0.identity = orig
            stats["fact_identity"] += 1

            if len(e.old.roots) >= 2:
                b1 = e.old.roots[1].bindings[e.old.query.base]
                b0.identity, b1.identity = b1.identity, b0.identity
                assert_rejected(e.old, s.old_contributions, s, lookups, old_b)
                b0.identity, b1.identity = b1.identity, b0.identity
                stats["fact_swap"] += 1

            # 2. Drop a losing dedupe competitor from the deduped dimension.
            dedupe = e.new.stages[1].operation
            qualify = dedupe.lookup.qualify
            for rows in dedupe.partitions.values():
                loser = next((b for b in rows if b.ranks[qualify] > 1), None)
                if loser is not None:
                    orig_cands, orig_part = list(dedupe.candidates), list(rows)
                    dedupe.candidates.remove(loser)
                    rows.remove(loser)
                    assert_rejected(e.new, s.new_contributions, s, lookups, new_b)
                    dedupe.candidates[:] = orig_cands
                    rows[:] = orig_part
                    stats["losing_competitor"] += 1
                    stats[f"losing_competitor_{backend}"] += 1
                    break

            # 3. Drop a filtered-out dimension candidate from either dimension CTE.
            for dim in (e.new.stages[0].operation, dedupe):
                filtered = next((b for b in dim.candidates if any(v is not True for v in b.filters.values())), None)
                if filtered is not None:
                    orig_cands = list(dim.candidates)
                    dim.candidates.remove(filtered)
                    assert_rejected(e.new, s.new_contributions, s, lookups, new_b)
                    dim.candidates[:] = orig_cands
                    stats["filtered_candidate"] += 1
                    stats[f"filtered_candidate_{backend}"] += 1
                    break

            # 4. Fabricate/swap dimension candidate physical identities.
            tampered_dim_id = False
            swapped_dim = False
            for dim in (e.new.stages[0].operation, dedupe):
                if dim.candidates and not tampered_dim_id:
                    c0 = dim.candidates[0]
                    orig = c0.identity
                    for bad in fabricated_identities(orig, dim.lookup.relation in filenames):
                        c0.identity = bad
                        assert_rejected(e.new, s.new_contributions, s, lookups, new_b)
                    c0.identity = orig
                    tampered_dim_id = True
                    stats["dim_identity"] += 1
                if len(dim.candidates) >= 2 and not swapped_dim:
                    c0, c1 = dim.candidates[0], dim.candidates[1]
                    c0.identity, c1.identity = c1.identity, c0.identity
                    assert_rejected(e.new, s.new_contributions, s, lookups, new_b)
                    c0.identity, c1.identity = c1.identity, c0.identity
                    swapped_dim = True
                    stats["dim_swap"] += 1

            # Restored traces must remain valid under Check C.
            check_c(e.old, s.changed_facts, s.scale, lookups=lookups, snap=e.old.query.snap, query=old_b)
            check_c(e.new, s.changed_facts, s.scale, lookups=lookups, snap=e.new.query.snap, query=new_b)
            stats["checked"] += 1
            stats[layout] += 1

    verify()
    assert stats["checked"] >= 100
    assert min(stats["duckdb"], stats["parquet_dim"], stats["parquet_both"]) > 0
    assert min(stats["losing_competitor_duckdb"], stats["losing_competitor_parquet"]) > 0
    assert min(stats["filtered_candidate_duckdb"], stats["filtered_candidate_parquet"]) > 0
    assert min(stats["fact_identity"], stats["fact_swap"], stats["dim_identity"], stats["dim_swap"]) > 0

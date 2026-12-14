from collections import Counter
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from conftest import Case
from hypothesis import given, settings
from tie_fixtures import duplicate_gate, expected_ties, fixtures, many_valued_lookup

from tieout.core.frontend import Query
from tieout.core.preflight import audit, prepare
from tieout.core.snapshot import Fence, connect, snapshot


def load_rows(case, data):
    with connect(str(case.db)) as db:
        db.execute("""
            create or replace table orders(id int, customer int, gate int, amount decimal(12,2),
                                           eligible boolean, region varchar);
            create table candidates(customer int, label varchar, priority int, price decimal(9,2),
                                    eligible boolean);
            create table gates(k int, eligible boolean, flag int);
        """)
        db.executemany("insert into orders values (?, ?, ?, ?, ?, 'X')", [
            (i, f.customer, f.gate, Decimal(f.cents).scaleb(-2) if f.cents is not None else None, f.eligible)
            for i, f in enumerate(data.facts)
        ])
        db.executemany("insert into candidates values (?, ?, ?, ?, ?)", data.candidates)
        db.executemany("insert into gates values (?, ?, ?)", data.gates)


def template(data):
    alias = "shipping" if data.descending else "a"
    order = "desc nulls first" if data.descending else "asc"
    group = "o.region" if data.group_on_fact else f"{alias}.place"
    expr = {"amount": "sum(o.amount)", "count": "count(*)",
            "price": f"sum({alias}.price)", "product": f"sum(o.id * {alias}.price)"}[data.measure]
    required = data.mode == "required"
    qualify = "qualify row_number() over(partition by k order by flag) = 1" if required else ""
    gate_join = "inner" if required else data.mode
    predicate = "" if required else "and g.flag is null"
    return f"""with addr as (
        select customer as k, label as place, price from candidates where eligible=true
        qualify row_number() over(partition by customer order by priority {order}) = 1
    ), gate_input as (select * from gates where eligible=true {qualify})
    select {group} as region, {expr} as revenue from orders o
    {gate_join} join gate_input g on o.gate=g.k
    left join addr {alias} on o.customer={alias}.k
    where o.eligible=true {predicate} group by {group}"""


def test_generated_reachability():
    seen: Counter[str] = Counter()

    @given(fixtures())
    @settings(max_examples=160)
    def check(data):
        rejected = many_valued_lookup(data)
        with TemporaryDirectory() as root:
            case = Case(Path(root))
            load_rows(case, data)
            with snapshot(case.args()) as snap:
                query = Query(template(data), "old", snap, case.args())
                if rejected:
                    for threads in (1, 4):
                        snap.db.execute(f"SET threads={threads}")
                        with pytest.raises(Fence, match=r"^old:6:5 MANY_VALUED_LOOKUP$"):
                            prepare(query)
                    seen["rejected"] += 1
                    return
                snap.db.execute("SET threads=1")
                ties = audit(query, prepare(query))
                snap.db.execute("SET threads=4")
                assert audit(query, prepare(query)) == ties
        actual = {}
        for tie in ties:
            if tie.members[0][0] == "gates":
                assert not tie.harmful
                continue
            key = int(tie.partition) if tie.partition is not None else None
            assert key not in actual
            actual[key] = (tuple(i for _, i in tie.members), tie.harmful, tie.affected, tie.exposure)
        assert actual == expected_ties(data)
        seen["permitted"] += 1
        if data.measure in ("price", "product"):
            if data.mode == "required" and duplicate_gate(data):
                seen["deduped_dim"] += 1
            elif data.mode != "required":
                seen["unique_ordinary_dim"] += 1
        elif data.mode != "required" and duplicate_gate(data):
            seen["fact_fanout"] += 1

    check()
    assert seen["permitted"] >= 100
    assert seen["rejected"] > 0
    assert seen["unique_ordinary_dim"] > 0
    assert seen["deduped_dim"] > 0
    assert seen["fact_fanout"] > 0

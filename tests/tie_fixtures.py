"""Small typed inputs and a record-by-record oracle for the tie templates."""
from collections import defaultdict
from typing import NamedTuple

from hypothesis import strategies as st


class Fact(NamedTuple):
    customer: int | None
    gate: int | None
    cents: int | None
    eligible: bool | None


class Candidate(NamedTuple):
    customer: int | None
    label: str | None
    priority: int | None
    price: int | None
    eligible: bool | None


class Gate(NamedTuple):
    key: int | None
    eligible: bool | None
    flag: int | None


class Fixture(NamedTuple):
    facts: list[Fact]
    candidates: list[Candidate]
    gates: list[Gate]
    descending: bool
    mode: str
    measure: str
    group_on_fact: bool


key = st.sampled_from([1, 2, 3, None])
flag = st.sampled_from([True, False, None])
cents = st.one_of(st.none(), st.just(0), st.integers(-10000, 10000))
label = st.sampled_from([None, "East", "West"])
priority = st.sampled_from([None, 1, 2])


@st.composite
def fixtures(draw):
    mode = draw(st.sampled_from(["inner", "left", "required"]))
    measure = draw(st.sampled_from(["amount", "count", "price", "product"]))
    fanout = draw(st.booleans())
    descending = draw(st.booleans())
    group_on_fact = draw(st.booleans())
    facts = draw(st.lists(st.builds(Fact, key, key, cents, flag), max_size=6))
    candidates = draw(st.lists(st.builds(Candidate, key, label, priority, key, flag), max_size=8))
    gates = draw(st.lists(st.builds(Gate, key, flag, priority), max_size=5))
    # Include a tied pair, and vary whether the ordinary gate fans out.
    rank = draw(priority)
    candidates += [Candidate(1, None, rank, None, True), Candidate(1, draw(label), rank, 1, True)]
    gates += [Gate(2, True, None)] * (2 if fanout else 1)
    facts += [Fact(1, 2, draw(cents), True), Fact(1, draw(key), draw(cents), True)]
    return Fixture(facts, candidates, gates, descending, mode, measure, group_on_fact)


def duplicate_gate(data):
    keys = [g.key for g in data.gates if g.eligible and g.flag is None and g.key is not None]
    return len(keys) != len(set(keys))


def many_valued_lookup(data):
    return data.mode != "required" and data.measure in ("price", "product") and duplicate_gate(data)


def survivors(data):
    for fact_id, fact in enumerate(data.facts):
        if not fact.eligible:
            continue
        matches = [g for g in data.gates if g.eligible and g.key is not None and g.key == fact.gate]
        if data.mode == "required":
            if matches:
                yield fact_id, fact
        elif data.mode == "left" and not matches:
            yield fact_id, fact
        else:
            for gate in matches:
                if gate.flag is None:
                    yield fact_id, fact


def expected_ties(data):
    """Enumerate first-place rows before considering any surviving fact."""
    partitions = defaultdict(list)
    for physical, row in enumerate(data.candidates):
        if row.eligible:
            partitions[row.customer].append((physical, row))

    expected = {}
    for customer, rows in partitions.items():
        priorities = [row.priority for _, row in rows if row.priority is not None]
        if not priorities or (data.descending and len(priorities) < len(rows)):
            best = None
        else:
            best = max(priorities) if data.descending else min(priorities)
        winners = [(i, row) for i, row in rows if row.priority == best]
        if len(winners) < 2:
            continue
        consumed = {(None if data.group_on_fact else row.label,
                     row.price if data.measure in ("price", "product") else None)
                    for _, row in winners}
        harmful = len(consumed) > 1
        affected = {i: fact for i, fact in survivors(data)
                    if customer is not None and fact.customer == customer}
        total = sum(abs(fact.cents or 0) for fact in affected.values())
        exposure = f"{total // 100}.{total % 100:02}" if harmful and data.measure == "amount" else None
        expected[customer] = (tuple(i for i, _ in winners), harmful, len(affected), exposure)
    return expected

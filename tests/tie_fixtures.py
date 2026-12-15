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


class QuerySpec(NamedTuple):
    measure: str
    group_src: str
    gate_mode: str
    descending: bool
    filter_eligible: bool
    swap_order: bool


class PairFixture(NamedTuple):
    facts: list[tuple[int | None, int | None, str | None, int | None, int | None, bool | None]]
    candidates: list[Candidate]
    gates: list[tuple[int | None, bool | None, int | None, str | None]]
    family: str
    old: QuerySpec
    new: QuerySpec


@st.composite
def pair_fixtures(draw):
    family = draw(st.sampled_from(["sum", "count"]))
    measures = ["amount", "price", "product", "qty"] if family == "sum" else ["count_star", "count_amount", "count_label"]
    specs = []
    for _ in range(2):
        mode = draw(st.sampled_from(["none", "inner", "left", "deduped"]))
        groups = ["fact", "addr", "gate"] if mode in ("inner", "left") else ["fact", "addr"]
        specs.append(QuerySpec(draw(st.sampled_from(measures)), draw(st.sampled_from(groups)), mode, draw(st.booleans()), draw(st.booleans()), draw(st.booleans())))
    qty, price = st.one_of(st.none(), st.just(0), st.integers(-5, 5)), st.one_of(st.none(), st.just(0), st.integers(-500, 500))
    facts = draw(st.lists(st.tuples(key, key, label, cents, qty, flag), min_size=1, max_size=6))
    candidates = draw(st.lists(st.builds(Candidate, key, label, priority, price, flag), max_size=7))
    gates = draw(st.lists(st.tuples(key, flag, priority, label), max_size=5))
    if draw(st.booleans()):
        gates += [(1, True, None, "East"), (1, True, None, "West"), (1, True, None, draw(label))]
    return PairFixture(facts, candidates, gates, family, specs[0], specs[1])


def eval_side(pair, spec, scale):
    """Independently compute (outputs, contributions) from raw fixture records, or None if blocked."""
    dim_measure = spec.measure in ("price", "product", "count_label")
    if dim_measure and spec.gate_mode in ("inner", "left"):
        keys = [g[0] for g in pair.gates if g[1] and g[2] is None and g[0] is not None]
        if len(keys) != len(set(keys)):
            return None
    parts = defaultdict(list)
    for row in pair.candidates:
        if row.eligible:
            parts[row.customer].append(row)
    cand_winners = {}
    for customer, rows in parts.items():
        prios = [r.priority for r in rows if r.priority is not None]
        best = None if (not prios or (spec.descending and len(prios) < len(rows))) else (max(prios) if spec.descending else min(prios))
        cand_winners[customer] = [r for r in rows if r.priority == best]
    dedup_gates = {g[0] for g in pair.gates if g[1] and g[0] is not None}
    factor, acc = 10**scale, defaultdict(lambda: [0, 0, None])
    for fid, (cust, gate_k, region, amount, qty, eligible) in enumerate(pair.facts):
        if spec.filter_eligible and not eligible:
            continue
        if spec.gate_mode == "none":
            gate_labels = [None]
        elif spec.gate_mode == "deduped":
            gate_labels = [None] if (gate_k is not None and gate_k in dedup_gates) else []
        else:
            matches = [g for g in pair.gates if g[1] and g[0] is not None and g[0] == gate_k]
            gate_labels = [None] if (spec.gate_mode == "left" and not matches) else [g[3] for g in matches if g[2] is None]
        if not gate_labels:
            continue
        winners = cand_winners.get(cust, []) if cust is not None else []
        if len(winners) > 1:
            need_label, need_price = spec.group_src == "addr" or spec.measure == "count_label", spec.measure in ("price", "product")
            if len({(w.label if need_label else None, w.price if need_price else None) for w in winners}) > 1:
                return None
        win = winners[0] if winners else None
        for g_label in gate_labels:
            group = region if spec.group_src == "fact" else (g_label if spec.group_src == "gate" else (win.label if win else None))
            entry = acc[(fid, group)]
            entry[0] += 1
            if pair.family == "count":
                arg = True if spec.measure == "count_star" else (amount if spec.measure == "count_amount" else (win.label if win else None))
                entry[1] += int(arg is not None)
                entry[2] = entry[1]
            else:
                raw = {"amount": amount, "qty": qty, "price": None if win is None else win.price,
                       "product": None if (qty is None or win is None or win.price is None) else qty * win.price}[spec.measure]
                if raw is not None:
                    val = raw * (factor if spec.measure == "qty" else factor // 100)
                    entry[1] += 1
                    entry[2] = val if entry[2] is None else entry[2] + val
    contributions = {k: (True, m, n, v) for k, (m, n, v) in acc.items()}
    outputs = {}
    for (_, group), (_, _, _, v) in contributions.items():
        if pair.family == "count":
            outputs[group] = outputs.get(group, 0) + v
        elif group not in outputs or v is not None:
            outputs[group] = v if (group not in outputs or outputs[group] is None) else outputs[group] + v
    return outputs, contributions


def eval_ledger(old_out, old_c, new_out, new_c):
    """Independently compute integer-unit ledger metrics from expected side results."""
    changed, pos, neg, deltas, net = set(), defaultdict(int), defaultdict(int), defaultdict(int), 0
    for fid, g in old_c.keys() | new_c.keys():
        o, n = old_c.get((fid, g), (False, 0, 0, None)), new_c.get((fid, g), (False, 0, 0, None))
        if o != n:
            changed.add(fid)
        d = (n[3] or 0) - (o[3] or 0)
        pos[fid] += max(d, 0)
        neg[fid] += max(-d, 0)
        deltas[g] += d
        net += d
    groups = sorted(old_out.keys() | new_out.keys() | deltas.keys(), key=lambda g: (g is None, "" if g is None else g))
    fact_gross = {f: max(pos[f], neg[f]) for f in sorted(changed)}
    return (old_out == new_out, old_out == new_out and not changed, frozenset(changed),
            frozenset(f for f, g in fact_gross.items() if g == 0), fact_gross, {g: deltas[g] for g in groups}, net, sum(fact_gross.values()))

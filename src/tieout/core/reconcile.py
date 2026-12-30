"""Structural cohorts, reconciliation, atomic review artifacts, and read-only inspection."""
import json
import os
import re
import tempfile
from argparse import Namespace
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any, NamedTuple

import duckdb

from . import replay
from .frontend import Query, Source, source_location
from .phase1 import (
    ABSENT,
    Phase1Summary,
    State,
    fmt_group,
    format_amount,
    group_key,
    to_units,
)
from .preflight import Identity, Tie
from .replay import Base, Dimension, Evidence, Test, Trace, check_c
from .replay import ReplayError as ReconcileError
from .snapshot import NAME, VERSIONS, Snapshot, connect, local

Category = tuple[str, ...]
Events = list[tuple[str, str, dict[str, Any]]]
PRIMARY = frozenset({"CASUALTY", "WITNESS_DIFF", "MULT_CHANGE", "ORIGIN_CHANGE", "EXPR_CHANGE"})
SCHEMA_VERSION = 5
HEADER = {"format": "tieout.review", "checks": {"check_a": "passed", "check_b": "passed", "check_c": "passed", "reconciled": True}}
SCHEMA = "CREATE TABLE meta (key VARCHAR, value VARCHAR, PRIMARY KEY (key)); CREATE TABLE partitions (partition_id INTEGER, events_json VARCHAR, PRIMARY KEY (partition_id)); CREATE TABLE sources (side VARCHAR, source_id INTEGER, kind VARCHAR, start_offset INTEGER, end_offset INTEGER, line INTEGER, col INTEGER, end_line INTEGER, end_col INTEGER, text VARCHAR, PRIMARY KEY (side, source_id)); CREATE TABLE cohort (cohort_id INTEGER, gross VARCHAR, fact_count INTEGER, movement_shape VARCHAR, signature VARCHAR, vector_json VARCHAR, PRIMARY KEY (cohort_id)); CREATE TABLE fact_delta (fact_id HUGEINT, cohort_id INTEGER, gross VARCHAR, structural_only BOOLEAN, states_json VARCHAR, group_deltas_json VARCHAR, PRIMARY KEY (fact_id)); CREATE TABLE evidence (fact_id HUGEINT, payload_json VARCHAR, PRIMARY KEY (fact_id))"
class FactEvidence(NamedTuple):
    gross: int
    movement_shape: str
    categories: tuple[Category, ...]
    group_deltas: dict[str | None, int]
    payload: dict[str, Any]
class Cohort(NamedTuple):
    gross: int
    members: tuple[int, ...]
    signature: str
    vector: dict[str | None, int]
class Reconciliation(NamedTuple):
    cohorts: tuple[Cohort, ...]
    offsets: tuple[tuple[int, int], ...]
    facts: dict[int, FactEvidence]
    partitions: tuple[Events, ...]
def require(ok: bool, reason: str = "INCOMPLETE_EVIDENCE") -> None:
    if not ok:
        raise ReconcileError(reason)
def span_ref(s: Source) -> str:
    return f"{s.kind} {s.side}:{s.line}:{s.column}-{s.end_line}:{s.end_column}"
def _j(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))
def value(v: Any) -> Any:
    return v[1] if isinstance(v, tuple) else v if isinstance(v, (int, str)) or v is None else str(v)
def query_form(q: Query) -> str:
    return ("count_col" if q.measure else "count_star") if q.family == "count" else ("sum_product" if len(q.measure) == 2 else "sum_col")
def role_cols(q: Query, cols: list[Any]) -> list[str]:
    return [f"{c.alias}@{q.names[c.alias]}:{q.inputs.get(q.names[c.alias], (q.names[c.alias], []))[0]}.{c.name}" for c in cols]
def valid_id(ident: Any) -> bool:
    return type(ident) in (list, tuple) and len(ident) in (2, 3) and all(type(x) is str and x for x in ident[:-1]) and type(ident[-1]) is int and ident[-1] >= 0
def valid_pairs(x: Any) -> bool:
    return type(x) is list and all(type(p) is list and len(p) == 2 and (p[0] is None or type(p[0]) is str) and type(p[1]) is int for p in x) and [g for g, _ in x] == sorted({g for g, _ in x}, key=group_key)
def validate_summary(summary: Any, version: int, family: str) -> None:
    require(type(summary) is dict and all(type(summary[k]) is int for k in ("gross", "net", "changed_facts"))
            and summary["gross"] >= abs(summary["net"]) and summary["changed_facts"] >= 0
            and valid_pairs(summary["groups"]))
    if version == 4:
        return
    transitions = summary["group_transitions"]
    require(type(transitions) is list and type(summary["outputs_equal"]) is bool)
    outputs_equal = True
    for transition, (group, delta) in zip(transitions, summary["groups"], strict=True):
        require(type(transition) is list and len(transition) == 3)
        key, old, new = transition
        for side in (old, new):
            require(type(side) is list and len(side) == 2 and type(side[0]) is bool)
            present, units = side
            require(units is None or (present and type(units) is int))
            if family == "count" and present:
                require(type(units) is int and units >= 0)
        require(key == group and (old[0] or new[0]) and (new[1] or 0) - (old[1] or 0) == delta)
        outputs_equal &= old == new
    # Mirrors phase1's OUTPUT_DIVERGENCE: differing outputs require a changed fact.
    require(summary["outputs_equal"] == outputs_equal and (outputs_equal or summary["changed_facts"] > 0))
def movement_gross(delta: dict[str | None, int]) -> int:
    return max(sum(d for d in delta.values() if d > 0), -sum(d for d in delta.values() if d < 0))
def movement_shape(delta: dict[str | None, int]) -> str:
    lo, hi = sum(d < 0 for d in delta.values()), sum(d > 0 for d in delta.values())
    if lo == hi == 1 and len(delta) == 2 and sum(delta.values()) == 0:
        return "transfer_1_to_1"
    return (("structural", "gain", "multi_gain"), ("loss", "mixed", "one_to_many"), ("multi_loss", "many_to_one", "mixed"))[min(lo, 2)][min(hi, 2)]
def partition(dim: Dimension, key: Any, filtered: list[Base], cols: set[str]) -> Events:
    d = dim.lookup
    events: Events = [("Partition", span_ref(d.join), {"occurrence": d.key.alias, "key": value(key), "winner_class": dim.winners.get(key, ()), "relation": d.relation})]
    for b in dim.partitions.get(key, []) + filtered:
        fields = {"physical_identity": b.identity, "business_keys": {k: value(v) for k, v in b.business.items()}, "values": {k: value(v) for k, v in b.values.items() if k in cols}}
        if bad := next((s for s in dim.tests if b.filters.get(s, True) is not True), None):
            events.append(("Filtered", span_ref(bad), dict(fields, truth="NULL" if b.filters[bad] is None else "FALSE")))
        else:
            events.append(("Competitor", span_ref(d.qualify), dict(fields, rank=b.ranks[d.qualify])) if d.qualify else ("Candidate", span_ref(d.join), fields))
    events[0][2]["counter_witnesses"] = [[f["physical_identity"], "filtered_in_dim" if k == "Filtered" else "outranked", r] for k, r, f in events[1:] if k == "Filtered" or f.get("rank", 1) > 1]
    return events
def observe(trace: Trace, partitions: list[Events]) -> dict[int, Events]:
    q, inputs, stages, terminal = trace
    dropped, facts = trace.dropped, dict[int, Events]()
    for r in inputs:
        facts[r.fact] = [("Group source", span_ref(q.group_span), {"columns": role_cols(q, [q.group]), "form": "column"}),
                         ("Measure source", span_ref(q.measure_span), {"columns": role_cols(q, q.measure), "form": query_form(q)}),
                         ("Fact", span_ref(r.stage), {"fact_id": r.fact, "occurrence": q.base, "relation": q.fact, "physical_identity": r.id[2][0], "dropped": r.fact in dropped})]
    for stage in stages:
        op, src = stage.operation, stage.source
        if isinstance(op, Dimension):
            d, a, filtered, shared = op.lookup, op.lookup.key.alias, defaultdict[Any, list[Base]](list), dict[Any, tuple[int, str]]()
            cols = {d.key.name, *(c.name for c in (q.group, *q.measure) if c.alias == a), *(t.condition.column.name for t in op.tests.values()), *(p.column.name for p in q.predicates if p.column.alias == a), *(c.name for c, _, _ in q.orders.get(q.names[a], ()))}
            for b in op.candidates:
                if (k := b.values[d.key.name]) is not None and any(b.filters.get(s, True) is not True for s in op.tests):
                    filtered[k].append(b)
            for root in trace.roots:
                if (key := root.value(d.fact_key)) not in shared:
                    events = partition(op, key, filtered[key], cols)
                    shared[key] = len(partitions), sha256(_j(events).encode()).hexdigest()
                    partitions.append(events)
                index, digest = shared[key]
                facts[root.fact].append(("Lookup", span_ref(src), {"occurrence": a, "partition_id": index, "partition_sha256": digest}))
        for r in inputs:
            obs, outcome, parent = facts[r.fact], stage.outcomes[r.id], [{"left_null_ext": span_ref(b)} if isinstance(b, Source) else b.identity for b in r.bindings.values()]
            if isinstance(op, Dimension):
                obs.append(("Join", span_ref(src), {"kind_of_join": op.lookup.kind, "matches": outcome, "parent": parent}))
            if r.id in stage.deaths:
                col = op.condition.column if isinstance(op, Test) else op.lookup.fact_key
                binding, v = r.bindings[col.alias], r.value(col)
                null = "left_null_ext:" + span_ref(binding) if isinstance(binding, Source) else ("base_null:" + binding.identity[0] + "." + col.name if v is None else "none")
                kind, truth = ("fact_drop_" if r.fact in dropped else "copy_pruned_") + ("filter" if isinstance(op, Test) else "inner_join"), (("NULL" if outcome is None else "FALSE") if isinstance(op, Test) else "no_match")
                obs.append(("Casualty", span_ref(src), {"fatal": kind, "truth": truth, "null_origin": null, "parent": parent, "value": value(v)}))
        inputs = stage.rows
    for t in terminal:
        membership = {a: {"left_null_ext": span_ref(b)} if isinstance(b, Source) else b.identity for a, b in t.row.bindings.items()}
        facts[t.row.fact].append(("Terminal", span_ref(q.measure_span), {"group": t.group, "units": t.units, "operands": list(map(value, t.operands)), "membership": membership}))
        for i, o in enumerate(trace.origins(t)):
            a = o.column.alias
            facts[t.row.fact].append(("Origin measure" if i else "Origin group", span_ref(o.expression), {"occurrence": a, "relation": o.relation, "column": o.column.name, "witness": membership[a], "value": value(o.value)}))
    return facts
class Observation:
    def __init__(self, side: str, events: Events):
        self.side, self.mult, self.form = side, sum(k == "Terminal" for k, _, _ in events), events[1][2]["form"]
        self.witnesses, self.bound = defaultdict[tuple[Identity, ...], set[str]](set), defaultdict[str, set[tuple[Identity, ...]]](set)
        self.fates = defaultdict[str, dict[str, dict[Identity, tuple[str, str]]]](dict)
        self.categories, self.results = set[Category](), {f["units"] for k, _, f in events if k == "Terminal"}
        self.roles = {r: (e[1], *e[2]["columns"]) for r, e in zip(("group", "measure"), events)}
        self.columns = {r: {n.split(":")[1] for n in cols[1:]} for r, cols in self.roles.items()}
        self.contributors = {ref for kind, ref, f in events if kind == "Casualty" or kind == "Join" and f["matches"] > 1}
        self.totals: dict[str | None, State] = {}
def compare(old: Observation, new: Observation) -> set[Category]:
    cats = old.categories | new.categories
    for side, other in ((old, new), (new, old)):
        surviving = {ident for w in other.witnesses for ident in w}
        for cls in sorted(side.witnesses.keys() - other.witnesses.keys()):
            rel, fates = cls[0][0], set()
            for join, candidates in other.fates[rel].items():
                for identity in cls:
                    fate, src = candidates.get(identity, ("unmatched_key", join))
                    fates.add((("class_changed" if identity in surviving else "no_terminal") if fate == "eligible" else fate, src))
            cats.update(("WITNESS_DIFF", rel, source, kind, ref) for source in side.witnesses[cls] for kind, ref in fates or {("relation_unjoined", other.side)})
    if old.mult and new.mult:
        if old.mult != new.mult:
            cats.add(("MULT_CHANGE", "increase" if new.mult > old.mult else "decrease", *sorted(old.contributors | new.contributors)))
        shared = old.witnesses.keys() & new.witnesses.keys()
        cats.update(("ORIGIN_CHANGE", r, *old.roles[r], *new.roles[r]) for r in old.roles if old.columns[r] != new.columns[r] or shared & (old.bound[r] ^ new.bound[r]))
        if old.form != new.form or old.results != new.results:
            result = ("now_null" if None in new.results else "was_null") if (None in old.results) != (None in new.results) else ("value_changed" if old.results != new.results else "same_value")
            cats.add(("EXPR_CHANGE", old.form, old.roles["measure"][0], new.form, new.roles["measure"][0], result))
    return cats
Partition = tuple[str, str, str, list[Any], str, tuple[Identity, ...], dict[Identity, tuple[str, str]]]
def check_partition(part: Any, side: str, refs: set[str] | None) -> Partition:
    (pkind, pref, hdr), *members = part
    require(pkind == "Partition" and pref.startswith(f"join {side}:") and (refs is None or pref in refs) and type(occ := hdr["occurrence"]) is str and bool(re.fullmatch(NAME, occ)) and type(hdr["relation"]) is str and bool(re.fullmatch(NAME, hdr["relation"])))
    winners, cands, observed, fates, qref = list[Any](), list[Any](), list[Any](), dict[Identity, tuple[str, str]](), ""
    for k, r, f in members:
        ident = f["physical_identity"]
        require((refs is None or r in refs) and valid_id(ident) and ident[0] == hdr["relation"] and hdr["key"] is not None and tuple(ident) not in fates and type(f["values"]) is type(f["business_keys"]) is dict)
        if k == "Competitor":
            require(r.startswith(f"qualify {side}:") and type(f["rank"]) is int and f["rank"] >= 1 and (not qref or r == qref))
            qref = r
        else:
            require((k == "Candidate" and r == pref) or (k == "Filtered" and r.startswith(f"predicate {side}:") and f["truth"] in ("FALSE", "NULL")))
        if k == "Filtered" or k == "Competitor" and f["rank"] > 1:
            observed.append([ident, "filtered_in_dim" if k == "Filtered" else "outranked", r])
        else:
            (winners if k == "Competitor" else cands).append(ident)
        fates[tuple(ident)] = ("eligible", pref)
    require(not (qref and cands) and (not qref or bool(winners)) and _j(hdr["winner_class"]) == _j(winners) and hdr["counter_witnesses"] == observed)
    fates.update({tuple(i): (kind, ref) for i, kind, ref in observed})
    return pref, occ, sha256(_j(part).encode()).hexdigest(), winners[:1] or cands, hdr["relation"], tuple(map(tuple, winners)), fates
def checked_states(events: Events, side: str, scale: int, fetch: Callable[[int], Any], cache: dict[tuple[str, int], Partition],
                   sources: list[str], outputs: list[str], q: Query | None) -> Observation:
    obs, (group, measure, fact) = Observation(side, events), events[:3]
    refs, classes = set(sources), dict[str, tuple[Identity, ...]]()
    form, root, arity = measure[2]["form"], fact[2], {"sum_col": 1, "sum_product": 2, "count_star": 0, "count_col": 1}[measure[2]["form"]]
    require([group[0], measure[0], fact[0]] == ["Group source", "Measure source", "Fact"] and group[2]["form"] == "column" and group[1].startswith(f"column {side}:") and measure[1].startswith(f"expression {side}:") and fact[1].startswith(f"scan {side}:") and (not sources or ([group[1], measure[1]] == outputs and all(r in refs for _, r, _ in events))))
    require(len(group[2]["columns"]) == 1 and len(measure[2]["columns"]) == arity and all(type(e[2]["columns"]) is list and all(type(c) is str and bool(re.fullmatch(rf"{NAME}@{NAME}:{NAME}\.{NAME}", c)) for c in e[2]["columns"]) for e in (group, measure)) and type(root["fact_id"]) is int and type(root["occurrence"]) is str and bool(re.fullmatch(NAME, root["occurrence"])) and valid_id(root["physical_identity"]) and root["physical_identity"][0] == root["relation"] and type(root["dropped"]) is bool)
    require(q is None or (group[1] == span_ref(q.group_span) and group[2]["columns"] == role_cols(q, [q.group]) and form == query_form(q) and measure[2]["columns"] == role_cols(q, q.measure) and fact[1] == span_ref(next(s for s, (n, _) in q.scans.items() if n == q.fact)) and root["occurrence"] == q.base))
    jkinds = {span_ref(s): k for s, (k, _, _) in q.joins.items()} if q else None
    aliases, dropped, alive, matches, totals, phase, stream = {root["occurrence"]: root["relation"]}, root["dropped"], {_j([root["physical_identity"]]): [root["physical_identity"]]}, dict[str, int](), obs.totals, 0, iter(events[3:])
    def check_casualty(ev: tuple[Any, ...], exp: str, fatal: str, truths: tuple[str, ...], pk: str) -> None:
        ck, cr, cf = ev
        require(ck == "Casualty" and (cr == exp if exp else cr.startswith(f"predicate {side}:")) and cf["fatal"] == fatal and cf["truth"] in truths and "value" in cf and type(no := cf["null_origin"]) is str and (no == "none" or bool(re.fullmatch(rf"base_null:{NAME}\.{NAME}", no)) or (no.startswith("left_null_ext:") and no[14:] in matches)) and type(cf["parent"]) in (list, tuple) and _j(cf["parent"]) == pk)
        obs.categories.add(("CASUALTY", side, cr, fatal, cf["truth"], no))
    for kind, ref, fields in stream:
        if kind == "Lookup":
            pid, alias = fields["partition_id"], fields["occurrence"]
            require(phase == 0 and ref not in matches and ref.startswith(f"join {side}:") and type(pid) is int and pid >= 0 and type(alias) is str and bool(re.fullmatch(NAME, alias)) and alias not in aliases)
            pref, occ, digest, ids, rel, winners, fates = cache.get((side, pid)) or cache.setdefault((side, pid), check_partition(fetch(pid), side, refs or None))
            require((pref, occ, digest) == (ref, alias, fields["partition_sha256"]))
            obs.fates[rel][ref], classes[alias] = fates, winners
            aliases[alias] = rel
            matches[ref], next_alive, jkind = len(ids), dict[str, list[Any]](), ""
            for pk, pv in alive.items():
                jk, jr, jf = next(stream, ("", "", {}))
                require(jk == "Join" and jr == ref and jf["kind_of_join"] in ("inner", "left") and type(jf["matches"]) is int and jf["matches"] == len(ids) and type(jf["parent"]) in (list, tuple) and _j(jf["parent"]) == pk and (not jkind or jf["kind_of_join"] == jkind) and (jkinds is None or jf["kind_of_join"] == jkinds[ref]))
                jkind = jf["kind_of_join"]
                if jkind == "inner" and not ids:
                    check_casualty(next(stream, ("", "", {})), ref, "fact_drop_inner_join" if dropped else "copy_pruned_inner_join", ("no_match",), pk)
                else:
                    next_alive.update({_j([*pv, w]): [*pv, w] for w in ids or [{"left_null_ext": ref}]})
            alive = next_alive
        elif kind == "Casualty":
            phase = max(phase, 1)
            require(phase == 1 and type(fields["parent"]) in (list, tuple) and (pk := _j(fields["parent"])) in alive)
            check_casualty((kind, ref, fields), "", "fact_drop_filter" if dropped else "copy_pruned_filter", ("FALSE", "NULL"), pk)
            del alive[pk]
        else:
            phase, row, args, g, u = 2, fields["membership"], fields["operands"], fields["group"], fields["units"]
            require(kind == "Terminal" and ref == measure[1] and type(row) is dict and row.keys() == aliases.keys() and (g is None or type(g) is str) and type(args) is list and len(args) == arity and (tk := _j([row[a] for a in aliases])) in alive)
            del alive[tk]
            witnesses = {a: classes[a] or (tuple(row[a]),) for a in classes if valid_id(row[a])}
            for a, join in zip(list(aliases)[1:], matches, strict=True):
                if a in witnesses:
                    obs.witnesses[witnesses[a]].add(join)
            _, mult, nonnull, total = totals.get(g, ABSENT)
            if form.startswith("count_"):
                require(type(u) is int and u == int(None not in args))
                totals[g] = State(True, mult + 1, nonnull + u, nonnull + u)
            else:
                require((u is None) == (None in args) and (u is None or (type(u) is int and (len(args) == 1 or type(args[0]) is int) and u == to_units(Decimal(args[-1]) if type(args[-1]) is str and len(args[-1]) <= 64 and re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]{1,2})?", args[-1]) else args[-1], scale) * (args[0] if len(args) == 2 else 1))))
                totals[g] = State(True, mult + 1, nonnull + (u is not None), total if u is None else (total or 0) + u)
            for role, source, vals in (("group", group, [g]), ("measure", measure, args)):
                for name, val in zip(source[2]["columns"], vals, strict=True):
                    a, rel, col = name.partition("@")[0], name.partition(":")[2].partition(".")[0], name.partition(":")[2].partition(".")[2]
                    if a in witnesses:
                        obs.bound[role].add(witnesses[a])
                    require(tuple(next(stream, ())) == ("Origin " + role, source[1], {"occurrence": a, "relation": rel, "column": col, "witness": row[a], "value": val}))
    require(not alive and dropped is (not totals) and (not sources or list(matches) == [r for r in sources if r.startswith("join ")]) and all(aliases.get(c.partition("@")[0]) == c.partition(":")[2].partition(".")[0] for e in (group, measure) for c in e[2]["columns"]))
    return obs
def explain(fact_id: int, payload: dict[str, Any], scale: int, fetch: Callable[[int], Any], cache: dict[tuple[str, int], Partition],
            relation: str, bindings: dict[str, tuple[list[str], list[str], Query | None]]) -> FactEvidence:
    left, right = (checked_states(payload[s], s, scale, fetch, cache, *bindings[s]) for s in ("old", "new"))
    require((root := payload["old"][2][2]["physical_identity"]) == payload["new"][2][2]["physical_identity"] and root[0] == relation and payload["old"][2][2]["fact_id"] == payload["new"][2][2]["fact_id"] == fact_id)
    cats = compare(left, right)
    rows = [(g, left.totals.get(g, ABSENT), right.totals.get(g, ABSENT)) for g in sorted(left.totals.keys() | right.totals.keys(), key=group_key)]
    for _, old, new in rows:
        ok, nk = ("absent" if not s.present else "null" if s.value is None else "present" for s in (old, new))
        if ok != nk or old.nonnull != new.nonnull:
            cats.add(("STATE_CHANGE", ok, nk, "nonnull_inc" if new.nonnull > old.nonnull else "nonnull_dec" if new.nonnull < old.nonnull else "", left.roles["measure"][0], right.roles["measure"][0]))
    delta = {g: (b.value or 0) - (a.value or 0) for g, a, b in rows if a != b}
    return FactEvidence(movement_gross(delta), movement_shape(delta), tuple(sorted(cats)), delta, dict(payload, states=rows))
def checked_facts(summary: Phase1Summary, payloads: dict[int, dict[str, Any]], partitions: tuple[Events, ...], queries: tuple[Query, Query] | None) -> dict[int, FactEvidence]:
    cache: dict[tuple[str, int], Partition] = {}
    bindings: dict[str, tuple[list[str], list[str], Query | None]] = {s: ([], [], None) for s in ("old", "new")}
    require(queries is None or (type(queries) is tuple and len(queries) == 2 and all(type(q) is Query for q in queries) and replay.bind_query(queries[0]).snap is replay.bind_query(queries[1]).snap and (queries[0].side, queries[1].side) == ("old", "new") and (queries[0].fact, queries[0].fact_key) == (queries[1].fact, queries[1].fact_key)), "CHECK_C")
    bindings.update({q.side: (list(map(span_ref, q.sources)), [span_ref(q.group_span), span_ref(q.measure_span)], q) for q in queries or ()})
    try:
        require(len({tuple(p["old"][2][2]["physical_identity"]) for p in payloads.values()}) == len(payloads))
        facts = {f: explain(f, p, summary.scale, partitions.__getitem__, cache, queries[0].fact if queries else p["old"][2][2]["relation"], bindings) for f, p in payloads.items()}
        require(all(e.group_deltas and e.gross == summary.fact_gross[f] and _j(payloads[f].get("states", e.payload["states"])) == _j(e.payload["states"]) for f, e in facts.items()))
        for i, ledger in enumerate((summary.old_contributions, summary.new_contributions), 1):
            require({(f, r[0]): r[i] for f, e in facts.items() for r in e.payload["states"] if r[i].present} == {k: s for k, s in ledger.items() if k[0] in facts and s.present})
        return facts
    except (ArithmeticError, ValueError, KeyError, IndexError, AttributeError, TypeError) as error:
        raise ReconcileError("INCOMPLETE_EVIDENCE") from error
def check_coverage(summary: Phase1Summary, facts: dict[int, FactEvidence], partitions: tuple[Events, ...], queries: tuple[Query, Query] | None = None) -> None:
    require(facts == checked_facts(summary, {f: e.payload for f, e in facts.items()}, partitions, queries))
def reconcile(summary: Phase1Summary, evidence: Evidence, unit: str = "", *, queries: tuple[replay.QueryBinding, replay.QueryBinding], limit: int | None = None, snap: Snapshot | None = None) -> Reconciliation:
    partitions: list[Events] = []
    require(type(evidence) is Evidence and type(evidence.old) is Trace and type(evidence.new) is Trace and type(queries) is tuple and len(queries) == 2 and all(type(q) is replay.QueryBinding for q in queries), "CHECK_C")
    old_q, new_q = (replay.resolve_query(q, snap) for q in queries)
    require(old_q.snap is new_q.snap and (old_q.side, new_q.side) == ("old", "new") and (old_q.fact, old_q.fact_key, old_q.by, old_q.measure_name) == (new_q.fact, new_q.fact_key, new_q.by, new_q.measure_name), "CHECK_C")
    lookups = replay.query_lookups(old_q) + replay.query_lookups(new_q)
    for trace, expected in ((evidence.old, queries[0]), (evidence.new, queries[1])):
        check_c(trace, summary.changed_facts, summary.scale, lookups=lookups, limit=limit, snap=old_q.snap, query=expected)
    left, right = observe(evidence.old, partitions), observe(evidence.new, partitions)
    facts = checked_facts(summary, {f: {"old": left[f], "new": right[f]} for f in left}, tuple(partitions), (old_q, new_q))
    return group_facts(summary, facts, unit, tuple(partitions))
def reconcile_evidence(summary: Phase1Summary, facts: dict[int, FactEvidence], unit: str = "", partitions: tuple[Events, ...] = (), queries: tuple[Query, Query] | None = None) -> Reconciliation:
    check_coverage(summary, {f: e for f, e in facts.items() if e.payload and any(c and c[0] in PRIMARY for c in e.categories)}, partitions, queries)
    return group_facts(summary, facts, unit, partitions)
def group_facts(summary: Phase1Summary, facts: dict[int, FactEvidence], unit: str, partitions: tuple[Events, ...]) -> Reconciliation:
    require(summary.identical == (summary.outputs_equal and not summary.changed_facts) and facts.keys() <= summary.changed_facts, "RECONCILE_INVARIANT")
    groups, cohorts = defaultdict[str, list[int]](list), []
    for f, ev in sorted(facts.items()):
        if ev.payload and any(c and c[0] in PRIMARY for c in ev.categories):
            groups[_j(ev[1:3])].append(f)
    for sig, members in groups.items():
        vec: Counter[str | None] = Counter()
        for f in members:
            vec.update(facts[f].group_deltas)
        cohorts.append(Cohort(sum(facts[f].gross for f in members), tuple(members), sig, {g: vec[g] for g in sorted(vec, key=group_key)}))
    cohorts.sort(key=lambda c: (-c.gross, c.signature))
    assigned, missing = Counter(f for c in cohorts for f in c.members), summary.changed_facts - {f for c in cohorts for f in c.members}
    gross = sum(summary.fact_gross[f] for f in missing)
    require(sum(c.gross for c in cohorts) + gross == summary.gross and assigned + Counter(missing) == Counter(summary.changed_facts), "CONSERVATION")
    require(not missing and not gross, f"Unexplained {format_amount(gross, summary.scale, unit)} ({len(missing)} facts)")
    vectors = [{g: d for g, d in c.vector.items() if d} for c in cohorts]
    return Reconciliation(tuple(cohorts), tuple((i, j) for i, v in enumerate(vectors, 1) for j, w in enumerate(vectors, 1) if i < j and v and v == {g: -d for g, d in w.items()}), facts, partitions)
def format_reconciliation(summary: Phase1Summary, rec: Reconciliation, unit: str = "") -> str:
    lines = [f"Unexplained {format_amount(0, summary.scale, unit)} (0 facts)", "Check B: passed", "Check C: passed"]
    for i, c in enumerate(rec.cohorts, 1):
        ev = rec.facts[c.members[0]]
        if ev.movement_shape == "transfer_1_to_1" and len(c.vector) == 2 and max(c.vector.values()) == c.gross:
            losing, gaining = sorted(c.vector, key=c.vector.__getitem__)
            movement = f"transfer {fmt_group(losing)} -> {fmt_group(gaining)}"
        elif c.gross:
            movement = "vector " + ", ".join(
                f"{fmt_group(g)} {format_amount(d, summary.scale, unit, signed=True)}" for g, d in c.vector.items()
            )
        else:
            movement = "structural-only groups=" + ", ".join(map(fmt_group, c.vector))
        lines.append(f"Cohort {i}: gross {format_amount(c.gross, summary.scale, unit)} facts={len(c.members)} shape={ev.movement_shape} {movement} | " + "; ".join(f"{k}({', '.join(filter(None, fs))})" for k, *fs in ev.categories))
    lines.extend(f"Offset: Cohort {a} and Cohort {b} have opposite group vectors" for a, b in rec.offsets)
    return "\n".join(lines)
def write_artifact(dest: Path, old: Query, new: Query, summary: Phase1Summary, rec: Reconciliation, ties: list[Tie], fingerprints: dict[str, tuple[int, str]], args: Namespace) -> None:
    assigned = {f: i for i, c in enumerate(rec.cohorts, 1) for f in c.members}
    require(rec.facts.keys() == assigned.keys() == summary.changed_facts, "UNRECONCILED")
    require(rec == reconcile_evidence(summary, rec.facts, "", rec.partitions, (old, new)) and old.fact == new.fact == args.fact.lower().split(".")[0])
    summary_data = {
        "gross": summary.gross, "net": summary.net, "changed_facts": len(rec.facts),
        "groups": list(summary.group_deltas.items()), "outputs_equal": summary.outputs_equal,
        "group_transitions": summary.group_transitions,
    }
    meta = dict(HEADER, schema_version=SCHEMA_VERSION, outputs={q.side: [q.sources.index(q.group_span), q.sources.index(q.measure_span)] for q in (old, new)}, contract={"by": args.by, "fact": args.fact, "measure": args.measure, "family": old.family, "scale": summary.scale, "unit": getattr(args, "unit", None) or ""}, fingerprints=fingerprints, versions=VERSIONS, offsets=rec.offsets, sql={"old": old.sql, "new": new.sql}, ties=[t._asdict() for t in ties], summary=summary_data)
    rows: dict[str, list[tuple[Any, ...]]] = {
        "meta": [(k, _j(v)) for k, v in sorted(meta.items())], "sources": [(q.side, i, *s[1:], q.sql[s.start:s.end]) for q in (old, new) for i, s in enumerate(q.sources)], "cohort": [(i, str(c.gross), len(c.members), rec.facts[c.members[0]].movement_shape, c.signature, _j(list(c.vector.items()))) for i, c in enumerate(rec.cohorts, 1)],
        "fact_delta": [(str(f), assigned[f], str(e.gross), not e.gross, _j(e.payload["states"]), _j(list(e.group_deltas.items()))) for f, e in rec.facts.items()], "partitions": [(i, _j(events)) for i, events in enumerate(rec.partitions)], "evidence": [(str(f), _j({s: e.payload[s] for s in ("old", "new")})) for f, e in rec.facts.items()],
    }
    try:
        with tempfile.TemporaryDirectory(prefix=".tieout-", dir=dest.parent) as tmpdir:
            tmp = Path(tmpdir) / "review.duckdb"
            with connect(str(tmp)) as db:
                db.execute("SET enable_external_access=false; BEGIN; " + SCHEMA)
                for name, batch in ((k, v) for k, v in rows.items() if v):
                    db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' * len(batch[0]))})", batch)
                db.commit()
            tmp.chmod(0o600)
            os.link(tmp, dest)
    except FileExistsError as error:
        raise ValueError("OUTPUT_EXISTS") from error
    except OSError as error:
        raise ValueError("OUTPUT_PUBLISH") from error
    except duckdb.Error as error:
        raise ReconcileError("ARTIFACT_WRITE") from error
class Review(NamedTuple):
    db: duckdb.DuckDBPyConnection
    meta: dict[str, Any]
    sources: dict[str, str]
    by_side: dict[str, list[Source]]
    bindings: dict[str, tuple[list[str], list[str], Query | None]]


@contextmanager
def open_review(review_path: str) -> Iterator[Review]:
    path = str(local(review_path)).replace("'", "''")
    with connect() as db:
        try:
            db.execute(f"{SCHEMA}; ATTACH '{path}' AS review (READ_ONLY, TYPE DUCKDB); SET enable_external_access=false")
            definitions = dict(db.execute("SELECT database_name, list(sql ORDER BY table_name) FROM duckdb_tables() GROUP BY 1").fetchall())
            require(definitions["memory"] == definitions["review"] and not any(db.execute(f"SELECT 1 FROM {c} WHERE database_name='review'").fetchall() for c in ("duckdb_views()", "duckdb_functions()")))
            meta = {k: json.loads(v) for k, v in db.execute("SELECT * FROM review.main.meta").fetchall()}
            version = meta["schema_version"]
            require(type(version) is int and version in (4, SCHEMA_VERSION))
            contract, summary, versions, original_sql = meta["contract"], meta["summary"], meta["versions"], meta["sql"]
            scale, unit = contract["scale"], contract["unit"]
            require(all(_j(meta[k]) == _j(v) for k, v in HEADER.items()) and type(scale) is int and 0 <= scale <= 38 and isinstance(unit, str) and (contract["family"] == "sum" or contract["family"] == "count" and scale == 0) and all(re.fullmatch(NAME, contract[k]) for k in ("by", "measure")) and bool(re.fullmatch(rf"{NAME}\.{NAME}", contract["fact"])))
            require(type(versions) is list and len(versions) == 3 and all(re.fullmatch(r"[0-9]+\.[0-9][A-Za-z0-9._+-]*", v) for v in versions))
            validate_summary(summary, version, contract["family"])
            require(bool(meta["fingerprints"]) and all(type(n) is int and n >= 0 and re.fullmatch("[0-9a-f]{64}", h) for n, h in meta["fingerprints"].values()) and all(type(original_sql[s]) is str and original_sql[s].strip() for s in ("old", "new")) and type(meta["offsets"]) is list and type(meta["ties"]) is list)
            sources, by_side = dict[str, str](), {"old": list[Source](), "new": list[Source]()}
            for side, sid, *s, text in db.execute("SELECT * FROM review.main.sources ORDER BY side, source_id").fetchall():
                require(sid == len(by_side[side]) and type(s[0]) is str and all(type(x) is int and x >= 0 for x in s[1:]) and type(text) is str and bool(text.strip()))
                src = Source(side, *s)
                original = original_sql[side]
                require(0 <= src.start < src.end <= len(original) and text == original[src.start:src.end])
                require((src.line, src.column) == source_location(original, src.start)
                        and (src.end_line, src.end_column) == source_location(original, src.end))
                ref = span_ref(src)
                require(ref not in sources)
                sources[ref] = text
                by_side[side].append(src)
            bindings: dict[str, tuple[list[str], list[str], Query | None]] = {}
            for side, spans in by_side.items():
                group, measure = (spans[i] for i in meta["outputs"][side] if type(i) is int and i >= 0)
                projections = [s for s in spans if s.kind == "projection"][-2:]
                require(len(meta["outputs"][side]) == 2 and group.kind == "column" and measure.kind == "expression" and all(e.start == p.start and sources[span_ref(p)].startswith(sources[span_ref(e)]) for e, p in zip(sorted([group, measure], key=lambda e: e.start), projections, strict=True)))
                bindings[side] = list(map(span_ref, spans)), [span_ref(group), span_ref(measure)], None
            yield Review(db, meta, sources, by_side, bindings)
        except (duckdb.Error, ArithmeticError, ValueError, KeyError, IndexError, AttributeError, TypeError, RecursionError) as error:
            raise ValueError("INVALID_ARTIFACT") from error


def show_cohort(review_path: str, raw_cohort: str) -> str:
    if not re.fullmatch(r"[1-9][0-9]{0,9}", raw_cohort):
        raise ValueError("CONTRACT")
    cohort_id = int(raw_cohort)
    if cohort_id >= 2**31:
        raise ValueError("CONTRACT")
    with open_review(review_path) as review:
        cohort = review.db.execute(
            "SELECT gross, fact_count, movement_shape, vector_json FROM review.main.cohort WHERE cohort_id = ?::INTEGER",
            [cohort_id],
        ).fetchone()
        members = [
            fid
            for (fid,) in review.db.execute(
                "SELECT fact_id FROM review.main.fact_delta WHERE cohort_id = ?::INTEGER ORDER BY fact_id ASC",
                [cohort_id],
            ).fetchall()
        ]
        if cohort is None:
            require(not members)
        else:
            cgross, cfacts, cshape, cvector = cohort
            vec = json.loads(cvector)
            summary = review.meta["summary"]
            require(
                type(cgross) is str
                and bool(re.fullmatch(r"0|[1-9][0-9]*", cgross))
                and type(cfacts) is int
                and 1 <= cfacts <= summary["changed_facts"]
                and int(cgross) <= summary["gross"]
                and type(cshape) is str
                and bool(cshape)
                and (cgross == "0") == (cshape == "structural")
                and valid_pairs(vec)
                and bool(vec)
                and movement_gross(dict(vec)) <= int(cgross)
                and len(members) == cfacts
                and all(type(fid) is int for fid in members)
            )
            return "\n".join(str(fid) for fid in members)
    raise ValueError("COHORT_NOT_FOUND")


def show_fact(review_path: str, raw_fact: str) -> str:
    if not re.fullmatch(r"-?[0-9]{1,39}", raw_fact) or not -(2**127) <= int(raw_fact) < 2**127:
        raise ValueError("CONTRACT")
    with open_review(review_path) as review:
        db, meta, sources, by_side, bindings = review
        contract, summary = meta["contract"], meta["summary"]
        scale, unit = contract["scale"], contract["unit"]
        sql = "SELECT d.*, e.payload_json, c.gross, c.fact_count, c.movement_shape, c.signature, c.vector_json FROM review.main.fact_delta d FULL JOIN review.main.evidence e USING (fact_id) LEFT JOIN review.main.cohort c USING (cohort_id) WHERE coalesce(d.fact_id, e.fact_id)=?::HUGEINT"
        for fid, cid, gross, structural, states, deltas, payload, cgross, cfacts, cshape, signature, cvector in db.execute(sql, [raw_fact]).fetchall():
            payload, vec = json.loads(payload), json.loads(cvector)
            require(type(fid) is int and fid == (target := int(raw_fact)) and cid >= 1 and payload.keys() == by_side.keys() and all(e[1][2]["form"].startswith(contract["family"] + "_") for e in payload.values()))
            parts = {pid: json.loads(raw) for pid, raw in db.execute("SELECT * FROM review.main.partitions WHERE partition_id IN (SELECT unnest(?::INT[]))", [[f["partition_id"] for events in payload.values() for k, _, f in events if k == "Lookup"]]).fetchall()}
            ev = explain(target, payload, scale, parts.__getitem__, {}, contract["fact"].lower().split(".")[0], bindings)
            shapes = {ev.movement_shape}
            if ev.movement_shape == "transfer_1_to_1":
                # Earlier reviews encoded signs in group sort order.
                signs = ",".join("-" if d < 0 else "+" for d in ev.group_deltas.values())
                shapes.add(f"transfer_1_to_1({signs})")
            require(bool(ev.group_deltas) and states == _j(ev.payload["states"]) and deltas == _j(list(ev.group_deltas.items())) and cshape in shapes and signature == _j((cshape, ev.categories)) and any(c[0] in PRIMARY for c in ev.categories))
            require(type(cgross) is str and bool(re.fullmatch(r"0|[1-9][0-9]*", cgross)) and type(cfacts) is int and 1 <= cfacts <= summary["changed_facts"] and (cgross == "0") == (cshape == "structural") and valid_pairs(vec) and bool(vec) and movement_gross(dict(vec)) <= int(cgross) and structural is (gross == "0") and gross == str(ev.gross) and int(gross) <= int(cgross) <= summary["gross"] and (cfacts > 1 or (cgross == gross and dict(vec) == ev.group_deltas)))
            lines = [f"Fact {fid}: cohort={cid} gross={format_amount(int(gross), scale, unit)} shape={cshape}", *(f"Group {fmt_group(g)} {format_amount(d, scale, unit, signed=True)}" for g, d in ev.group_deltas.items())]
            for i, side in enumerate(("old", "new"), 1):
                extra = [event for k, _, f in payload[side] if k == "Lookup" for event in parts[f["partition_id"]]]
                lines.extend([f"Side {side}:", *(f"  {fmt_group(g)} present={p} mult={m} nonnull={n} value={'NULL' if a is None else format_amount(a, scale, unit)}" for g, (p, m, n, a) in ((r[0], r[i]) for r in ev.payload["states"])), *(f"  {k}: {r} {sources[r]!r} " + " ".join(f"{fk}={tuple(v) if fk == 'physical_identity' else v!r}" for fk, v in f.items()) for k, r, f in (*payload[side], *extra))])
            return "\n".join(lines)
    raise ValueError("FACT_NOT_FOUND")

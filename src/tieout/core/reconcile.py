"""Structural cohorts, reconciliation, atomic review artifacts, and read-only inspection."""
import json
import os
import re
import tempfile
from argparse import Namespace
from collections import Counter, defaultdict
from collections.abc import Callable
from contextlib import suppress
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any, NamedTuple

import duckdb

from .frontend import Query, Source
from .phase1 import ABSENT, Phase1Summary, State, format_amount, reassemble, to_units
from .preflight import Identity, Tie
from .replay import Base, Dimension, Evidence, ReplayError, Row, Test, Trace
from .snapshot import NAME, VERSIONS, connect, local

Category = tuple[str, ...]
Events = list[tuple[str, str, dict[str, Any]]]
PRIMARY = frozenset({"CASUALTY", "WITNESS_DIFF", "MULT_CHANGE", "ORIGIN_CHANGE", "EXPR_CHANGE"})
HEADER = {"format": "tieout.review", "schema_version": 3, "checks": {"check_a": "passed", "check_b": "passed", "check_c": "passed", "reconciled": True}}
SCHEMA = "CREATE TABLE meta (key VARCHAR, value VARCHAR, PRIMARY KEY (key)); CREATE TABLE partitions (partition_id INTEGER, events_json VARCHAR, PRIMARY KEY (partition_id)); CREATE TABLE sources (side VARCHAR, source_id INTEGER, kind VARCHAR, start_offset INTEGER, end_offset INTEGER, line INTEGER, col INTEGER, end_line INTEGER, end_col INTEGER, text VARCHAR, PRIMARY KEY (side, source_id)); CREATE TABLE cohort (cohort_id INTEGER, gross VARCHAR, fact_count INTEGER, movement_shape VARCHAR, signature VARCHAR, vector_json VARCHAR, PRIMARY KEY (cohort_id)); CREATE TABLE fact_delta (fact_id HUGEINT, cohort_id INTEGER, gross VARCHAR, structural_only BOOLEAN, states_json VARCHAR, group_deltas_json VARCHAR, PRIMARY KEY (fact_id)); CREATE TABLE evidence (fact_id HUGEINT, payload_json VARCHAR, PRIMARY KEY (fact_id))"
class ReconcileError(ReplayError): ...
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
    partitions: tuple[Events, ...] = ()
def require(ok: bool, reason: str = "INCOMPLETE_EVIDENCE") -> None:
    if not ok:
        raise ReconcileError(reason)
def span_ref(s: Source) -> str:
    return f"{s.kind} {s.side}:{s.line}:{s.column}-{s.end_line}:{s.end_column}"
def group_key(g: str | None) -> tuple[bool, str]:
    return g is None, "" if g is None else g
def fmt_group(g: str | None) -> str:
    return "NULL" if g is None else repr(g)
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
def movement_gross(delta: dict[str | None, int]) -> int:
    return max(sum(d for d in delta.values() if d > 0), -sum(d for d in delta.values() if d < 0))
def movement_shape(delta: dict[str | None, int]) -> str:
    lo, hi = sum(d < 0 for d in delta.values()), sum(d > 0 for d in delta.values())
    return "transfer_1_to_1(" + ",".join("-" if d < 0 else "+" for d in delta.values()) + ")" if lo == hi == 1 and len(delta) == 2 and sum(delta.values()) == 0 else (("structural", "gain", "multi_gain"), ("loss", "mixed", "one_to_many"), ("multi_loss", "many_to_one", "mixed"))[min(lo, 2)][min(hi, 2)]
class Observation:
    def __init__(self, q: Query, root: Row, dropped: bool):
        self.root, self.mult, self.form = root, 0, query_form(q)
        self.witnesses, self.columns, self.bound, self.fates = defaultdict[tuple[Identity, ...], set[str]](set), defaultdict[str, set[tuple[str, str]]](set), defaultdict[str, set[tuple[Identity, ...]]](set), defaultdict[str, dict[Source, dict[Identity, tuple[str, Source]]]](dict)
        self.categories, self.groups, self.contributors, self.results = set[Category](), set[str | None](), set[str](), set[int | None]()
        self.roles = {r: (span_ref(s), *role_cols(q, cs)) for r, s, cs in (("group", q.group_span, [q.group]), ("measure", q.measure_span, q.measure))}
        self.events: Events = [(r.title() + " source", self.roles[r][0], {"columns": list(self.roles[r][1:]), "form": self.form if r == "measure" else "column"}) for r in ("group", "measure")]
        self.add("Fact", root.stage, occurrence=q.base, physical_identity=root.id[2][0], dropped=dropped)
    def add(self, kind: str, source: Source, **fields: Any) -> None:
        self.events.append((kind, span_ref(source), fields))
def partition(dim: Dimension, key: Any, filtered: list[Base], cols: set[str]) -> tuple[Events, dict[Identity, tuple[str, Source]]]:
    d, fates, events = dim.lookup, dict[Identity, tuple[str, Source]](), [("Partition", span_ref(dim.lookup.join), {"occurrence": dim.lookup.key.alias, "key": value(key), "winner_class": dim.winners.get(key, ())})]
    for b in dim.partitions.get(key, []) + filtered:
        fields = {"physical_identity": b.identity, "values": {k: value(v) for k, v in b.values.items() if k in cols}}
        if bad := next((s for s in dim.tests if b.filters.get(s, True) is not True), None):
            fates[b.identity] = ("filtered_in_dim", bad)
            events.append(("Filtered", span_ref(bad), dict(fields, truth="NULL" if b.filters[bad] is None else "FALSE")))
        else:
            fates[b.identity] = ("outranked", d.qualify) if d.qualify and b.ranks[d.qualify] > 1 else ("eligible", d.join)
            events.append(("Competitor", span_ref(d.qualify), dict(fields, rank=b.ranks[d.qualify])) if d.qualify else ("Candidate", span_ref(d.join), fields))
    events[0][2]["counter_witnesses"] = [[ident, fate, span_ref(src)] for ident, (fate, src) in fates.items() if fate != "eligible"]
    return events, fates
def observe(trace: Trace, partitions: list[Events]) -> dict[int, Observation]:
    q, inputs, stages, terminal = trace
    dropped, joins, pks = trace.dropped, dict[str, Dimension](), defaultdict[str, set[str]](set)
    with suppress(duckdb.Error):
        for rel, cs in q.snap.db.execute("SELECT lower(table_name), constraint_column_names FROM duckdb_constraints() WHERE database_name='snap' AND schema_name='main' AND constraint_type='PRIMARY KEY'").fetchall():
            pks[rel].update(c.lower() for c in cs)
    facts = {r.fact: Observation(q, r, r.fact in dropped) for r in inputs}
    for stage in stages:
        op, src = stage.operation, stage.source
        if isinstance(op, Dimension):
            d, a, filtered, shared = op.lookup, op.lookup.key.alias, defaultdict[Any, list[Base]](list), dict[Any, tuple[int, dict[Identity, tuple[str, Source]], str]]()
            joins[a], cols = op, {d.key.name, *(c.name for c in (q.group, *q.measure) if c.alias == a), *(t.condition.column.name for t in op.tests.values()), *(p.column.name for p in q.predicates if p.column.alias == a), *(c.name for c, _, _ in q.orders.get(q.names[a], ())), *(pks[d.relation] if not q.snap.tables[d.relation].filename else ())}
            for b in op.candidates:
                if (k := b.values[d.key.name]) is not None and any(b.filters.get(s, True) is not True for s in op.tests):
                    filtered[k].append(b)
            for obs in facts.values():
                if (key := obs.root.value(d.fact_key)) not in shared:
                    events, fates = partition(op, key, filtered[key], cols)
                    shared[key] = len(partitions), fates, sha256(_j(events).encode()).hexdigest()
                    partitions.append(events)
                index, obs.fates[d.relation][src], digest = shared[key]
                obs.add("Lookup", src, occurrence=a, partition_id=index, partition_sha256=digest)
        for r in inputs:
            obs, outcome, parent = facts[r.fact], stage.outcomes[r.id], [{"left_null_ext": span_ref(b)} if isinstance(b, Source) else b.identity for b in r.bindings.values()]
            if isinstance(op, Dimension):
                obs.add("Join", src, kind_of_join=op.lookup.kind, matches=outcome, parent=parent)
            if r.id in stage.deaths or (outcome and outcome > 1):
                obs.contributors.add(span_ref(src))
            if r.id in stage.deaths:
                col = op.condition.column if isinstance(op, Test) else op.lookup.fact_key
                binding, v = r.bindings[col.alias], r.value(col)
                null = "left_null_ext:" + span_ref(binding) if isinstance(binding, Source) else ("base_null:" + binding.identity[0] + "." + col.name if v is None else "none")
                kind, truth = ("fact_drop_" if r.fact in dropped else "copy_pruned_") + ("filter" if isinstance(op, Test) else "inner_join"), (("NULL" if outcome is None else "FALSE") if isinstance(op, Test) else "no_match")
                obs.categories.add(("CASUALTY", q.side, span_ref(src), kind, truth, null))
                obs.add("Casualty", src, fatal=kind, truth=truth, null_origin=null, parent=parent, value=value(v))
        inputs = stage.rows
    for t in terminal:
        obs, membership, classes = facts[t.row.fact], {}, {}
        obs.mult += 1
        obs.results.add(t.units)
        obs.groups.add(t.group)
        for alias, base in t.row.bindings.items():
            membership[alias] = {"left_null_ext": span_ref(base)} if isinstance(base, Source) else base.identity
            if isinstance(base, Base) and (dim := joins.get(alias)):
                cls = classes[alias] = dim.winners.get(t.row.value(dim.lookup.fact_key), (base.identity,))
                obs.witnesses[cls].add(span_ref(dim.lookup.join))
        obs.add("Terminal", q.measure_span, group=t.group, units=t.units, operands=list(map(value, t.operands)), membership=membership)
        for i, o in enumerate(trace.origins(t)):
            role, c = "measure" if i else "group", o.column
            obs.columns[role].add((o.relation, c.name))
            if c.alias in classes:
                obs.bound[role].add(classes[c.alias])
            obs.add("Origin " + role, o.expression, occurrence=c.alias, relation=o.relation, column=c.name, witness=membership[c.alias], value=value(o.value))
    return facts
def compare(old: Observation, new: Observation) -> set[Category]:
    cats = old.categories | new.categories
    for side, other in ((old, new), (new, old)):
        surviving = {ident for w in other.witnesses for ident in w}
        for cls in sorted(side.witnesses.keys() - other.witnesses.keys()):
            rel, fates = cls[0][0], set()
            for join, candidates in other.fates[rel].items():
                for identity in cls:
                    fate, src = candidates.get(identity, ("unmatched_key", join))
                    fates.add((("class_changed" if identity in surviving else "no_terminal") if fate == "eligible" else fate, span_ref(src)))
            cats.update(("WITNESS_DIFF", rel, source, kind, ref) for source in side.witnesses[cls] for kind, ref in fates or {("relation_unjoined", other.root.stage.side)})
    if old.mult and new.mult:
        if old.mult != new.mult:
            cats.add(("MULT_CHANGE", "increase" if new.mult > old.mult else "decrease", *sorted(old.contributors | new.contributors)))
        shared = old.witnesses.keys() & new.witnesses.keys()
        cats.update(("ORIGIN_CHANGE", r, *old.roles[r], *new.roles[r]) for r in old.roles if old.columns[r] != new.columns[r] or shared & (old.bound[r] ^ new.bound[r]))
        if old.form != new.form or old.results != new.results:
            result = ("now_null" if None in new.results else "was_null") if (None in old.results) != (None in new.results) else ("value_changed" if old.results != new.results else "same_value")
            cats.add(("EXPR_CHANGE", old.form, old.roles["measure"][0], new.form, new.roles["measure"][0], result))
    return cats
def reconcile(summary: Phase1Summary, evidence: Evidence, unit: str = "") -> Reconciliation:
    partitions: list[Events] = []
    left, right = observe(evidence.old, partitions), observe(evidence.new, partitions)
    facts = {}
    for f in sorted(summary.changed_facts & left.keys() & right.keys()):
        cats, delta, rows = compare(left[f], right[f]), {}, []
        for g in sorted(left[f].groups | right[f].groups, key=group_key):
            old, new = summary.old_contributions.get((f, g), ABSENT), summary.new_contributions.get((f, g), ABSENT)
            rows.append((g, old, new))
            if old != new:
                delta[g] = (new.value or 0) - (old.value or 0)
            ok, nk = ("absent" if not s.present else "null" if s.value is None else "present" for s in (old, new))
            if ok != nk or old.nonnull != new.nonnull:
                cats.add(("STATE_CHANGE", ok, nk, "nonnull_inc" if new.nonnull > old.nonnull else "nonnull_dec" if new.nonnull < old.nonnull else "", left[f].roles["measure"][0], right[f].roles["measure"][0]))
        facts[f] = FactEvidence(movement_gross(delta), movement_shape(delta), tuple(sorted(cats)), delta, {"old": left[f].events, "new": right[f].events, "states": rows})
    return reconcile_evidence(summary, facts, unit, tuple(partitions), (evidence.old.query, evidence.new.query))
def check_partition(part: Any, side: str, refs: set[str] | None) -> tuple[str, str, str, list[Any]]:
    require(type(part) in (list, tuple) and bool(part))
    pkind, pref, hdr = part[0]
    require(pkind == "Partition" and type(pref) is str and pref.startswith(f"join {side}:") and (refs is None or pref in refs) and type(hdr) is dict and type(occ := hdr["occurrence"]) is str and bool(occ) and type(wc := hdr["winner_class"]) in (list, tuple) and type(cw := hdr["counter_witnesses"]) in (list, tuple))
    winners, cands, observed, seen, qref = list[Any](), list[Any](), list[Any](), set[tuple[Any, ...]](), ""
    for k, r, f in part[1:]:
        require(type(r) is str and (refs is None or r in refs) and type(f) is dict and valid_id(ident := f["physical_identity"]) and (tid := tuple(ident)) not in seen and type(f["values"]) is dict)
        seen.add(tid)
        if k == "Filtered":
            require(r.startswith(f"predicate {side}:") and f["truth"] in ("FALSE", "NULL"))
            observed.append([ident, "filtered_in_dim", r])
        elif k == "Competitor":
            require(r.startswith(f"qualify {side}:") and type(f["rank"]) is int and f["rank"] >= 1 and (not qref or r == qref))
            qref = r
            (winners if f["rank"] == 1 else observed).append(ident if f["rank"] == 1 else [ident, "outranked", r])
        else:
            require(k == "Candidate" and r == pref)
            cands.append(ident)
    require(not (qref and cands) and (not qref or bool(winners)) and list(wc) == winners and list(cw) == observed)
    return pref, occ, sha256(_j(part).encode()).hexdigest(), winners[:1] or cands
def checked_states(events: Events, rows: Any, i: int, deltas: dict[str | None, int], side: str, scale: int, fetch: Callable[[int], Any], cache: dict[tuple[str, int], tuple[str, str, str, list[Any]]],
                   refs: set[str] | None = None, q: Query | None = None, m_ref: str | None = None, j_refs: list[str] | None = None) -> dict[str | None, State]:
    states, (group, measure, fact) = {r[0]: State(*r[i]) for r in rows}, events[:3]
    form, root, arity = measure[2]["form"], fact[2], {"sum_col": 1, "sum_product": 2, "count_star": 0, "count_col": 1}[measure[2]["form"]]
    require([group[0], measure[0], fact[0]] == ["Group source", "Measure source", "Fact"] and group[2]["form"] == "column" and group[1].startswith(f"column {side}:") and measure[1].startswith(f"expression {side}:") and fact[1].startswith(f"scan {side}:") and (m_ref is None or measure[1] == m_ref) and (refs is None or all(r in refs for _, r, _ in events)))
    require(len(group[2]["columns"]) == 1 and len(measure[2]["columns"]) == arity and all(type(e[2]["columns"]) is list for e in (group, measure)) and type(root["occurrence"]) is str and bool(root["occurrence"]) and valid_id(root["physical_identity"]) and type(root["dropped"]) is bool)
    require(q is None or (group[1] == span_ref(q.group_span) and group[2]["columns"] == role_cols(q, [q.group]) and form == query_form(q) and measure[2]["columns"] == role_cols(q, q.measure) and fact[1] == span_ref(next(s for s, (n, _) in q.scans.items() if n == q.fact)) and root["occurrence"] == q.base))
    jkinds = {span_ref(s): k for s, (k, _, _) in q.joins.items()} if q else None
    aliases, dropped, alive, matches, totals, phase, stream = [root["occurrence"]], root["dropped"], {_j([root["physical_identity"]]): [root["physical_identity"]]}, dict[str, int](), dict[str | None, State](), 0, iter(events[3:])
    def check_casualty(ev: tuple[Any, ...], exp: str, fatal: str, truths: tuple[str, ...], pk: str) -> None:
        ck, cr, cf = ev
        require(ck == "Casualty" and (cr == exp if exp else cr.startswith(f"predicate {side}:")) and cf["fatal"] == fatal and cf["truth"] in truths and "value" in cf and type(no := cf["null_origin"]) is str and (no == "none" or bool(re.fullmatch(rf"base_null:{NAME}\.{NAME}", no)) or (no.startswith("left_null_ext:") and no[14:] in matches)) and type(cf["parent"]) in (list, tuple) and _j(cf["parent"]) == pk)
    for kind, ref, fields in stream:
        if kind == "Lookup":
            pid, alias = fields["partition_id"], fields["occurrence"]
            require(phase == 0 and ref not in matches and ref.startswith(f"join {side}:") and type(pid) is int and pid >= 0 and type(alias) is str and bool(alias) and alias not in aliases)
            pref, occ, digest, ids = cache.get((side, pid)) or cache.setdefault((side, pid), check_partition(fetch(pid), side, refs))
            require((pref, occ, digest) == (ref, alias, fields["partition_sha256"]))
            aliases.append(alias)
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
            require(kind == "Terminal" and ref == measure[1] and type(row) is dict and row.keys() == set(aliases) and (g is None or type(g) is str) and type(args) is list and len(args) == arity and (tk := _j([row[a] for a in aliases])) in alive)
            del alive[tk]
            _, mult, nonnull, total = totals.get(g, ABSENT)
            if form.startswith("count_"):
                require(type(u) is int and u == int(None not in args))
                totals[g] = State(True, mult + 1, nonnull + u, nonnull + u)
            else:
                require((u is None) == (None in args) and (u is None or (type(u) is int and (len(args) == 1 or type(args[0]) is int) and u == to_units(Decimal(args[-1]) if type(args[-1]) is str and len(args[-1]) <= 64 and re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]{1,2})?", args[-1]) else args[-1], scale) * (args[0] if len(args) == 2 else 1))))
                totals[g] = State(True, mult + 1, nonnull + (u is not None), total if u is None else (total or 0) + u)
            for role, source, vals in (("group", group, [g]), ("measure", measure, args)):
                for name, val in zip(source[2]["columns"], vals, strict=True):
                    a, _, rel, col = re.split(r"[@:.]", name)
                    require(tuple(next(stream, ())) == ("Origin " + role, source[1], {"occurrence": a, "relation": rel, "column": col, "witness": row[a], "value": val}))
    require(not alive and (j_refs is None or list(matches) == j_refs) and dropped is (not totals) and len(states) == len(rows) and all((g is None or type(g) is str) and (a[0] or b[0]) for g, a, b in rows) and all(type(s.present) is bool and type(s.mult) is int and type(s.nonnull) is int and (s.value is None or type(s.value) is int) and (s.present or s == ABSENT) for s in states.values()) and totals == {g: s for g, s in states.items() if s.present} and bool(deltas) and deltas == {g: (b[3] or 0) - (a[3] or 0) for g, a, b in rows if a != b})
    return states
def check_coverage(summary: Phase1Summary, facts: dict[int, FactEvidence], partitions: tuple[Events, ...], queries: tuple[Query, Query] | None = None) -> None:
    cache: dict[tuple[str, int], tuple[str, str, str, list[Any]]] = {}
    try:
        for i, (side, ledger) in enumerate((("old", summary.old_contributions), ("new", summary.new_contributions)), 1):
            q = queries[i - 1] if queries else None
            refs, m_ref, j_refs = ({span_ref(s) for s in q.sources}, span_ref(q.measure_span), [span_ref(s) for s in q.joins]) if q else (None, None, None)
            actual: dict[tuple[int, str | None], State] = {}
            for f, ev in facts.items():
                require(ev.gross == summary.fact_gross[f])
                actual.update({(f, g): s for g, s in checked_states(ev.payload[side], ev.payload["states"], i, ev.group_deltas, side, summary.scale, partitions.__getitem__, cache, refs, q, m_ref, j_refs).items() if s.present})
            require(actual == {key: s for key, s in ledger.items() if key[0] in facts and s.present})
    except (ArithmeticError, ValueError, KeyError, IndexError, AttributeError, TypeError) as error:
        raise ReconcileError("INCOMPLETE_EVIDENCE") from error
def reconcile_evidence(summary: Phase1Summary, facts: dict[int, FactEvidence], unit: str = "", partitions: tuple[Events, ...] = (), queries: tuple[Query, Query] | None = None) -> Reconciliation:
    require(summary.identical == (summary.outputs_equal and not summary.changed_facts) and facts.keys() <= summary.changed_facts, "RECONCILE_INVARIANT")
    groups, cohorts = defaultdict[str, list[int]](list), []
    for f, ev in sorted(facts.items()):
        if ev.payload and any(c[0] in PRIMARY for c in ev.categories):
            groups[_j((ev.movement_shape, ev.categories))].append(f)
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
    check_coverage(summary, facts, partitions, queries)
    vectors = [{g: d for g, d in c.vector.items() if d} for c in cohorts]
    return Reconciliation(tuple(cohorts), tuple((i, j) for i, v in enumerate(vectors, 1) for j, w in enumerate(vectors, 1) if i < j and v and v == {g: -d for g, d in w.items()}), facts, partitions)
def format_reconciliation(summary: Phase1Summary, rec: Reconciliation, unit: str = "") -> str:
    lines = [f"Unexplained {format_amount(0, summary.scale, unit)} (0 facts)", "Check B: passed", "Check C: passed"]
    for i, c in enumerate(rec.cohorts, 1):
        ev = rec.facts[c.members[0]]
        movement = ("transfer " + " -> ".join(map(fmt_group, sorted(c.vector, key=c.vector.__getitem__))) if ev.movement_shape.startswith("transfer_1_to_1(") and len(c.vector) == 2 and max(c.vector.values()) == c.gross else "vector " + ", ".join(f"{fmt_group(g)} {format_amount(d, summary.scale, unit, signed=True)}" for g, d in c.vector.items()) if c.gross else "structural-only groups=" + ", ".join(map(fmt_group, c.vector)))
        lines.append(f"Cohort {i}: gross {format_amount(c.gross, summary.scale, unit)} facts={len(c.members)} shape={ev.movement_shape} {movement} | " + "; ".join(f"{k}({', '.join(filter(None, fs))})" for k, *fs in ev.categories))
    lines.extend(f"Offset: Cohort {a} and Cohort {b} have opposite group vectors" for a, b in rec.offsets)
    return "\n".join(lines)
def write_artifact(dest: Path, old: Query, new: Query, summary: Phase1Summary, rec: Reconciliation, ties: list[Tie], fingerprints: dict[str, tuple[int, str]], args: Namespace) -> None:
    assigned = {f: i for i, c in enumerate(rec.cohorts, 1) for f in c.members}
    require(rec.facts.keys() == assigned.keys() == summary.changed_facts, "UNRECONCILED")
    check_coverage(summary, rec.facts, rec.partitions, (old, new))
    meta = dict(HEADER, contract={"by": args.by, "fact": args.fact, "measure": args.measure, "family": old.family, "scale": summary.scale, "unit": getattr(args, "unit", None) or ""}, fingerprints=fingerprints, versions=VERSIONS, offsets=rec.offsets, sql={"old": old.sql, "new": new.sql}, ties=[t._asdict() for t in ties], summary={"gross": summary.gross, "net": summary.net, "changed_facts": len(rec.facts), "groups": list(summary.group_deltas.items())})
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
def show_fact(review_path: str, raw_fact: str) -> str:
    if not re.fullmatch(r"-?[0-9]{1,39}", raw_fact) or not -(2**127) <= int(raw_fact) < 2**127:
        raise ValueError("CONTRACT")
    path = str(local(review_path)).replace("'", "''")
    try:
        with connect() as db:
            db.execute(f"{SCHEMA}; ATTACH '{path}' AS review (READ_ONLY, TYPE DUCKDB); SET enable_external_access=false")
            definitions = dict(db.execute("SELECT database_name, list(sql ORDER BY table_name) FROM duckdb_tables() GROUP BY 1").fetchall())
            require(definitions["memory"] == definitions["review"] and not any(db.execute(f"SELECT 1 FROM {c} WHERE database_name='review'").fetchall() for c in ("duckdb_views()", "duckdb_functions()")))
            meta = {k: json.loads(v) for k, v in db.execute("SELECT * FROM review.main.meta").fetchall()}
            contract, summary, versions = meta["contract"], meta["summary"], meta["versions"]
            scale, unit = contract["scale"], contract["unit"]
            require(all(_j(meta[k]) == _j(v) for k, v in HEADER.items()) and type(scale) is int and 0 <= scale <= 38 and isinstance(unit, str) and (contract["family"] == "sum" or contract["family"] == "count" and scale == 0) and all(re.fullmatch(NAME, contract[k]) for k in ("by", "measure")) and bool(re.fullmatch(rf"{NAME}\.{NAME}", contract["fact"])))
            require(type(versions) is list and len(versions) == 3 and all(re.fullmatch(r"[0-9]+(?:\.[0-9]+)+", v) for v in versions) and all(type(summary[k]) is int for k in ("gross", "net", "changed_facts")) and summary["gross"] >= abs(summary["net"]) and summary["changed_facts"] >= 0 and valid_pairs(summary["groups"]))
            require(bool(meta["fingerprints"]) and all(type(n) is int and n >= 0 and re.fullmatch("[0-9a-f]{64}", h) for n, h in meta["fingerprints"].values()) and all(type(meta["sql"][s]) is str and meta["sql"][s].strip() for s in ("old", "new")) and type(meta["offsets"]) is list and type(meta["ties"]) is list)
            sources, by_side, extra = dict[str, str](), {"old": list[str](), "new": list[str]()}, list[tuple[str, str, dict[str, Any]]]()
            for side, _, *s, text in db.execute("SELECT * FROM review.main.sources ORDER BY side, source_id").fetchall():
                require(side in by_side and type(s[0]) is str and all(type(x) is int and x >= 0 for x in s[1:]) and type(text) is str and bool(text.strip()) and (ref := span_ref(Source(side, *s))) not in sources)
                sources[ref] = text
                by_side[side].append(ref)
            exprs = {s: [r for r in by_side[s] if r.startswith(f"expression {s}:")] for s in by_side}
            require(all(len(v) == 1 for v in exprs.values()))
            def fetch(pid: int) -> Any:
                extra.extend(part := json.loads(db.execute("SELECT events_json FROM review.main.partitions WHERE partition_id=?", [pid]).fetchall()[0][0]))
                return part
            sql = "SELECT d.*, e.payload_json, c.gross, c.fact_count, c.movement_shape, c.signature, c.vector_json FROM review.main.fact_delta d FULL JOIN review.main.evidence e USING (fact_id) LEFT JOIN review.main.cohort c USING (cohort_id) WHERE coalesce(d.fact_id, e.fact_id)=?::HUGEINT"
            for fid, cid, gross, structural, states, deltas, payload, cgross, cfacts, cshape, signature, cvector in db.execute(sql, [raw_fact]).fetchall():
                sig, states, deltas, payload, vec = map(json.loads, (signature, states, deltas, payload, cvector))
                require(type(cid) is int and cid >= 1 and type(sig) is list and len(sig) == 2 and type(cshape) is str and type(payload) is dict and payload.keys() == {"old", "new"})
                shape, categories = sig
                require(valid_pairs(deltas) and shape == cshape == movement_shape(dict(deltas)) and signature == _j(sig) and type(categories) is list and all(type(c) is list and bool(c) and all(type(x) is str for x in c) for c in categories) and any(c[0] in PRIMARY for c in categories))
                require(type(cgross) is str and bool(re.fullmatch(r"0|[1-9][0-9]*", cgross)) and type(cfacts) is int and 1 <= cfacts <= summary["changed_facts"] and (cgross == "0") == (cshape == "structural") and valid_pairs(vec) and bool(vec) and movement_gross(dict(vec)) <= int(cgross) and structural is (gross == "0") and gross == str(movement_gross(dict(deltas))) and int(gross) <= int(cgross) <= summary["gross"] and (cfacts > 1 or (cgross == gross and dict(vec) == dict(deltas))))
                lines = [f"Fact {fid}: cohort={cid} gross={format_amount(int(gross), scale, unit)} shape={shape}", *(f"Group {fmt_group(g)} {format_amount(d, scale, unit, signed=True)}" for g, d in deltas)]
                for i, side in enumerate(("old", "new"), 1):
                    extra.clear()
                    events = payload[side]
                    require(events[1][2]["form"].startswith(contract["family"] + "_"))
                    parsed = checked_states(events, states, i, dict(deltas), side, scale, fetch, {}, set(by_side[side]), None, exprs[side][0], [r for r in by_side[side] if r.startswith(f"join {side}:")])
                    reassemble({(fid, g): s for g, s in parsed.items()}, contract["family"], events[1][2]["form"] == "count_star")
                    lines.extend([f"Side {side}:", *(f"  {fmt_group(g)} present={p} mult={m} nonnull={n} value={'NULL' if a is None else format_amount(a, scale, unit)}" for g, (p, m, n, a) in parsed.items()), *(f"  {k}: {r} {sources[r]!r} " + " ".join(f"{fk}={tuple(v) if fk == 'physical_identity' else v!r}" for fk, v in f.items()) for k, r, f in (*events, *extra))])
                return "\n".join(lines)
    except (duckdb.Error, ArithmeticError, ValueError, KeyError, IndexError, AttributeError, TypeError, RecursionError) as error:
        raise ValueError("INVALID_ARTIFACT") from error
    raise ValueError("FACT_NOT_FOUND")

"""Structural cohorts, reconciliation, atomic review artifacts, and read-only inspection."""
import json
import os
import re
import tempfile
from argparse import Namespace
from collections import Counter, defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

import duckdb

from .frontend import Query, Source
from .phase1 import ABSENT, Phase1Summary, State, format_amount, reassemble
from .preflight import Identity, Tie
from .replay import Base, Dimension, Evidence, ReplayError, Row, Test, Trace
from .snapshot import VERSIONS, connect, local

Category = tuple[str, ...]
Events = list[tuple[str, str, dict[str, Any]]]
Fates = dict[Identity, tuple[str, Source]]
PRIMARY = frozenset({"CASUALTY", "WITNESS_DIFF", "MULT_CHANGE", "ORIGIN_CHANGE", "EXPR_CHANGE"})
HEADER = {"format": "tieout.review", "schema_version": 2, "checks": {"check_a": "passed", "check_b": "passed", "check_c": "passed", "reconciled": True}}
SCHEMA = """CREATE TABLE meta (key VARCHAR, value VARCHAR, PRIMARY KEY (key)); CREATE TABLE partitions (partition_id INTEGER, events_json VARCHAR, PRIMARY KEY (partition_id));
CREATE TABLE sources (side VARCHAR, source_id INTEGER, kind VARCHAR, start_offset INTEGER, end_offset INTEGER, line INTEGER, col INTEGER, end_line INTEGER, end_col INTEGER, text VARCHAR, PRIMARY KEY (side, source_id));
CREATE TABLE cohort (cohort_id INTEGER, gross VARCHAR, fact_count INTEGER, movement_shape VARCHAR, signature VARCHAR, vector_json VARCHAR, PRIMARY KEY (cohort_id));
CREATE TABLE fact_delta (fact_id HUGEINT, cohort_id INTEGER, gross VARCHAR, structural_only BOOLEAN, states_json VARCHAR, group_deltas_json VARCHAR, PRIMARY KEY (fact_id));
CREATE TABLE evidence (fact_id HUGEINT, payload_json VARCHAR, PRIMARY KEY (fact_id))"""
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
def span_ref(s: Source) -> str:
    return f"{s.kind} {s.side}:{s.line}:{s.column}-{s.end_line}:{s.end_column}"
def group_key(g: str | None) -> tuple[bool, str]:
    return g is None, "" if g is None else g
def fmt_group(g: str | None) -> str:
    return "NULL" if g is None else repr(g)
def _j(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))
def value(v: Any) -> Any:
    # Replay keeps temporal values as (binary sort key, exact display text).
    return v[1] if isinstance(v, tuple) else v if isinstance(v, (int, str)) or v is None else str(v)

class Observation:
    def __init__(self, q: Query, root: Row, dropped: bool):
        self.root, self.mult, self.roles = root, 0, {}
        self.events: Events = []
        self.categories: set[Category] = set()
        self.witnesses: dict[tuple[Identity, ...], set[str]] = defaultdict(set)
        self.columns: dict[str, set[tuple[str, str]]] = defaultdict(set)
        self.bound: dict[str, set[tuple[Identity, ...]]] = defaultdict(set)
        self.fates: dict[str, dict[Source, Fates]] = defaultdict(dict)
        self.groups: set[str | None] = set()
        self.contributors: set[str] = set()
        self.results: set[int | None] = set()
        self.form = ("count_col" if q.measure else "count_star") if q.family == "count" else ("sum_product" if len(q.measure) == 2 else "sum_col")
        for role, span, cols in (("group", q.group_span, [q.group]), ("measure", q.measure_span, q.measure)):
            names = sorted(f"{c.alias}@{q.names[c.alias]}:{q.inputs.get(q.names[c.alias], (q.names[c.alias], []))[0]}.{c.name}" for c in cols)
            self.roles[role] = (span_ref(span), *names)
            self.add(role.title() + " source", span, columns=names, form=self.form if role == "measure" else "column")
        self.add("Fact", root.stage, physical_identity=root.id[2][0], dropped=dropped)
    def add(self, kind: str, source: Source, **fields: Any) -> None:
        self.events.append((kind, span_ref(source), fields))
def partition(dim: Dimension, key: Any, filtered: list[Base]) -> tuple[Events, Fates]:
    d, fates = dim.lookup, {}
    events: Events = [("Partition", span_ref(d.join), {"occurrence": d.key.alias, "key": value(key), "winner_class": dim.winners.get(key, ())})]
    for b in dim.partitions.get(key, []) + filtered:
        fields = {"physical_identity": b.identity, "values": {k: value(v) for k, v in b.values.items()}}
        fates[b.identity] = ("eligible", d.join)
        if bad := next((s for s in dim.tests if b.filters.get(s, True) is not True), None):
            fates[b.identity] = ("filtered_in_dim", bad)
            events.append(("Filtered", span_ref(bad), dict(fields, truth="NULL" if b.filters[bad] is None else "FALSE")))
        elif d.qualify:
            if b.ranks[d.qualify] > 1:
                fates[b.identity] = ("outranked", d.qualify)
            events.append(("Competitor", span_ref(d.qualify), dict(fields, rank=b.ranks[d.qualify])))
        else:
            events.append(("Candidate", span_ref(d.join), fields))
    return events, fates
def observe(trace: Trace, partitions: list[Events]) -> dict[int, Observation]:
    q, inputs, stages, terminal = trace
    dropped, joins = trace.dropped, {}
    facts = {r.fact: Observation(q, r, r.fact in dropped) for r in inputs}
    for stage in stages:
        op, src = stage.operation, stage.source
        if isinstance(op, Dimension):
            joins[op.lookup.key.alias] = op
            filtered: dict[Any, list[Base]] = defaultdict(list)
            for b in op.candidates:
                if any(b.filters.get(s, True) is not True for s in op.tests):
                    filtered[b.values[op.lookup.key.name]].append(b)
            shared: dict[Any, tuple[int, Fates]] = {}
            for obs in facts.values():
                key = obs.root.value(op.lookup.fact_key)
                if key not in shared:
                    events, fates = partition(op, key, filtered[key])
                    shared[key] = len(partitions), fates
                    partitions.append(events)
                index, obs.fates[op.lookup.relation][src] = shared[key]
                obs.add("Lookup", src, partition_id=index)
        for r in inputs:
            obs, outcome = facts[r.fact], stage.outcomes[r.id]
            if isinstance(op, Dimension):
                obs.add("Join", src, kind_of_join=op.lookup.kind, matches=outcome, parent=r.id[2])
            if r.id in stage.deaths or (outcome and outcome > 1):
                obs.contributors.add(span_ref(src))
            if r.id in stage.deaths:
                col = op.condition.column if isinstance(op, Test) else op.lookup.fact_key
                binding, v = r.bindings[col.alias], r.value(col)
                null = "left_null_ext:" + span_ref(binding) if isinstance(binding, Source) else ("base_null:" + binding.identity[0] + "." + col.name if v is None else "none")
                kind = ("fact_drop_" if r.fact in dropped else "copy_pruned_") + ("filter" if isinstance(op, Test) else "inner_join")
                truth = ("NULL" if outcome is None else "FALSE") if isinstance(op, Test) else "no_match"
                obs.categories.add(("CASUALTY", q.side, span_ref(src), kind, truth, null))
                obs.add("Casualty", src, fatal=kind, truth=truth, null_origin=null, parent=r.id[2], value=value(v))
        inputs = stage.rows
    for t in terminal:
        obs = facts[t.row.fact]
        obs.mult += 1
        obs.results.add(t.units)
        obs.groups.add(t.group)
        membership: dict[str, Any] = {}
        classes = {}
        for alias, base in t.row.bindings.items():
            membership[alias] = {"left_null_ext": span_ref(base)} if isinstance(base, Source) else base.identity
            if isinstance(base, Base) and (dim := joins.get(alias)):
                cls = classes[alias] = dim.winners.get(t.row.value(dim.lookup.fact_key), (base.identity,))
                obs.witnesses[cls].add(span_ref(dim.lookup.join))
        obs.add("Terminal", q.measure_span, group=t.group, units=t.units, operands=list(map(value, t.operands)), membership=membership)
        for i, origin in enumerate(trace.origins(t)):
            role, c = "measure" if i else "group", origin.column
            obs.columns[role].add((origin.relation, c.name))
            if c.alias in classes:
                obs.bound[role].add(classes[c.alias])
            obs.add("Origin " + role, origin.expression, occurrence=c.alias, relation=origin.relation, column=c.name, witness=membership[c.alias], value=value(origin.value))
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
        for role in old.roles:
            if old.columns[role] != new.columns[role] or shared & (old.bound[role] ^ new.bound[role]):
                cats.add(("ORIGIN_CHANGE", role, *old.roles[role], *new.roles[role]))
        if old.form != new.form or old.results != new.results:
            result = ("now_null" if None in new.results else "was_null") if (None in old.results) != (None in new.results) else ("value_changed" if old.results != new.results else "same_value")
            cats.add(("EXPR_CHANGE", old.form, old.roles["measure"][0], new.form, new.roles["measure"][0], result))
    return cats
def state_kind(s: State) -> str:
    return "absent" if not s.present else "null" if s.value is None else "zero" if s.value == 0 else "nonzero"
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
            if state_kind(old) != state_kind(new) or old.nonnull != new.nonnull:
                cats.add(("STATE_CHANGE", state_kind(old), state_kind(new), "nonnull_inc" if new.nonnull > old.nonnull else "nonnull_dec" if new.nonnull < old.nonnull else "", left[f].roles["measure"][0], right[f].roles["measure"][0]))
        losses, gains = sum(d < 0 for d in delta.values()), sum(d > 0 for d in delta.values())
        shape = (("structural", "gain", "multi_gain"), ("loss", "mixed", "one_to_many"), ("multi_loss", "many_to_one", "mixed"))[min(losses, 2)][min(gains, 2)]
        if losses == gains == 1 and len(delta) == 2 and sum(delta.values()) == 0:
            shape = "transfer_1_to_1(" + ",".join("-" if d < 0 else "+" for d in delta.values()) + ")"
        gross = max(sum(d for d in delta.values() if d > 0), -sum(d for d in delta.values() if d < 0))
        facts[f] = FactEvidence(gross, shape, tuple(sorted(cats)), delta, {"old": left[f].events, "new": right[f].events, "states": rows})
    return reconcile_evidence(summary, facts, unit, tuple(partitions))

def checked_states(events: Events, rows: Any, i: int, deltas: dict[str | None, int]) -> dict[str | None, State]:
    states = {r[0]: State(*r[i]) for r in rows}
    counts = Counter(fields["group"] for kind, _, fields in events if kind == "Terminal")
    if ([e[0] for e in events[:3]] != ["Group source", "Measure source", "Fact"] or not events[2][2]["physical_identity"] or len(states) != len(rows)
            or any(type(s.mult) is not int or type(s.nonnull) is not int for s in states.values()) or not deltas or deltas != {g: (b[3] or 0) - (a[3] or 0) for g, a, b in rows if a != b}
            or counts != {g: s.mult for g, s in states.items() if s.present} or not counts and not any(e[0] == "Casualty" for e in events)):
        raise ReconcileError("INCOMPLETE_SIDE")
    return states
def _ident(raw: Any) -> tuple[Any, ...]:
    if isinstance(raw, (list, tuple)) and len(raw) in (2, 3) and all(type(x) is str and x for x in raw[:-1]) and type(raw[-1]) is int and raw[-1] >= 0:
        return tuple(raw)
    raise ReconcileError("INCOMPLETE_PARTITION")
def checked_partitions(events: Any, side: str, fetch: Callable[[int], Any]) -> list[Any]:
    def ok_rows(rows: Any) -> bool:
        return isinstance(rows, (list, tuple)) and all(isinstance(e, (list, tuple)) and len(e) == 3 and isinstance(e[0], str) and isinstance(e[1], str) and isinstance(e[2], dict) for e in rows)
    extra: list[Any] = []
    seen: set[str] = set()
    if not ok_rows(events):
        raise ReconcileError("INCOMPLETE_PARTITION")
    for _, ref, fields in (e for e in events if e[0] == "Lookup"):
        pid = fields.get("partition_id")
        if ref in seen or not ref.startswith(f"join {side}:") or type(pid) is not int or pid < 0 or not (part := fetch(pid)) or not ok_rows(part):
            raise ReconcileError("INCOMPLETE_PARTITION")
        seen.add(ref)
        pkind, pref, header = part[0]
        if pkind != "Partition" or pref != ref or not isinstance(header.get("occurrence"), str) or not header["occurrence"] or "key" not in header or not isinstance(header.get("winner_class"), (list, tuple)):
            raise ReconcileError("INCOMPLETE_PARTITION")
        winners = [_ident(w) for w in header["winner_class"]]
        body = [(k, r, f, _ident(f.get("physical_identity"))) for k, r, f in part[1:]]
        comps = [(r, f.get("rank"), i) for k, r, f, i in body if k == "Competitor"]
        cands = [r for k, r, _, _ in body if k == "Candidate"]
        filts = [(r, f.get("truth")) for k, r, f, _ in body if k == "Filtered"]
        if (len(set(winners)) != len(winners) or len({i for *_, i in body}) != len(body) or len(comps) + len(cands) + len(filts) != len(body)
                or any(not isinstance(f.get("values"), dict) or not f["values"] for _, _, f, _ in body) or (comps and cands) or bool(comps) != bool(winners)
                or any(not r.startswith(f"qualify {side}:") or type(rank) is not int for r, rank, _ in comps) or len({r for r, _, _ in comps}) > 1
                or any(r != ref for r in cands) or any(not r.startswith(f"predicate {side}:") or t not in ("FALSE", "NULL") for r, t in filts)
                or [i for _, rank, i in comps if rank == 1] != winners or any(rank != n and (n == 1 or rank != comps[n - 2][1]) for n, (_, rank, _) in enumerate(comps, 1))
                or any(type(ef.get("matches")) is not int or ef["matches"] != (1 if winners else len(cands)) for ek, er, ef in events if ek == "Join" and er == ref)):
            raise ReconcileError("INCOMPLETE_PARTITION")
        extra.extend(part)
    if any(er not in seen for ek, er, _ in events if ek == "Join"):
        raise ReconcileError("INCOMPLETE_PARTITION")
    return extra
def check_fates(categories: Any, observed: set[tuple[str, str]]) -> None:
    if any(c[0] == "WITNESS_DIFF" and c[3] in ("outranked", "filtered_in_dim") and (("Competitor" if c[3] == "outranked" else "Filtered"), c[4]) not in observed for c in categories):
        raise ReconcileError("INCOMPLETE_PARTITION")
def check_coverage(summary: Phase1Summary, facts: dict[int, FactEvidence], partitions: tuple[Events, ...] = (), refs: set[str] | None = None) -> None:
    observed: dict[int, set[tuple[str, str]]] = defaultdict(set)
    for i, (side, ledger) in enumerate((("old", summary.old_contributions), ("new", summary.new_contributions)), 1):
        actual: dict[tuple[int, str | None], State] = {}
        for f, ev in facts.items():
            events = ev.payload.get(side, [])
            actual.update({(f, g): s for g, s in checked_states(events, ev.payload.get("states", ()), i, ev.group_deltas).items() if s.present})
            extra = checked_partitions(events, side, lambda pid: partitions[pid] if pid < len(partitions) else ())
            if refs is not None and any(r not in refs for _, r, _ in (*events, *extra)):
                raise ReconcileError("INCOMPLETE_PARTITION")
            observed[f].update((k, r) for k, r, x in extra if k == "Filtered" or (k == "Competitor" and x["rank"] > 1))
        if actual != {key: s for key, s in ledger.items() if key[0] in facts and s.present}:
            raise ReconcileError("INCOMPLETE_STATES")
    for f, ev in facts.items():
        check_fates(ev.categories, observed[f])

def reconcile_evidence(summary: Phase1Summary, facts: dict[int, FactEvidence], unit: str = "", partitions: tuple[Events, ...] = ()) -> Reconciliation:
    if summary.identical != (summary.outputs_equal and not summary.changed_facts) or not facts.keys() <= summary.changed_facts:
        raise ReconcileError("RECONCILE_INVARIANT")
    groups: dict[str, list[int]] = defaultdict(list)
    for f, ev in sorted(facts.items()):
        if ev.payload and any(c[0] in PRIMARY for c in ev.categories):
            groups[_j((ev.movement_shape, ev.categories))].append(f)
    cohorts = []
    for sig, members in groups.items():
        vec: Counter[str | None] = Counter()
        for f in members:
            vec.update(facts[f].group_deltas)
        cohorts.append(Cohort(sum(facts[f].gross for f in members), tuple(members), sig, {g: vec[g] for g in sorted(vec, key=group_key)}))
    cohorts.sort(key=lambda c: (-c.gross, c.signature))
    assigned = Counter(f for c in cohorts for f in c.members)
    missing = summary.changed_facts - assigned.keys()
    gross = sum(summary.fact_gross[f] for f in missing)
    if sum(c.gross for c in cohorts) + gross != summary.gross or assigned + Counter(missing) != Counter(summary.changed_facts):
        raise ReconcileError("CONSERVATION")
    if missing or gross:
        raise ReconcileError(f"Unexplained {format_amount(gross, summary.scale, unit)} ({len(missing)} facts)")
    check_coverage(summary, facts, partitions)
    vectors = [{g: d for g, d in c.vector.items() if d} for c in cohorts]
    offsets = tuple((i, j) for i, v in enumerate(vectors, 1) for j, w in enumerate(vectors, 1) if i < j and v and v == {g: -d for g, d in w.items()})
    return Reconciliation(tuple(cohorts), offsets, facts, partitions)
def format_reconciliation(summary: Phase1Summary, rec: Reconciliation, unit: str = "") -> str:
    lines = [f"Unexplained {format_amount(0, summary.scale, unit)} (0 facts)", "Check B: passed", "Check C: passed"]
    for i, c in enumerate(rec.cohorts, 1):
        ev = rec.facts[c.members[0]]
        movement = ("transfer " + " -> ".join(map(fmt_group, sorted(c.vector, key=c.vector.__getitem__)))
                    if ev.movement_shape.startswith("transfer_1_to_1(") and len(c.vector) == 2 and max(c.vector.values()) == c.gross else
                    "vector " + ", ".join(f"{fmt_group(g)} {format_amount(d, summary.scale, unit, signed=True)}" for g, d in c.vector.items())
                    if c.gross else "structural-only groups=" + ", ".join(map(fmt_group, c.vector)))
        categories = "; ".join(f"{kind}({', '.join(filter(None, fields))})" for kind, *fields in ev.categories)
        lines.append(f"Cohort {i}: gross {format_amount(c.gross, summary.scale, unit)} facts={len(c.members)} shape={ev.movement_shape} {movement} | {categories}")
    lines.extend(f"Offset: Cohort {a} and Cohort {b} have opposite group vectors" for a, b in rec.offsets)
    return "\n".join(lines)
def write_artifact(dest: Path, old: Query, new: Query, summary: Phase1Summary, rec: Reconciliation, ties: list[Tie], fingerprints: dict[str, tuple[int, str]], args: Namespace) -> None:
    assigned = {f: i for i, c in enumerate(rec.cohorts, 1) for f in c.members}
    if not (rec.facts.keys() == assigned.keys() == summary.changed_facts):
        raise ReconcileError("UNRECONCILED")
    check_coverage(summary, rec.facts, rec.partitions, {span_ref(s) for q in (old, new) for s in q.sources})
    contract = {"by": args.by, "fact": args.fact, "measure": args.measure, "family": old.family, "scale": summary.scale, "unit": getattr(args, "unit", None) or ""}
    meta = dict(HEADER, contract=contract, fingerprints=fingerprints, versions=VERSIONS, offsets=rec.offsets, sql={"old": old.sql, "new": new.sql}, ties=[t._asdict() for t in ties], summary={"gross": summary.gross, "net": summary.net, "changed_facts": len(rec.facts), "groups": list(summary.group_deltas.items())})
    rows: dict[str, list[tuple[Any, ...]]] = {
        "meta": [(k, _j(v)) for k, v in sorted(meta.items())],
        "sources": [(q.side, i, *s[1:], q.sql[s.start:s.end]) for q in (old, new) for i, s in enumerate(q.sources)],
        "cohort": [(i, str(c.gross), len(c.members), rec.facts[c.members[0]].movement_shape, c.signature, _j(list(c.vector.items()))) for i, c in enumerate(rec.cohorts, 1)],
        "fact_delta": [(str(f), assigned[f], str(e.gross), not e.gross, _j(e.payload["states"]), _j(list(e.group_deltas.items()))) for f, e in rec.facts.items()],
        "partitions": [(i, _j(events)) for i, events in enumerate(rec.partitions)],
        "evidence": [(str(f), _j({s: e.payload[s] for s in ("old", "new")})) for f, e in rec.facts.items()],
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
            # Compare catalog definitions against a fresh schema before binding any stored objects.
            definitions = dict(db.execute("SELECT database_name, list(sql ORDER BY table_name) FROM duckdb_tables() GROUP BY 1").fetchall())
            if definitions["memory"] != definitions["review"] or any(db.execute(f"SELECT 1 FROM {c} WHERE database_name='review'").fetchall() for c in ("duckdb_views()", "duckdb_functions()")):
                raise ValueError
            meta = {k: json.loads(v) for k, v in db.execute("SELECT * FROM review.main.meta").fetchall()}
            scale, unit = meta["contract"]["scale"], meta["contract"]["unit"]
            if (any(_j(meta[k]) != _j(v) for k, v in HEADER.items()) or type(scale) is not int or not 0 <= scale <= 38 or not isinstance(unit, str) or meta["contract"]["family"] not in ("sum", "count")
                    or not (len(meta["versions"]) == 3 and meta["fingerprints"] and meta["summary"]) or not all(isinstance(meta["sql"][s], str) for s in ("old", "new"))):
                raise ValueError
            sources = {span_ref(Source(side, *s)): text for side, _, *s, text in db.execute("SELECT * FROM review.main.sources").fetchall()}
            sql = "SELECT d.*, e.payload_json, c.signature FROM review.main.fact_delta d FULL JOIN review.main.evidence e USING (fact_id) LEFT JOIN review.main.cohort c USING (cohort_id) WHERE coalesce(d.fact_id, e.fact_id)=?::HUGEINT"
            for fid, cid, gross, _, states, deltas, payload, signature in db.execute(sql, [raw_fact]).fetchall():
                shape, categories = json.loads(signature)
                states, deltas, payload = map(json.loads, (states, deltas, payload))
                if not all(t and t.strip() for t in sources.values()) or len(dict(deltas)) != len(deltas) or not any(c[0] in PRIMARY for c in categories):
                    raise ValueError
                lines = [f"Fact {fid}: cohort={cid} gross={format_amount(int(gross), scale, unit)} shape={shape}", *(f"Group {fmt_group(g)} {format_amount(d, scale, unit, signed=True)}" for g, d in deltas)]
                observed: set[tuple[str, str]] = set()
                for i, side in enumerate(("old", "new"), 1):
                    events = payload[side]
                    parsed = checked_states(events, states, i, dict(deltas))
                    reassemble({(fid, g): s for g, s in parsed.items()}, meta["contract"]["family"], events[1][2]["form"] == "count_star")
                    lines.extend([f"Side {side}:", *(f"  {fmt_group(g)} present={p} mult={m} nonnull={n} value={'NULL' if a is None else format_amount(a, scale, unit)}" for g, (p, m, n, a) in parsed.items())])
                    extra = checked_partitions(events, side, lambda pid: json.loads(db.execute("SELECT events_json FROM review.main.partitions WHERE partition_id=?", [pid]).fetchall()[0][0]))
                    observed.update((k, r) for k, r, f in extra if k == "Filtered" or (k == "Competitor" and f["rank"] > 1))
                    lines.extend(f"  {k}: {r} {sources[r]!r} " + " ".join(f"{fk}={tuple(v) if fk == 'physical_identity' else v!r}" for fk, v in f.items()) for k, r, f in (*events, *extra))
                check_fates(categories, observed)
                return "\n".join(lines)
    except (duckdb.Error, ArithmeticError, ValueError, KeyError, IndexError, AttributeError, TypeError, RecursionError) as error:
        raise ValueError("INVALID_ARTIFACT") from error
    raise ValueError("FACT_NOT_FOUND")

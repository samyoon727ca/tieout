"""Reconstruct changed facts from physical rows, independently of the SQL rewrite."""
import operator
import re
from argparse import Namespace
from collections.abc import Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from itertools import pairwise
from typing import Any, NamedTuple

import duckdb

from .frontend import DECIMAL, INTEGER, Column, Predicate, Query, Source
from .phase1 import ABSENT, Phase1Summary, State, to_units
from .preflight import Identity, Lookup
from .snapshot import NAME, Snapshot, Table, connect


class ReplayError(ValueError):
    exit_code = 4


class BudgetExceeded(ReplayError):
    exit_code = 5


@dataclass
class Budget:
    remaining: int
    retained: int = 0

    def charge(self, rows: int = 1) -> None:
        if rows > self.remaining:
            raise BudgetExceeded("Evidence incomplete — budget exceeded")
        self.remaining -= rows
        self.retained += rows


@dataclass
class Base:
    identity: Identity
    values: dict[str, Any]
    filters: dict[Source, bool | None] = field(default_factory=dict)
    ranks: dict[Source, int] = field(default_factory=dict)
    business: dict[str, Any] = field(default_factory=dict)


def temporal(expr: str) -> str:
    # Preserve nanoseconds, infinities and dates outside Python's datetime range.
    return f"if({expr} IS NULL, NULL, row(create_sort_key({expr}, 'ASC NULLS LAST'), {expr}::VARCHAR))"


def _projection(q: Query, name: str, table: Table) -> tuple[dict[str, str], list[str]]:
    cols = {c: f'"{c}"' if t in INTEGER or t in ("VARCHAR", "BOOLEAN") or re.fullmatch(DECIMAL, t) else temporal(f'"{c}"')
            for c, t in table.columns.items() if re.fullmatch(NAME, c) and (t in INTEGER or t in ("VARCHAR", "BOOLEAN") or re.fullmatch(DECIMAL, t) or re.fullmatch(r"DATE|TIMESTAMP(_[MN]?S| WITH TIME ZONE)?", t))}
    business = [] if table.kind == "parquet" else [k for k, in q.snap.db.execute("SELECT unnest(constraint_column_names) FROM duckdb_constraints() WHERE database_name='snap' AND schema_name='main' AND constraint_type='PRIMARY KEY' AND lower(table_name)=?", [name]).fetchall()]
    for key in business:
        cols.setdefault(key.lower(), '"' + key.replace('"', '""') + ('"' if table.columns[key.lower()] in INTEGER else '"::VARCHAR'))
    return cols, business


def retrieve(q: Query, lookups: list[Lookup], changed: frozenset[int], budget: Budget) -> dict[str, list[Base]]:
    """Union the needed keys across roles and sides before charging physical rows."""
    fact = q.snap.tables[q.fact]
    restricted = f'FROM {fact.sql} WHERE "{q.fact_key}" IN (SELECT unnest(?::HUGEINT[]))'
    scans: dict[str, set[str]] = {q.fact: set()}
    for d in lookups:
        scans.setdefault(d.relation, set()).add(f'"{d.key.name}" IN (SELECT "{d.fact_key.name}" FROM changed)')
    result: dict[str, list[Base]] = {}
    ids = [str(i) for i in sorted(changed)]
    for name, tests in scans.items():
        table = q.snap.tables[name]
        rows = result[name] = []
        if not ids:
            continue
        cols, business = _projection(q, name, table)
        source = restricted if name == q.fact else f'FROM {table.sql} WHERE {" OR ".join(sorted(tests))}'
        prefix = "" if name == q.fact else f"WITH changed AS (SELECT * {restricted})"
        sql = (f'{prefix} SELECT {table.identity}, {", ".join(cols.values())} {source} '
               f'ORDER BY 1 LIMIT {min(budget.remaining + 1, 2**63 - 1)}')
        cur = q.snap.db.execute(sql, [ids])
        while batch := cur.fetchmany(min(2048, budget.remaining + 1)):
            budget.charge(len(batch))
            for physical, *values in batch:
                identity: Identity = (name, table.filename, physical) if table.kind == "parquet" else (name, physical)
                rows.append(Base(identity, dict(zip(cols, values, strict=True))))
                rows[-1].business = {k: rows[-1].values[k.lower()] for k in business}
    return result


OPS = {"=": operator.eq, "!=": operator.ne, "<>": operator.ne, ">": operator.gt,
       "<": operator.lt, ">=": operator.ge, "<=": operator.le}


class Test(NamedTuple):
    condition: Predicate
    op: str
    literal: Any

    def evaluate(self, value: Any) -> bool | None:
        if self.op == "is":
            return value is None if self.literal == "null" else value is not None
        return None if value is None else OPS[self.op](value, self.literal)


def predicate(q: Query, p: Predicate) -> Test:
    op, raw = p.test.split(" ", 1)
    dtype = p.column.type
    if op == "is" or dtype == "BOOLEAN":
        return Test(p, op, raw if op == "is" else raw == "true")
    if not raw.startswith("'"):
        return Test(p, op, Decimal(raw.replace(" ", "")))
    value = raw[1:-1].replace("''", "'")
    if dtype == "VARCHAR":
        return Test(p, op, value)
    sql = f"SELECT {temporal('v')} FROM (SELECT ?::{dtype} v)"
    try:
        return Test(p, op, q.snap.db.execute(sql, [value]).fetchall()[0][0])
    except duckdb.ConnectionException:
        with connect() as db:
            return Test(p, op, db.execute(sql, [value]).fetchall()[0][0])


@dataclass
class Dimension:
    lookup: Lookup
    candidates: list[Base]
    tests: dict[Source, Test]
    partitions: dict[Any, list[Base]] = field(default_factory=dict)
    winners: dict[Any, tuple[Identity, ...]] = field(default_factory=dict)


def require(ok: bool) -> None:
    if not ok:
        raise ReplayError("CHECK_C")


def valid_identity(identity: object, relation: str, table: Table) -> bool:
    return (type(identity) is tuple
            and ((table.kind == "duckdb" and len(identity) == 2)
                 or (table.kind == "parquet" and len(identity) == 3
                     and type(identity[1]) is str and identity[1] == table.filename))
            and type(identity[0]) is str and identity[0] == relation
            and type(identity[-1]) is int and 0 <= identity[-1] < 2**63)


def dimension(q: Query, d: Lookup, roots: list["Row"], candidates: list[Base], budget: Budget | None) -> Dimension:
    """Without a budget, rebuild from source and verify recorded outcomes without mutating them."""
    name = q.names[d.key.alias]
    dim = Dimension(d, candidates, {s: predicate(q, p) for s, p in q.filters.get(name, {}).items()})
    needed = {r.value(d.fact_key) for r in roots} - {None}
    for base in candidates:
        key = base.values.get(d.key.name)
        if key not in needed:
            continue
        tests = iter(dim.tests.items())
        for span, test in tests:
            truth = test.evaluate(base.values[test.condition.column.name])
            if budget is None:
                require(span in base.filters and base.filters[span] is truth)
            elif span not in base.filters:
                if truth is not True:
                    budget.charge()
                base.filters[span] = truth
            if truth is not True:
                if budget is None:
                    require(all(s not in base.filters for s, _ in tests)
                            and (not d.qualify or d.qualify not in base.ranks))
                break
        else:
            dim.partitions.setdefault(key, []).append(base)
    if d.qualify:
        order = q.orders[name]
        for key, rows in dim.partitions.items():
            # Stable passes preserve physical order within each rank.
            for col, direction, nulls in reversed(order):
                desc = direction == "desc"
                high = (nulls == "last") != desc
                rows.sort(key=lambda b: ((b.values[col.name] is None) == high, b.values[col.name]), reverse=desc)
            previous = None
            for i, base in enumerate(rows, 1):
                values = tuple(base.values[c.name] for c, _, _ in order)
                if values != previous:
                    rank, previous = i, values
                if budget is None:
                    require(type(base.ranks.get(d.qualify)) is int and base.ranks[d.qualify] == rank)
                else:
                    base.ranks[d.qualify] = rank
            dim.winners[key] = tuple(b.identity for b in rows if b.ranks[d.qualify] == 1)
    return dim


RowID = tuple[int, Source, tuple[Identity | Source, ...]]


def valid_source(source: object) -> bool:
    return type(source) is Source and type(source.side) is str and type(source.kind) is str and all(type(x) is int and x >= 0 for x in source[2:])
def valid_row_id(key: object, tables: dict[str, Table]) -> bool:
    if type(key) is not tuple or len(key) != 3:
        return False
    fact, source, witnesses = key
    if type(fact) is not int or not valid_source(source) or type(witnesses) is not tuple:
        return False
    for witness in witnesses:
        if valid_source(witness):  # LEFT join null extension
            continue
        if type(witness) is not tuple or not witness or type(witness[0]) is not str:
            return False
        relation = witness[0]
        table = tables.get(relation)
        if table is None or not valid_identity(witness, relation, table):
            return False
    return True


class Row(NamedTuple):
    fact: int
    stage: Source
    bindings: dict[str, Base | Source]  # A LEFT join span denotes null extension.
    parent: RowID | None

    @property
    def id(self) -> RowID:
        return self.fact, self.stage, tuple(b.identity if isinstance(b, Base) else b for b in self.bindings.values())

    def value(self, col: Column) -> Any:
        base = self.bindings[col.alias]
        return base.values[col.name] if isinstance(base, Base) else None


@dataclass
class Stage:
    source: Source
    operation: Dimension | Test
    outcomes: dict[RowID, int | bool | None] = field(default_factory=dict)
    deaths: set[RowID] = field(default_factory=set)
    rows: list[Row] = field(default_factory=list)

    def matched(self, parent: Row, candidate: Base) -> bool | None:
        """Resolve a fact/candidate/occurrence without storing a Cartesian product."""
        op = self.operation
        if not isinstance(op, Dimension) or parent.id not in self.outcomes:
            return None
        key = parent.value(op.lookup.fact_key)
        if op.lookup.qualify:
            return candidate.identity in op.winners.get(key, ())
        return any(b.identity == candidate.identity for b in op.partitions.get(key, []))


class Terminal(NamedTuple):
    row: Row
    group: str | None
    operands: tuple[Any, ...]
    count_star: bool
    units: int | None


def project(q: Query, row: Row, scale: int) -> Terminal:
    args = tuple(row.value(c) for c in q.measure)
    units = None
    if q.family == "count":
        units = int(None not in args)
    elif None not in args:
        units = to_units(args[-1], scale) * (args[0] if len(args) == 2 else 1)
    return Terminal(row, row.value(q.group), args, not args, units)


class Origin(NamedTuple):
    expression: Source
    column: Column
    relation: str
    witness: Identity | Source
    value: Any


class Trace(NamedTuple):
    query: Query
    roots: list[Row]
    stages: list[Stage]
    terminal: list[Terminal]

    def origins(self, t: Terminal) -> list[Origin]:
        q, result = self.query, []
        for i, c in enumerate((q.group, *q.measure)):
            base, name = t.row.bindings[c.alias], q.names[c.alias]
            source = q.group_span if i == 0 else q.measure_span
            result.append(Origin(source, c, q.inputs.get(name, (name, []))[0],
                                 base.identity if isinstance(base, Base) else base, t.row.value(c)))
        return result

    @property
    def dropped(self) -> set[int]:
        return {r.fact for r in self.roots} - {t.row.fact for t in self.terminal}

    @property
    def stage_counts(self) -> list[int]:
        return [len(self.roots), *(len(s.rows) for s in self.stages)]


def replay(q: Query, lookups: list[Lookup], bases: dict[str, list[Base]], scale: int, budget: Budget) -> Trace:
    scan = next(s for s, (name, _) in q.scans.items() if name == q.fact)
    budget.charge(len(bases[q.fact]))
    roots = [Row(b.values[q.fact_key], scan, {q.base: b}, None) for b in bases[q.fact]]
    stages = [Stage(d.join, dimension(q, d, roots, bases[d.relation], budget)) for d in lookups]
    stages.extend(Stage(s, predicate(q, p)) for s, p in q.filters[""].items())
    inputs = roots
    for stage in stages:
        op = stage.operation
        for row in inputs:
            parent = row.id
            if isinstance(op, Test):
                truth = op.evaluate(row.value(op.condition.column))
                stage.outcomes[parent] = truth
                if truth:
                    budget.charge(2)  # child and parent edge
                    stage.rows.append(Row(row.fact, stage.source, row.bindings, parent))
                    continue
            else:
                d = op.lookup
                rows = op.partitions.get(row.value(d.fact_key), [])
                matches = rows[:1] if d.qualify else rows
                stage.outcomes[parent] = len(matches)
                if matches or d.kind == "left":
                    budget.charge(2 * max(1, len(matches)))
                    for witness in matches or (d.join,):
                        stage.rows.append(Row(row.fact, d.join, row.bindings | {d.key.alias: witness}, parent))
                    continue
            budget.charge()
            stage.deaths.add(parent)
        inputs = stage.rows
    budget.charge(len(inputs))
    return Trace(q, roots, stages, [project(q, r, scale) for r in inputs])


def check_b(trace: Trace, expected: dict[tuple[int, str | None], State], changed: frozenset[int]) -> None:
    actual: dict[tuple[int, str | None], State] = {}
    for t in trace.terminal:
        key = t.row.fact, t.group
        _, mult, nonnull, value = actual.get(key, ABSENT)
        if trace.query.family == "count":
            nonnull += int(t.units == 1)
            value = nonnull
        elif t.units is not None:
            nonnull += 1
            value = (value or 0) + t.units
        actual[key] = State(True, mult + 1, nonnull, value)
    if actual != {k: v for k, v in expected.items() if k[0] in changed and v != ABSENT}:
        raise ReplayError("CHECK_B")


class QueryBinding(NamedTuple):
    snap: Snapshot
    meta: tuple[str, str, str, str, str, str]
    state: tuple[Any, ...]
def _freeze(x: object) -> Any:
    t = type(x)
    if t is str or (t is Source and valid_source(x)):
        return x
    if isinstance(x, (list, tuple)) and t in (Column, Predicate, Table, list, tuple):
        return t, tuple(_freeze(v) for v in x)
    if t is dict and isinstance(x, dict):
        return dict, tuple((_freeze(k), _freeze(v)) for k, v in x.items())
    raise ReplayError("CHECK_C")
def _valid_tables(tables: object) -> bool:
    return type(tables) is dict and isinstance(tables, dict) and all(
        type(n) is str and type(t) is Table and type(t.columns) is dict and type(t.kind) is str and t.kind in ("duckdb", "parquet")
        and type(t.sql) is str and t.sql == f'"{("temp" if t.kind == "parquet" else "snap")}".main."{n}"' and type(t.identity) is str
        and t.identity == ("file_row_number" if t.kind == "parquet" else "rowid") and type(t.filename) is str and (not t.filename if t.kind == "duckdb" else bool(t.filename))
        and all(type(c) is str and type(dt) is str for c, dt in t.columns.items()) for n, t in tables.items())
def bind_query(q: object) -> QueryBinding:
    if type(q) is not Query:
        raise ReplayError("CHECK_C")
    try:
        snap, meta = q.snap, (q.sql, q.side, q.fact, q.fact_key, q.by, q.measure_name)
        require(type(snap) is Snapshot and _valid_tables(snap.tables) and type(q.sql) is str and type(q.side) is str and q.side in ("old", "new")
                and all(type(x) is str and re.fullmatch(NAME, x) is not None for x in meta[2:]) and q.fact in snap.tables and q.fact_key in snap.tables[q.fact].columns)
        return QueryBinding(snap, meta, tuple(_freeze(v) for v in (snap.tables, q.base, q.family, q.group, q.group_span, q.measure, q.measure_span, q.sources, q.scans, q.names, q.inputs, q.filters, q.qualifies, q.joins, q.orders, q.predicates)))
    except (AttributeError, RecursionError) as error:
        raise ReplayError("CHECK_C") from error
def resolve_query(query: object, snap: Snapshot | None = None) -> Query:
    b = query if type(query) is QueryBinding else bind_query(query)
    require(type(b.snap) is Snapshot and (snap is None or b.snap is snap) and _valid_tables(b.snap.tables) and type(b.state) is tuple and bool(b.state)
            and _same_value(_freeze(b.snap.tables), b.state[0]) and type(b.meta) is tuple and len(b.meta) == 6 and type(b.meta[0]) is str
            and type(b.meta[1]) is str and b.meta[1] in ("old", "new") and all(type(x) is str and re.fullmatch(NAME, x) is not None for x in b.meta[2:]))
    try:
        fresh = Query(b.meta[0], b.meta[1], b.snap, Namespace(fact=f"{b.meta[2]}.{b.meta[3]}", by=b.meta[4], measure=b.meta[5]))
    except (ValueError, duckdb.Error) as error:
        raise ReplayError("CHECK_C") from error
    require(_same_value(bind_query(fresh), b))
    return fresh
def query_lookups(q: Query) -> list[Lookup]:
    return [Lookup(join, kind, fk, key, q.inputs.get(n := q.names[key.alias], (n, []))[0], "", q.qualifies.get(n)) for join, (kind, fk, key) in q.joins.items()]
def _same_value(actual: object, expected: object) -> bool:
    if type(actual) is not type(expected):
        return False
    if isinstance(actual, tuple) and isinstance(expected, tuple):
        return len(actual) == len(expected) and all(_same_value(a, b) for a, b in zip(actual, expected, strict=True))
    if isinstance(actual, dict) and isinstance(expected, dict):
        return len(actual) == len(expected) and {(type(k), k) for k in actual} == {(type(k), k) for k in expected} and all(_same_value(actual[k], expected[k]) for k in expected)
    return actual.as_tuple() == expected.as_tuple() if isinstance(actual, Decimal) and isinstance(expected, Decimal) else bool(actual == expected)
def _same_row(actual: object, expected: Row) -> bool:
    return (type(actual) is Row and _same_value((actual.fact, actual.stage, actual.parent), (expected.fact, expected.stage, expected.parent))
            and type(actual.bindings) is dict and _same_value(tuple(actual.bindings), tuple(expected.bindings))
            and all(v is ev if isinstance(ev, Base) else _same_value(v, ev) for v, ev in zip(actual.bindings.values(), expected.bindings.values(), strict=True)))
def _verify_snapshot_rows(q: Query, name: str, where_sql: str, params: list[Any], expected: list[Base], prefix: str = "") -> None:
    cap, table = len(expected), q.snap.tables[name]
    cols, business = _projection(q, name, table)
    cur, matched = q.snap.db.execute(f'{prefix} SELECT {table.identity}, {", ".join(cols.values())} FROM {table.sql} {where_sql} ORDER BY 1 LIMIT {min(cap + 1, 2**63 - 1)}', params), 0
    while batch := cur.fetchmany(min(2048, cap + 1 - matched)):
        require(matched + len(batch) <= cap)
        for physical, *values in batch:
            identity: Identity = (name, table.filename, physical) if table.kind == "parquet" else (name, physical)
            vals, base = dict(zip(cols, values, strict=True)), expected[matched]
            require(type(base) is Base and _same_value(base.identity, identity) and _same_value(base.values, vals) and _same_value(base.business, {k: vals[k.lower()] for k in business}))
            matched += 1
        del batch
    require(matched == cap)
def _verify_candidates(q: Query, d: Lookup, roots: list[Row], candidates: list[Base], ids: list[str], lookups: Sequence[Lookup] | None) -> None:
    fact, table = q.snap.tables[q.fact], q.snap.tables[d.relation]
    require(all(type(b) is Base and valid_identity(b.identity, d.relation, table) and type(b.values) is dict and type(b.business) is dict
                and type(b.filters) is dict and all(valid_source(s) and (v is None or type(v) is bool) for s, v in b.filters.items())
                and type(b.ranks) is dict and all(valid_source(s) and type(v) is int and v >= 1 for s, v in b.ranks.items()) for b in candidates)
            and all(a.identity[-1] < b.identity[-1] for a, b in pairwise(candidates)))
    if not ids:
        require(not candidates)
        return
    needed, parts = {(type(v), v) for r in roots if (v := r.value(d.fact_key)) is not None}, (list[Base](), list[Base]())
    try:
        for b in candidates:
            parts[(val := b.values.get(d.key.name)) is None or (type(val), val) not in needed].append(b)
    except TypeError as error:
        raise ReplayError("CHECK_C") from error
    cte = f'WITH changed AS (SELECT {{}} FROM {fact.sql} WHERE "{q.fact_key}" IN (SELECT unnest(?::HUGEINT[])))'
    _verify_snapshot_rows(q, d.relation, f'WHERE "{d.key.name}" IN (SELECT "{d.fact_key.name}" FROM changed)', [ids], parts[0], cte.format(f'"{d.fact_key.name}"'))
    if lookups is not None:
        rel = [i for i in lookups if i.relation == d.relation]
        tests = sorted({f'"{i.key.name}" IN (SELECT "{i.fact_key.name}" FROM changed)' for i in rel})
        require(any(i.fact_key.name == d.fact_key.name and i.key.name == d.key.name for i in rel) and (len(tests) > 1 or not parts[1]))
        if len(tests) > 1:
            _verify_snapshot_rows(q, d.relation, f'WHERE {" OR ".join(tests)}', [ids], candidates, cte.format(", ".join(sorted({f'"{i.fact_key.name}"' for i in rel}))))
    elif parts[1]:
        _verify_snapshot_rows(q, d.relation, f"WHERE {table.identity} IN (SELECT unnest(?::BIGINT[]))", [[b.identity[-1] for b in parts[1]]], parts[1])
def check_c(trace: Trace, changed: frozenset[int], scale: int, lookups: Sequence[Lookup] | None = None,
            limit: int | None = None, snap: Snapshot | None = None, query: Query | QueryBinding | None = None) -> None:
    try:
        _check_c(trace, changed, scale, lookups, limit, snap, query)
    except (duckdb.Error, ArithmeticError) as error:
        raise ReplayError("CHECK_C") from error
def _check_c(trace: Trace, changed: frozenset[int], scale: int, lookups: Sequence[Lookup] | None,
             limit: int | None, snap: Snapshot | None, query: Query | QueryBinding | None) -> None:
    require(type(trace) is Trace and all(type(fid) is int for fid in changed) and (limit is None or (type(limit) is int and limit >= 0 and len(changed) <= limit)))
    q, inputs, stages, terminal = trace
    actual = bind_query(q)
    expected = actual if query is None else (query if type(query) is QueryBinding else bind_query(query))
    q = resolve_query(expected, snap)
    require(actual.snap is q.snap and _same_value(actual, expected) and type(inputs) is list and type(stages) is list and type(terminal) is list
            and all(type(s) is Stage for s in stages) and _same_value(tuple(s.source for s in stages), (*q.joins, *q.filters[""])))
    tables, fact = q.snap.tables, q.snap.tables[q.fact]
    require(lookups is None or all(isinstance(i, Lookup) and i.relation in tables and isinstance(i.key, Column) and re.fullmatch(NAME, i.key.name) is not None and i.key.name in tables[i.relation].columns and isinstance(i.fact_key, Column) and re.fullmatch(NAME, i.fact_key.name) is not None and i.fact_key.name in fact.columns for i in lookups))
    require((scan := next((s for s, pair in q.scans.items() if pair == (q.fact, q.base)), None)) is not None)
    root_bases: list[Base] = []
    for r in inputs:
        require(type(r) is Row and _same_value(r.stage, scan) and type(r.bindings) is dict and _same_value(tuple(r.bindings), (q.base,)))
        if type(base := r.bindings[q.base]) is not Base:
            raise ReplayError("CHECK_C")
        require(valid_identity(base.identity, q.fact, fact) and type(base.values) is dict and type(base.business) is dict and type(base.filters) is dict and not base.filters and type(base.ranks) is dict and not base.ranks and type(r.fact) is int and type(base.values.get(q.fact_key)) is int and base.values[q.fact_key] == r.fact and r.parent is None)
        root_bases.append(base)
    require(len({r.id[2] for r in inputs}) == len(inputs) == len(changed) and {r.fact for r in inputs} == changed)
    ids, seen_rows = [str(i) for i in sorted(changed)], {q.fact: len(changed)}
    if ids:
        root_bases.sort(key=lambda b: b.identity[-1])
        _verify_snapshot_rows(q, q.fact, f'WHERE "{q.fact_key}" IN (SELECT unnest(?::HUGEINT[]))', [ids], root_bases)
    for stage in stages:
        if isinstance(op := stage.operation, Dimension):
            d = op.lookup
            require(type(d) is Lookup and _same_value(d.join, stage.source) and _same_value((d.kind, d.fact_key, d.key), q.joins.get(d.join)))
            name = q.names[d.key.alias]
            relation, _ = q.inputs.get(name, (name, []))
            require(_same_value(d.qualify, q.qualifies.get(name)) and _same_value(d.relation, relation) and type(op) is Dimension and type(op.candidates) is list)
            seen_rows[relation] = max(seen_rows.get(relation, 0), len(op.candidates))
            require(limit is None or sum(seen_rows.values()) <= limit)
            _verify_candidates(q, d, trace.roots, op.candidates, ids, lookups)
            rebuilt = dimension(q, d, trace.roots, op.candidates, None)
            require(type(op.tests) is dict and _same_value(tuple(op.tests.items()), tuple(rebuilt.tests.items())) and _same_value(op.winners, rebuilt.winners)
                    and type(op.partitions) is dict and {(type(k), k) for k in op.partitions} == {(type(k), k) for k in rebuilt.partitions}
                    and all(type(rec := op.partitions[k]) is list and len(rec) == len(rows) and all(a is b for a, b in zip(rec, rows, strict=True)) for k, rows in rebuilt.partitions.items()))
        else:
            require(stage.source in q.filters[""] and _same_value(op, predicate(q, q.filters[""][stage.source])))
        # Inspect the recorded keys before lookups or equality can equate False or 0.0 with 0.
        require(type(stage.outcomes) is dict and all(valid_row_id(key, tables) for key in stage.outcomes))
        require(type(stage.deaths) is set and type(stage.rows) is list and all(valid_row_id(key, tables) for key in stage.deaths))
        children, dead = iter(stage.rows), set()
        require(len(stage.outcomes) == len(inputs))
        for row in inputs:
            require((parent := row.id) in stage.outcomes)
            observed = stage.outcomes[parent]
            if isinstance(op, Test):
                require(observed is op.evaluate(row.value(op.condition.column)))
                count = int(bool(observed))
            else:
                partition = op.partitions.get(row.value(d.fact_key), [])
                n = int(bool(partition)) if d.qualify else len(partition)
                require(type(observed) is int and observed == n)
                count = max(int(d.kind == "left"), n)
            if not count:
                dead.add(parent)
            for i in range(count):
                bindings = (row.bindings | {d.key.alias: partition[i] if partition else d.join}
                            if isinstance(op, Dimension) else row.bindings)
                child, expected_row = next(children, None), Row(row.fact, stage.source, bindings, parent)
                require(child is not None and _same_row(child, expected_row) and valid_row_id(child.parent, tables) and valid_row_id(child.id, tables))
        require(next(children, None) is None and stage.deaths == dead)
        require(len({r.id for r in stage.rows}) == len(stage.rows))
        inputs = stage.rows
    require(len(terminal) == len(inputs) and all(type(t) is Terminal and _same_row(t.row, r)
            and valid_row_id(t.row.id, tables) and (t.row.parent is None or valid_row_id(t.row.parent, tables))
            and _same_value(t[1:], project(q, r, scale)[1:]) for r, t in zip(inputs, terminal)))


class Evidence(NamedTuple):
    bases: dict[str, list[Base]]
    old: Trace
    new: Trace
    retained: int


def run_phase2(old: Query, left: list[Lookup], new: Query, right: list[Lookup],
               summary: Phase1Summary, limit: int = 5_000_000) -> Evidence:
    old_b, new_b = bind_query(old), bind_query(new)
    require(old_b.snap is new_b.snap and old_b.meta[1:4] == ("old", new_b.meta[2], new_b.meta[3]) and new_b.meta[1] == "new")
    budget, changed, lookups, trusted = Budget(limit), summary.changed_facts, left + right, query_lookups(resolve_query(old_b)) + query_lookups(resolve_query(new_b))
    try:
        bases = retrieve(old, lookups, changed, budget)
        traces = []
        for q, b, dims, states in ((old, old_b, left, summary.old_contributions), (new, new_b, right, summary.new_contributions)):
            trace = replay(q, dims, bases, summary.scale, budget)
            check_b(trace, states, changed)
            check_c(trace, changed, summary.scale, lookups=trusted, limit=limit, snap=old_b.snap, query=b)
            traces.append(trace)
        return Evidence(bases, traces[0], traces[1], budget.retained)
    except (duckdb.Error, ArithmeticError) as error:
        raise ReplayError("REPLAY_EXECUTION") from error

"""Reconstruct changed facts from physical rows, independently of the SQL rewrite."""
import operator
import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, NamedTuple

import duckdb

from .frontend import DECIMAL, INTEGER, Column, Predicate, Query, Source
from .phase1 import ABSENT, Phase1Summary, State, to_units
from .preflight import Identity, Lookup
from .snapshot import NAME, Table, connect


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
        cols = {}
        for col, dtype in table.columns.items():
            if not re.fullmatch(NAME, col):
                continue
            if dtype in INTEGER or dtype in ("VARCHAR", "BOOLEAN") or re.fullmatch(DECIMAL, dtype):
                cols[col] = f'"{col}"'
            elif re.fullmatch(r"DATE|TIMESTAMP(_[MN]?S| WITH TIME ZONE)?", dtype):
                cols[col] = temporal(f'"{col}"')
        business = [k for k, in q.snap.db.execute("SELECT unnest(constraint_column_names) FROM duckdb_constraints() "
                    "WHERE database_name='snap' AND schema_name='main' AND constraint_type='PRIMARY KEY' AND lower(table_name)=?", [name]).fetchall()]
        for key in business:
            cols.setdefault(key.lower(), '"' + key.replace('"', '""') + ('"' if table.columns[key.lower()] in INTEGER else '"::VARCHAR'))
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
            and type(identity[-1]) is int and identity[-1] >= 0)


def dimension(q: Query, d: Lookup, roots: list["Row"], candidates: list[Base], budget: Budget | None) -> Dimension:
    """Without a budget, rebuild from source and verify recorded outcomes without mutating them."""
    name = q.names[d.key.alias]
    dim = Dimension(d, candidates, {s: predicate(q, p) for s, p in q.filters.get(name, {}).items()})
    needed = {r.value(d.fact_key) for r in roots} - {None}
    for base in candidates:
        key = base.values.get(d.key.name)
        if key not in needed:
            continue
        for span, test in dim.tests.items():
            truth = test.evaluate(base.values[test.condition.column.name])
            if budget is None:
                require(span in base.filters and base.filters[span] is truth)
            elif span not in base.filters:
                if truth is not True:
                    budget.charge()
                base.filters[span] = truth
            if truth is not True:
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
                    require(base.ranks.get(d.qualify) == rank)
                else:
                    base.ranks[d.qualify] = rank
            dim.winners[key] = tuple(b.identity for b in rows if b.ranks[d.qualify] == 1)
    return dim


RowID = tuple[int, Source, tuple[Identity | Source, ...]]


def valid_row_id(key: object, tables: dict[str, Table]) -> bool:
    if type(key) is not tuple or len(key) != 3:
        return False
    fact, source, witnesses = key
    if type(fact) is not int or type(source) is not Source or type(witnesses) is not tuple:
        return False
    for witness in witnesses:
        if type(witness) is Source:  # LEFT join null extension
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


def check_c(trace: Trace, changed: frozenset[int], scale: int) -> None:
    q, inputs, stages, terminal = trace
    require([s.source for s in stages] == [*q.joins, *q.filters[""]])
    tables = q.snap.tables
    fact = tables[q.fact]
    for r in inputs:
        require(q.scans.get(r.stage) == (q.fact, q.base) and r.bindings.keys() == {q.base})
        base = r.bindings[q.base]
        require(isinstance(base, Base) and valid_identity(base.identity, q.fact, fact)
                and base.values[q.fact_key] == r.fact and type(r.fact) is int and r.parent is None)
    require(len({r.id[2] for r in inputs}) == len(inputs) == len(changed))
    require({r.fact for r in inputs} == changed)
    for stage in stages:
        if isinstance(op := stage.operation, Dimension):
            d = op.lookup
            require(d.join == stage.source and q.joins.get(d.join) == (d.kind, d.fact_key, d.key))
            name = q.names[d.key.alias]
            relation, _ = q.inputs.get(name, (name, []))
            require(d.qualify == q.qualifies.get(name) and d.relation == relation)
            table = tables[relation]
            require(all(valid_identity(b.identity, relation, table) for b in op.candidates))
            require(all(valid_identity(b.identity, relation, table)
                        for rows in op.partitions.values() for b in rows))
            require(all(valid_identity(w, relation, table) for winners in op.winners.values() for w in winners))
            require(op == dimension(q, d, trace.roots, op.candidates, None))
            require(len({b.identity for b in op.candidates}) == len(op.candidates))
        else:
            require(stage.source in q.filters[""] and op == predicate(q, q.filters[""][stage.source]))
        # Inspect the recorded keys before lookups or equality can equate False or 0.0 with 0.
        require(all(valid_row_id(key, tables) for key in stage.outcomes))
        require(all(valid_row_id(key, tables) for key in stage.deaths))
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
                child, expected = next(children, None), Row(row.fact, stage.source, bindings, parent)
                require(child is not None and valid_row_id(child.parent, tables)
                        and valid_row_id(child.id, tables) and child == expected and child.id == expected.id)
        require(next(children, None) is None and stage.deaths == dead)
        require(len({r.id for r in stage.rows}) == len(stage.rows))
        inputs = stage.rows
    require(len(terminal) == len(inputs))
    require(all(valid_row_id(t.row.id, tables) and (t.row.parent is None or valid_row_id(t.row.parent, tables))
                and t.row.id == r.id and t == project(q, r, scale) for r, t in zip(inputs, terminal)))


class Evidence(NamedTuple):
    bases: dict[str, list[Base]]
    old: Trace
    new: Trace
    retained: int


def run_phase2(old: Query, left: list[Lookup], new: Query, right: list[Lookup],
               summary: Phase1Summary, limit: int = 5_000_000) -> Evidence:
    budget, changed = Budget(limit), summary.changed_facts
    try:
        bases = retrieve(old, left + right, changed, budget)
        traces = []
        for q, dims, states in ((old, left, summary.old_contributions), (new, right, summary.new_contributions)):
            trace = replay(q, dims, bases, summary.scale, budget)
            check_b(trace, states, changed)
            check_c(trace, changed, summary.scale)
            traces.append(trace)
        return Evidence(bases, traces[0], traces[1], budget.retained)
    except (duckdb.Error, ArithmeticError) as error:
        raise ReplayError("REPLAY_EXECUTION") from error

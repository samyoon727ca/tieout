"""Dimension cardinality and winner-independent dedupe audit."""
import re
from typing import NamedTuple

from .frontend import DECIMAL, Column, Predicate, Query, Source
from .snapshot import Fence


class Lookup(NamedTuple):
    join: Source
    kind: str
    fact_key: Column
    key: Column
    relation: str
    sql: str
    qualify: Source | None


Identity = tuple[str, int] | tuple[str, str, int]


class Tie(NamedTuple):
    qualify: Source
    join: Source
    partition: str | None
    members: tuple[Identity, ...]
    harmful: bool
    affected: int
    exposure: str | None

    @property
    def label(self) -> Identity | None:
        return None if self.harmful else self.members[0]

    def diagnostic(self) -> str:
        def span(s: Source) -> str:
            return f"{s.kind} {s.side}:{s.line}:{s.column}-{s.end_line}:{s.end_column}"

        kind = "Harmless winner class"
        if self.harmful:
            kind = "Active harmful tie" if self.affected else "Warning: latent harmful tie"
        key = "NULL" if self.partition is None else repr(self.partition)
        line = (f"{kind} {span(self.qualify)} {span(self.join)} partition={key} "
                f"members={list(self.members)}")
        if self.label is not None:
            return f"{line} label={self.label}"
        line += f" affected facts={self.affected}"
        if self.exposure is not None:
            line += f" exposed base value={self.exposure}"
        return line


def ref(col: Column) -> str:
    return f'"{col.alias}"."{col.name}"'


def where(predicates: list[Predicate], qualified: bool = True) -> str:
    parts = []
    for col, test in predicates:
        name = ref(col) if qualified else f'"{col.name}"'
        parts.append(f"{name} {test}")
    return " WHERE " + " AND ".join(parts) if parts else ""


def prepare(query: Query) -> list[Lookup]:
    """Keep physical columns and identity under each occurrence's root alias."""
    lookups = []
    dim_measure = any(c.alias != query.base for c in query.measure)
    for join, (kind, fact_key, key) in query.joins.items():
        name = query.names[key.alias]
        relation, filters = query.inputs.get(name, (name, []))
        table = query.snap.tables[relation]
        identity = "" if table.filename else ", rowid"
        sql = f'(SELECT *{identity} FROM {table.sql}{where(filters, False)}) AS "{key.alias}"'
        lookup = Lookup(join, kind, fact_key, key, relation, sql, query.qualifies.get(name))
        lookups.append(lookup)
        if lookup.qualify or not dim_measure:
            continue
        # Root predicates on this dimension restrict eligible matches. Do not
        # push them below a LEFT join when computing fact survival.
        tests = [p for p in query.predicates if p.column.alias == key.alias]
        tests.append(Predicate(key, "IS NOT NULL"))
        check = (f"SELECT 1 FROM {sql}{where(tests)} GROUP BY {ref(key)} "
                 "HAVING count(*) > 1 LIMIT 1")
        if query.snap.db.execute(check).fetchall():
            raise Fence(f"{join.side}:{join.line}:{join.column} MANY_VALUED_LOOKUP")
    return lookups


def eligible(query: Query, lookups: list[Lookup], target: Lookup, amount: Column | None) -> str:
    fact = query.snap.tables[query.fact]
    value = ref(amount) if amount else "NULL"
    sql = (f'SELECT DISTINCT "{query.base}".{fact.identity} AS fid, '
           f'{ref(target.fact_key)} AS k, {value} AS amount FROM {fact.sql} AS "{query.base}"')
    for other in lookups:
        # The final equality to the audited partition supplies its own match.
        if other == target or (other.qualify and other.kind == "left"):
            continue
        kind = "SEMI" if other.qualify else other.kind
        sql += f" {kind} JOIN {other.sql} ON {ref(other.fact_key)} = {ref(other.key)}"
    return sql + where(query.predicates)


def audit(query: Query, lookups: list[Lookup]) -> list[Tie]:
    amount = None
    if query.family == "sum" and len(query.measure) == 1 and query.measure[0].alias == query.base:
        amount = query.measure[0]
    decimal = re.fullmatch(DECIMAL, amount.type) if amount else None
    scale = int(decimal[2]) if decimal else 0
    # Strip sign and decimal point before summing arbitrary-precision units.
    # Even ABS(minimum HUGEINT) and a sum beyond DECIMAL(38,s) must work.
    exposure = "sum(replace(ltrim(amount::VARCHAR, '-'), '.', '')::BIGNUM)" if amount else "NULL"

    ties = []
    for lookup in sorted(lookups, key=lambda d: (d.qualify or d.join).start):
        if not lookup.qualify:
            continue
        alias = lookup.key.alias
        table = query.snap.tables[lookup.relation]
        ordering = ", ".join(f"{ref(c._replace(alias=alias))} {direction} NULLS {nulls}"
                             for c, direction, nulls in query.orders[query.names[alias]])
        consumed = [lookup.key, query.group, *query.measure]
        values = ", ".join(ref(c) for c in consumed if c.alias == alias)
        # DISTINCT on a non-NULL row compares its fields NULL-safely. Group
        # winners separately so fan-out cannot duplicate competing identities.
        sql = f"""
            WITH winners AS (
                SELECT {ref(lookup.key)} AS k, "{alias}".{table.identity} AS physical,
                       row({values}) AS consumed
                FROM {lookup.sql}
                QUALIFY rank() OVER (PARTITION BY {ref(lookup.key)} ORDER BY {ordering}) = 1
            ), classes AS (
                SELECT k, list(physical ORDER BY physical) AS members,
                       count(DISTINCT consumed) > 1 AS harmful
                FROM winners GROUP BY k HAVING count(*) > 1
            ), eligible AS ({eligible(query, lookups, lookup, amount)}),
            affected AS (
                SELECT k, count(*) AS facts, {exposure} AS units
                FROM eligible SEMI JOIN classes USING (k) GROUP BY k
            )
            SELECT c.k::VARCHAR, members, harmful, coalesce(facts, 0), units
            FROM classes c LEFT JOIN affected a ON c.k = a.k ORDER BY c.k NULLS LAST
        """
        for key, ids, harmful, count, units in query.snap.db.execute(sql).fetchall():
            members: tuple[Identity, ...] = tuple(
                (lookup.relation, table.filename, i) if table.filename else (lookup.relation, i)
                for i in ids
            )
            exposed = None
            if harmful and amount:
                digits = str(units or 0).zfill(scale + 1)
                exposed = f"{digits[:-scale]}.{digits[-scale:]}" if scale else digits
            ties.append(Tie(lookup.qualify, lookup.join, key, members, harmful, count, exposed))
    return ties

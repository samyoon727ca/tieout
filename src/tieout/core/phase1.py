"""Phase 1 execution, contribution emitter, check A, and exact movement ledger."""
import re
from collections import defaultdict
from collections.abc import Mapping
from decimal import Decimal
from typing import NamedTuple

import duckdb

from .frontend import DECIMAL, INTEGER, Query
from .preflight import Lookup, ref, where


class Phase1Error(ValueError):
    """Execution, exactness, check A, or cross-side consistency failure (exit 4)."""


class State(NamedTuple):
    present: bool
    mult: int
    nonnull: int
    value: int | None


ABSENT = State(False, 0, 0, None)


class SideResult(NamedTuple):
    outputs: dict[str | None, int | None]
    contributions: dict[tuple[int, str | None], State]


class GroupOutput(NamedTuple):
    present: bool
    units: int | None


class GroupTransition(NamedTuple):
    group: str | None
    old: GroupOutput
    new: GroupOutput


class Phase1Summary(NamedTuple):
    scale: int
    outputs_equal: bool
    identical: bool
    old_outputs: dict[str | None, int | None]
    new_outputs: dict[str | None, int | None]
    old_contributions: dict[tuple[int, str | None], State]
    new_contributions: dict[tuple[int, str | None], State]
    changed_facts: frozenset[int]
    structural_only_facts: frozenset[int]
    fact_gross: dict[int, int]
    group_deltas: dict[str | None, int]
    net: int
    gross: int

    @property
    def group_transitions(self) -> list[GroupTransition]:
        old, new = self.old_outputs, self.new_outputs
        return [
            GroupTransition(g, GroupOutput(g in old, old.get(g)), GroupOutput(g in new, new.get(g)))
            for g in sorted(old.keys() | new.keys(), key=group_key)
        ]


def group_key(group: str | None) -> tuple[bool, str]:
    return group is None, "" if group is None else group


def fmt_group(group: str | None) -> str:
    return "NULL" if group is None else repr(group)


def exact_type(dtype: str) -> tuple[int | None, int]:
    if dtype in INTEGER:
        return None, 0
    if match := re.fullmatch(DECIMAL, dtype):
        precision, scale = int(match[1]), int(match[2])
        if 1 <= precision <= 38 and 0 <= scale <= precision:
            return precision, scale
        raise Phase1Error("SCALE")
    raise Phase1Error("PROMOTION")


def measure_type(query: Query) -> str:
    if query.family == "count":
        return "BIGINT"
    if query.family == "sum" and query.measure:
        return query.measure[-1].type
    raise Phase1Error("PROMOTION")


def common_scale(old_family: str, old_type: str, new_family: str, new_type: str) -> int:
    if old_family != new_family or old_family not in ("sum", "count"):
        raise Phase1Error("PROMOTION")
    old_scale, new_scale = exact_type(old_type)[1], exact_type(new_type)[1]
    if old_family == "count":
        if old_scale or new_scale:
            raise Phase1Error("SCALE")
        return 0
    return max(old_scale, new_scale)


def to_units(value: object, scale: int) -> int:
    if type(scale) is not int or not (0 <= scale <= 38):
        raise Phase1Error("SCALE")
    if type(value) is int:
        return value * int(10**scale)
    if isinstance(value, Decimal):
        sign, digits, exp = value.as_tuple()
        if type(exp) is not int:
            raise Phase1Error("PROMOTION")
        if (shift := exp + scale) < 0:
            raise Phase1Error("ROUNDING")
        raw = int("".join(map(str, digits))) if digits else 0
        return (-raw if sign else raw) * int(10**shift)
    raise Phase1Error("PROMOTION")


def format_amount(units: int, scale: int, unit: str = "", signed: bool = False) -> str:
    sign = "-" if units < 0 else ("+" if signed and units > 0 else "")
    magnitude = abs(units)
    if scale == 0:
        return f"{sign}{unit}{magnitude:,}"
    whole, frac = divmod(magnitude, int(10**scale))
    return f"{sign}{unit}{whole:,}.{frac:0{scale}d}"


def _lookup_sql(query: Query, lookup: Lookup) -> str:
    if not lookup.qualify:
        return lookup.sql
    alias, table = lookup.key.alias, query.snap.tables[lookup.relation]
    _, filters = query.inputs[query.names[alias]]
    ordering = ", ".join(f'"{c.name}" {d} NULLS {n}' for c, d, n in query.orders[query.names[alias]])
    return (f'(SELECT * FROM {table.sql}{where(filters, False)} '
            f'QUALIFY row_number() OVER (PARTITION BY "{lookup.key.name}" ORDER BY {ordering}) = 1) AS "{alias}"')


def contribution_sql(query: Query, lookups: list[Lookup]) -> str:
    """Emit a fact-extended aggregate query independently from the resolved Query."""
    fact, fact_key, group = query.snap.tables[query.fact], f'"{query.base}"."{query.fact_key}"', ref(query.group)
    if query.family == "count":
        nonnull = value = "count(*)" if not query.measure else f"count({ref(query.measure[0])})"
    else:
        arg = ref(query.measure[0]) if len(query.measure) == 1 else f"{ref(query.measure[0])} * {ref(query.measure[1])}"
        nonnull, value = f"count({arg})", f"sum({arg})"
    sql = f'SELECT {fact_key}, {group}, count(*), {nonnull}, {value} FROM {fact.sql} AS "{query.base}"'
    for lookup in lookups:
        sql += f" {lookup.kind.upper()} JOIN {_lookup_sql(query, lookup)} ON {ref(lookup.fact_key)} = {ref(lookup.key)}"
    return f"{sql}{where(query.predicates)} GROUP BY {fact_key}, {group}"


def _query(db: duckdb.DuckDBPyConnection, sql: str) -> tuple[list[str], list[tuple[object, ...]]]:
    try:
        cur = db.execute(sql)
        types = [str(col[1]) for col in (cur.description or ())]
        rows: list[tuple[object, ...]] = []
        while batch := cur.fetchmany(4096):
            rows.extend(batch)
        return types, rows
    except duckdb.OutOfRangeException as error:
        raise Phase1Error("OVERFLOW") from error
    except duckdb.Error as error:
        raise Phase1Error("PHASE1_EXECUTION") from error


def _parse_value(raw: object, family: str, scale: int, precision: int | None, native_scale: int) -> int | None:
    if raw is None:
        if family == "count":
            raise Phase1Error("CHECK_A")
        return None
    native = to_units(raw, native_scale)
    if precision is not None and abs(native) >= int(10**precision):
        raise Phase1Error("OVERFLOW")
    units = native * int(10 ** (scale - native_scale))
    if family == "count" and units < 0:
        raise Phase1Error("CHECK_A")
    return units


def _check_scale(dtype: str, family: str, scale: int) -> tuple[int | None, int]:
    precision, native_scale = exact_type(dtype)
    if type(scale) is not int or not (0 <= scale <= 38) or (family == "count" and native_scale != 0) or native_scale > scale:
        raise Phase1Error("SCALE")
    return precision, native_scale


def read_outputs(
    db: duckdb.DuckDBPyConnection, sql: str, family: str, scale: int, group_index: int = 0, measure_index: int = 1,
) -> dict[str | None, int | None]:
    types, rows = _query(db, sql)
    if len(types) != 2:
        raise Phase1Error("CHECK_A")
    if types[group_index] != "VARCHAR":
        raise Phase1Error("PROMOTION")
    precision, native_scale = _check_scale(types[measure_index], family, scale)
    outputs: dict[str | None, int | None] = {}
    for row in rows:
        group = row[group_index]
        if group is not None and not isinstance(group, str):
            raise Phase1Error("CHECK_A")
        if group in outputs:
            raise Phase1Error("DUPLICATE_OUTPUT_KEY")
        outputs[group] = _parse_value(row[measure_index], family, scale, precision, native_scale)
    return outputs


def execute_contributions(
    db: duckdb.DuckDBPyConnection, sql: str, family: str, scale: int,
) -> dict[tuple[int, str | None], State]:
    types, rows = _query(db, sql)
    if len(types) != 5:
        raise Phase1Error("CHECK_A")
    if types[0] not in INTEGER or types[1] != "VARCHAR" or types[2] not in INTEGER or types[3] not in INTEGER:
        raise Phase1Error("PROMOTION")
    precision, native_scale = _check_scale(types[4], family, scale)
    contributions: dict[tuple[int, str | None], State] = {}
    for fact_id, group, mult, nonnull, raw in rows:
        if type(fact_id) is not int:
            raise Phase1Error("NULL_FACT_ID")
        if (group is not None and not isinstance(group, str)) or type(mult) is not int or type(nonnull) is not int:
            raise Phase1Error("CHECK_A")
        if (key := (fact_id, group)) in contributions:
            raise Phase1Error("DUPLICATE_CONTRIBUTION_KEY")
        contributions[key] = State(True, mult, nonnull, _parse_value(raw, family, scale, precision, native_scale))
    return contributions


def reassemble(
    contributions: Mapping[tuple[int, str | None], State], family: str, count_star: bool = False,
) -> dict[str | None, int | None]:
    if family not in ("sum", "count"):
        raise Phase1Error("PROMOTION")
    totals: dict[str | None, int | None] = {}
    for (fact_id, group), state in contributions.items():
        if type(fact_id) is not int:
            raise Phase1Error("NULL_FACT_ID")
        if (group is not None and not isinstance(group, str)) or type(state.present) is not bool:
            raise Phase1Error("CHECK_A")
        if not state.present:
            if state != ABSENT:
                raise Phase1Error("CHECK_A")
            continue
        if type(state.mult) is not int or state.mult < 1 or type(state.nonnull) is not int or not (0 <= state.nonnull <= state.mult):
            raise Phase1Error("CHECK_A")
        if family == "count":
            if type(state.value) is not int or state.value != state.nonnull or (count_star and state.nonnull != state.mult):
                raise Phase1Error("CHECK_A")
            totals[group] = (totals.get(group) or 0) + state.value
        else:
            if (state.nonnull == 0) != (state.value is None) or (state.value is not None and type(state.value) is not int):
                raise Phase1Error("CHECK_A")
            if group not in totals:
                totals[group] = state.value
            elif state.value is not None:
                cur = totals[group]
                totals[group] = state.value if cur is None else cur + state.value
    return totals


def check_a(
    outputs: Mapping[str | None, int | None], contributions: Mapping[tuple[int, str | None], State],
    family: str, count_star: bool = False,
) -> None:
    for group, value in outputs.items():
        if (group is not None and not isinstance(group, str)) or (value is None and family == "count") or (
            value is not None and (type(value) is not int or (family == "count" and value < 0))
        ):
            raise Phase1Error("CHECK_A")
    expected = reassemble(contributions, family, count_star)
    if expected.keys() != outputs.keys() or any(expected[g] != outputs[g] for g in outputs):
        raise Phase1Error("CHECK_A")


def summarize_phase1(old: SideResult, new: SideResult, scale: int) -> Phase1Summary:
    for mapping in (old.contributions, new.contributions):
        if any(type(fact_id) is not int for fact_id, _ in mapping):
            raise Phase1Error("NULL_FACT_ID")
    changed: set[int] = set()
    pos: dict[int, int] = defaultdict(int)
    neg: dict[int, int] = defaultdict(int)
    deltas: dict[str | None, int] = defaultdict(int)
    net = 0
    for fact_id, group in old.contributions.keys() | new.contributions.keys():
        old_state = old.contributions.get((fact_id, group), ABSENT)
        new_state = new.contributions.get((fact_id, group), ABSENT)
        if not old_state.present and not new_state.present:
            continue
        if old_state != new_state:
            changed.add(fact_id)
        delta = (new_state.value if new_state.present and new_state.value is not None else 0) - (
            old_state.value if old_state.present and old_state.value is not None else 0
        )
        if delta > 0:
            pos[fact_id] += delta
        elif delta < 0:
            neg[fact_id] += -delta
        deltas[group] += delta
        net += delta
    all_groups = sorted(old.outputs.keys() | new.outputs.keys() | deltas.keys(), key=group_key)
    group_deltas = {g: deltas.get(g, 0) for g in all_groups}
    outputs_equal = old.outputs == new.outputs
    if (not outputs_equal and not changed) or any(group_deltas[g] != (new.outputs.get(g) or 0) - (old.outputs.get(g) or 0) for g in all_groups):
        raise Phase1Error("OUTPUT_DIVERGENCE")
    fact_gross = {f: max(pos.get(f, 0), neg.get(f, 0)) for f in sorted(changed)}
    structural_only = frozenset(f for f, amount in fact_gross.items() if amount == 0)
    return Phase1Summary(
        scale, outputs_equal, outputs_equal and not changed, dict(old.outputs), dict(new.outputs),
        dict(old.contributions), dict(new.contributions), frozenset(changed), structural_only,
        fact_gross, group_deltas, net, sum(fact_gross.values()),
    )


def compare_sides(
    old: SideResult, new: SideResult, family: str, scale: int,
    old_count_star: bool = False, new_count_star: bool = False,
) -> Phase1Summary:
    check_a(old.outputs, old.contributions, family, old_count_star)
    check_a(new.outputs, new.contributions, family, new_count_star)
    return summarize_phase1(old, new, scale)


def run_phase1(old: Query, old_lookups: list[Lookup], new: Query, new_lookups: list[Lookup]) -> Phase1Summary:
    scale = common_scale(old.family, measure_type(old), new.family, measure_type(new))
    sides = [SideResult(
        read_outputs(q.snap.db, q.sql, q.family, scale, q.group_index, q.measure_index),
        execute_contributions(q.snap.db, contribution_sql(q, ls), q.family, scale),
    ) for q, ls in ((old, old_lookups), (new, new_lookups))]
    return compare_sides(
        sides[0], sides[1], old.family, scale,
        old_count_star=old.family == "count" and not old.measure,
        new_count_star=new.family == "count" and not new.measure,
    )


def format_group_output(output: GroupOutput, scale: int, unit: str) -> str:
    if not output.present:
        return "absent"
    return "NULL" if output.units is None else format_amount(output.units, scale, unit)


def format_summary(summary: Phase1Summary, unit: str = "") -> str:
    status = "identical" if summary.identical else "changes detected"
    grouped = "identical" if summary.outputs_equal else "differs"
    lines = [
        f"Phase 1 summary: {status}",
        "Check A: passed",
        f"Grouped output: {grouped}",
        *(f"Group {fmt_group(g)} {format_group_output(old, summary.scale, unit)} → "
          f"{format_group_output(new, summary.scale, unit)} "
          f"(delta {format_amount(summary.group_deltas[g], summary.scale, unit, signed=True)})"
          for g, old, new in summary.group_transitions),
        f"Net {format_amount(summary.net, summary.scale, unit)}",
        f"Gross {format_amount(summary.gross, summary.scale, unit)}",
        f"Changed facts {len(summary.changed_facts)}",
        f"Structural-only facts {len(summary.structural_only_facts)}",
    ]
    return "\n".join(lines)

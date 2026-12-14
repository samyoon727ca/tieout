import re

import duckdb
import pytest
import sqlglot
from conftest import SIMPLE

from tieout.core.frontend import Column, Query
from tieout.core.snapshot import Fence, snapshot

DEDUPE = """-- SQL source, including original capitalization
WITH latest AS (
  SELECT * FROM addresses AS a WHERE a.priority > 0
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY a.customer ORDER BY a.updated DESC NULLS FIRST, a.priority
  ) = 1
)
SELECT d.label AS region, SUM(o.quantity * d.price) AS revenue
FROM orders o
LEFT JOIN latest AS d ON o.customer = d.customer
JOIN addresses e ON e.customer = o.customer
WHERE o.id > 0 AND o.id > 0 AND e.label IS NOT NULL
GROUP BY d.label;"""


@pytest.mark.parametrize("key", ["NULL", "10"])
def test_v09_fact_constraint(case, key):
    case.execute(f"insert into orders(id) values ({key})")
    assert case.reject(2) == "FACT_KEY\n"


@pytest.mark.parametrize("scans", [
    "orders o join orders p on o.id = p.id",
    "addresses a left join orders o on a.customer = o.customer",
    "orders o right join addresses a on a.customer = o.customer",
    "orders o join addresses a on a.priority = o.id join addresses b on a.customer=b.customer",
    "orders o left join addresses a on a.customer = o.customer and a.priority = 1",
])
def test_v09_scans(case, scans):
    case.queries(SIMPLE, SIMPLE.replace("from orders", f"from {scans}"))
    assert case.reject(6).startswith("new:1:")


@pytest.mark.parametrize("expr", [
    "sum(bad)", "sum(amount / 2)", "sum(1.0e1)", "sum('NaN'::float)",
    "sum('Infinity'::double)", "sum('-inf'::real)", "sum(random())", "now()",
    "sum(coalesce(amount, 0))", "sum(case when id>0 then amount end)",
    "avg(amount)", "count(distinct id)", "sum(sum(id))", "sum(amount) over ()",
    "sum((select 1))", "sum(cast(amount as int))", "sum(amount * quantity)", "evil(id)",
])
def test_v14_measures(case, expr):
    case.queries(SIMPLE, SIMPLE.replace("sum(amount)", expr))
    assert re.fullmatch(r"new:1:\d+ [A-Z_]+\n", case.reject(6))


@pytest.mark.parametrize(("suffix", "reason"), [
    ("having count(*) > 1", "TRAILING_SQL"),
    ("union all " + SIMPLE, "TRAILING_SQL"),
    ("union " + SIMPLE, "TRAILING_SQL"),
    ("order by revenue", "TRAILING_SQL"),
    ("limit 1", "TRAILING_SQL"),
    ("; copy orders to 'leak.csv'", "TRAILING_SQL"),
])
def test_v14_tail(case, suffix, reason):
    case.queries(SIMPLE + "\n    " + suffix, SIMPLE)
    column = 7 if suffix.startswith(";") else 5
    assert case.reject(6) == f"old:2:{column} {reason}\n"
    assert not (case.root / "leak.csv").exists()


@pytest.mark.parametrize("query", [
    SIMPLE.replace("orders", "read_parquet('https://example.invalid/data.parquet')"),
    SIMPLE.replace("orders", "'/tmp/other.parquet'"),
    SIMPLE.replace("orders", "other.main.orders"),
    SIMPLE.replace("orders", "(select * from orders)"),
    SIMPLE.replace("orders", "orders using sample 2"),
    SIMPLE.replace("select", "select distinct on (region)"),
    SIMPLE.replace("region,", "region, id,"),
    SIMPLE.replace("group by", "where bad <> 'NaN' group by"),
    SIMPLE.replace("group by", "where id > 1e3 group by"),
    SIMPLE.replace("group by", "where id > 0 or id is null group by"),
    SIMPLE.replace("group by", "where id in (select id from orders) group by"),
    "with recursive x as (select * from addresses) " + SIMPLE,
    "install httpfs", "attach 'x.duckdb' as x", "load httpfs",
    DEDUPE.replace("o.id > 0", "d.label = 'E'"),
    DEDUPE.replace("PARTITION BY a.customer", "PARTITION BY a.priority"),
    DEDUPE.replace("ROW_NUMBER", "RANK"),
    DEDUPE.replace("a.priority\n", "a.priority, a.customer\n"),
    DEDUPE.replace("a.priority\n", "a.priority + 1\n"),
    DEDUPE.replace("GROUP BY", "JOIN addresses q ON q.customer = o.id GROUP BY"),
])
def test_v14_grammar(case, query):
    case.queries(query, SIMPLE)
    assert re.fullmatch(r"old:\d+:\d+ [A-Z_]+\n", case.reject(6))


def test_v15_original_slices(case):
    sql = DEDUPE.replace("\n", "\r\n")
    with snapshot(case.args()) as snap:
        query = Query(sql, "old", snap, case.args())
        assert isinstance(query.tree, sqlglot.exp.Select)
        assert isinstance(snap.db, duckdb.DuckDBPyConnection)
        assert len(set(query.sources)) == len(query.sources)
        for s in query.sources:
            assert s.side == "old"
            assert s.end_line == sql[:s.end].count("\n") + 1
            assert s.end_column == len(sql[:s.end].split("\n")[-1]) + 1
            assert sql[:s.start].count("\n") + 1 == s.line
            assert s.column == len(sql[:s.start].split("\n")[-1]) + 1
            assert sql[s.start:s.end].strip() == sql[s.start:s.end] != ""

        def slices(kind):
            return [sql[s.start:s.end] for s in query.sources if s.kind == kind]

        assert slices("scan") == ["addresses AS a", "orders o", "latest AS d", "addresses e"]
        assert slices("projection") == ["*", "d.label AS region", "SUM(o.quantity * d.price) AS revenue"]
        assert slices("expression") == ["SUM(o.quantity * d.price)"]
        assert slices("join") == ["LEFT JOIN latest AS d ON o.customer = d.customer",
                                  "JOIN addresses e ON e.customer = o.customer"]
        assert slices("predicate") == ["a.priority > 0", "o.id > 0", "o.id > 0", "e.label IS NOT NULL"]
        assert slices("qualify") == [sql[sql.index("QUALIFY"):sql.index(" = 1")+4]]
        assert slices("order") == ["ORDER BY a.updated DESC NULLS FIRST, a.priority"]
        assert [kind for kind, _, _ in query.joins.values()] == ["left", "inner"]
        assert query.partition == {"latest": "customer"}
        assert query.orders["latest"] == [(Column("a", "updated", "TIMESTAMP"), "desc", "first"),
                                          (Column("a", "priority", "INTEGER"), "asc", "last")]
        assert [sql[s.start:s.end] for s, c in query.refs.items() if c.alias == "d"] == [
            "d.customer", "d.label", "d.price", "d.label",
        ]


@pytest.mark.parametrize("sql", [
    DEDUPE,
    SIMPLE.replace("sum(amount)", "count(*)"),
    SIMPLE.replace("sum(amount)", "count(amount)"),
    'select SUM("amount") revenue, "region" from "orders" where id >= -2 group by region',
    """with dim as (select customer k, label as place from addresses where label <> 'X')
       select d.place as region, sum(o.amount) revenue from orders o
       inner join dim d on d.k = o.customer group by d.place""",
    "select o.region as area, sum(o.amount) revenue from orders o group by area",
])
def test_supported_queries_bind_in_duckdb(case, sql):
    args = case.args()
    if " as area" in sql:
        args.by = "area"
    with snapshot(args) as snap:
        query = Query(sql, "old", snap, args)
        assert snap.db.execute(query.sql).fetchall()


def test_contracts(case):
    assert case.reject(2, fact="absent.id") == "CONTRACT\n"
    assert case.reject(2, fact="orders.missing") == "CONTRACT\n"
    assert case.reject(2, fact="orders.amount") == "CONTRACT\n"
    assert case.reject(2, fact="orders.id;") == "CONTRACT\n"
    assert case.reject(2, "--evidence-budget", "-1") == "CONTRACT\n"
    case.queries(SIMPLE, SIMPLE.replace("sum(amount)", "count(*)"))
    assert case.reject(2) == "CONTRACT\n"
    case.queries(SIMPLE, SIMPLE.replace("revenue", "sales"))
    assert case.reject(2) == "OUTPUT_NAME\n"


@pytest.mark.parametrize("ddl,reason", [
    ("alter table orders add column rowid bigint", "IDENTITY"),
    ("alter table orders rename to source; create view orders as select * from source", "BASE_TABLE"),
    ("create macro evil(a) as a + 1", "MACRO"),
])
def test_catalog(case, ddl, reason):
    case.execute(ddl)
    assert case.reject(6).strip().endswith(reason)


def test_star_projection_resolution(case):
    args = case.args()
    with snapshot(args) as snap, pytest.raises(Fence, match="COLUMN"):
        Query(DEDUPE.replace("d.price", "d.missing"), "old", snap, args)


def test_v14_product_precision(case):
    case.execute("alter table addresses alter column price type decimal(38,2)")
    case.queries(SIMPLE, DEDUPE)
    assert case.reject(6).strip().endswith(" PRECISION")


def test_v15_renamed_cte_key(case):
    sql = DEDUPE.replace("SELECT *", "SELECT a.customer AS key_col, label, price")
    sql = sql.replace("d.customer", "d.key_col")
    with snapshot(case.args()) as snap:
        query = Query(sql, "new", snap, case.args())
        assert query.ctes["latest"]["key_col"] == Column("a", "customer", "INTEGER")
        source, = [s for s, c in query.refs.items() if c.alias == "d" and c.name == "customer"]
        assert sql[source.start:source.end] == "d.key_col"
        assert source.side == "new"

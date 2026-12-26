import duckdb
import pytest
import sqlglot
from conftest import SIMPLE

from tieout.core.frontend import Column, Query
from tieout.core.snapshot import connect, snapshot

AREA = "select o.region as area, sum(o.amount) as revenue from orders o group by area"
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

@pytest.mark.parametrize("expected,expr", [
    *(("20 GRAMMAR", f"sum({arg})") for arg in ("1.0e1", "'NaN'::float", "'Infinity'::double", "'-inf'::real",
        "case when id>0 then amount end", "(select 1)", "cast(amount as int)", "NULL", "orders.null", "true.id")),
    *(("20 COLUMN", f"sum({arg})") for arg in ("random()", "coalesce(amount, 0)", "sum(id)")),
    *(("16 COLUMN", expr) for expr in ("now()", "avg(amount)", "evil(id)")),
    ("22 GRAMMAR", "count(distinct id)"), ("22 GRAMMAR", "count(NULL)"), ("20 TYPE", "sum(bad)"),
    ("27 GRAMMAR", "sum(amount / 2)"), ("28 OUTPUT", "sum(amount) over ()"), ("16 PRODUCT", "sum(amount * quantity)"),
])
def test_v14_measures(case, expected, expr):
    case.queries(SIMPLE, SIMPLE.replace("sum(amount)", expr))
    assert case.reject(6) == f"new:1:{expected}\n"

@pytest.mark.parametrize("suffix", ["having count(*) > 1", "union all " + SIMPLE, "union " + SIMPLE,
                                    "order by revenue", "limit 1", "; copy orders to 'leak.csv'"])
def test_v14_tail(case, suffix):
    case.queries(SIMPLE + "\n    " + suffix, SIMPLE)
    column = 7 if suffix.startswith(";") else 5
    assert case.reject(6) == f"old:2:{column} TRAILING_SQL\n"
    assert not (case.root / "leak.csv").exists()

@pytest.mark.parametrize("expected,query", [
    *(("1:44 SCAN", SIMPLE.replace("orders", src)) for src in ("read_parquet('https://example.invalid/data.parquet')", "other.main.orders")),
    *(("1:44 GRAMMAR", SIMPLE.replace("orders", src)) for src in ("'/tmp/other.parquet'", "(select * from orders)", "join")),
    ("1:51 GRAMMAR", SIMPLE.replace("orders", "orders using sample 2")),
    *(("1:8 GRAMMAR", SIMPLE.replace("select", prefix)) for prefix in ("SELECT DISTINCT", "select distinct on (region)")),
    *(("1:57 GRAMMAR", SIMPLE.replace("group by", f"where {expr} group by")) for expr in ("TRUE = TRUE", "NULL IS NULL")),
    ("2:9 GRAMMAR", SIMPLE.replace("group by", "\n  where select = 0 group by")),
    ("1:28 PARSE", SIMPLE.replace("as revenue", "value")), ("1:15 PARSE", SIMPLE.replace("region,", "region Key,")),
    ("3:26 PARSE", DEDUPE.replace("SELECT *", "SELECT customer, label value, price")),
    *(("3:50 TEMPORAL_LITERAL", DEDUPE.replace("a.priority > 0", f"a.updated = '{v}'")) for v in ("not a date", "infinity", "-infinity")),
    ("1:16 GROUP_TYPE", SIMPLE.replace("region,", "region, id,")),
    ("1:57 TYPE", SIMPLE.replace("group by", "where bad <> 'NaN' group by")),
    ("1:62 GRAMMAR", SIMPLE.replace("group by", "where id > 1e3 group by")),
    *(("1:66 PRECISION", SIMPLE.replace("group by", f"where amount = {value} group by"))
      for value in ("9"*38, "1." + "9"*37, "1." + "9"*29)),
    ("1:64 GRAMMAR", SIMPLE.replace("group by", "where id > 0 or id is null group by")),
    ("1:60 GRAMMAR", SIMPLE.replace("group by", "where id in (select id from orders) group by")),
    ("1:6 GRAMMAR", "with recursive x as (select * from addresses) " + SIMPLE),
    ("1:6 CTE", "with orders as (select * from addresses) " + SIMPLE),
    *(("2:3 CTE", f"with d as (select * from addresses),\n  {name} as (select * from addresses) " + SIMPLE)
      for name in ("d", "addresses")),
    ("1:1 GRAMMAR", "install httpfs"), ("1:1 GRAMMAR", "attach 'x.duckdb' as x"), ("1:1 GRAMMAR", "load httpfs"),
    ("12:7 DEDUPE_FILTER", DEDUPE.replace("o.id > 0", "d.label = 'E'")),
    ("10:1 JOIN_KEY", DEDUPE.replace("PARTITION BY a.customer", "PARTITION BY a.priority")),
    ("4:3 GRAMMAR", DEDUPE.replace("ROW_NUMBER", "RANK")),
    ("5:78 ORDER", DEDUPE.replace("a.priority\n", "a.priority, a.customer\n")),
    ("5:77 GRAMMAR", DEDUPE.replace("a.priority\n", "a.priority + 1\n")),
    ("12:1 JOIN_LIMIT", DEDUPE.replace("\nWHERE", "\nJOIN addresses q ON q.customer = o.id\nWHERE")),
    ("13:1 GROUP", DEDUPE.replace("GROUP BY d.label", "GROUP BY region")),
    ("8:44 COLUMN", DEDUPE.replace("d.price", "d.missing")),
    *(("1:54 PARSE", SIMPLE.replace("orders", f"orders as {word}"))
      for word in ("from", "where", "group", "order", "having", "union", "limit", "join")),
    ("2:6 PARSE", SIMPLE.replace("orders", "orders\n  as select")),
    ("12:27 PARSE", DEDUPE.replace("AND o.id > 0", "AND o.id > 'broken")),
])
def test_v14_grammar(case, expected, query):
    case.queries(query, SIMPLE)
    assert case.reject(6) == f"old:{expected}\n"

def test_v14_date_literal(case):
    sql = SIMPLE.replace("group by", "where placed = '2024-02-29' group by")
    case.queries(sql, sql.replace("2024", "2023"))
    assert case.reject(6) == "new:1:66 TEMPORAL_LITERAL\n"

def test_v14_new_parse_error(case):
    case.queries(SIMPLE, SIMPLE.replace("group by", "\r\nwhere region = 'unfinished\r\ngroup by"))
    assert case.reject(6) == "new:2:16 PARSE\n"
    case.queries(SIMPLE, SIMPLE.replace("group by", "\n  where drop = 0 group by"))
    assert case.reject(6) == "new:2:9 PARSE\n"

@pytest.mark.parametrize("dtype,scale", [("tinyint", 35), ("smallint", 33), ("integer", 28), ("bigint", 19), ("hugeint", 0)])
def test_v14_integer_precision(case, dtype, scale):
    case.execute(f"alter table orders alter id type {dtype}")
    sql = SIMPLE.replace("group by", "where id > 1{} group by")
    case.queries(sql.format("." + "9"*scale if scale else ""), sql.format(".5" + "9"*scale))
    assert case.reject(6) == "new:1:62 PRECISION\n"

def test_v14_cte_bindings(case):
    sql = """with d as (select customer, label as a, label as b from addresses)
select d.a as region, sum(o.amount) revenue from orders o join d on o.customer = d.customer
group by d.b"""
    case.queries(SIMPLE, sql)
    assert case.reject(6) == "new:3:1 GROUP\n"
    case.queries(SIMPLE, sql.replace("d.b", "d.a"))
    assert (run := case.cli()).returncode == 1 and not run.stderr and run.stdout.startswith("Phase 1 summary: changes detected\nCheck A: passed\n") and "Check B: passed\nCheck C: passed\n" in run.stdout and not case.out.exists()

def test_v15_original_slices(case):
    sql = DEDUPE.replace("\n", "\r\n")
    case.execute("update addresses set label=NULL where priority=1")
    case.queries(sql, sql)
    with snapshot(case.args()) as snap:
        query = Query(sql, "old", snap, case.args())
        assert isinstance(query.tree, sqlglot.exp.Select)
        assert isinstance(snap.db, duckdb.DuckDBPyConnection)
        assert len(set(query.sources)) == len(query.sources)
        for s in query.sources:
            assert s.side == "old"
            for offset, line, column in ((s.start, s.line, s.column), (s.end, s.end_line, s.end_column)):
                assert (line, column) == (sql[:offset].count("\n") + 1, len(sql[:offset].split("\n")[-1]) + 1)
            assert sql[s.start:s.end].strip() == sql[s.start:s.end] != ""

        def slices(kind):
            return [sql[s.start:s.end] for s in query.sources if s.kind == kind]

        assert slices("scan") == ["addresses AS a", "orders o", "latest AS d", "addresses e"]
        assert slices("projection") == ["*", "d.label AS region", "SUM(o.quantity * d.price) AS revenue"]
        assert slices("expression") == ["SUM(o.quantity * d.price)"]
        assert slices("join") == ["LEFT JOIN latest AS d ON o.customer = d.customer", "JOIN addresses e ON e.customer = o.customer"]
        assert slices("predicate") == ["a.priority > 0", "o.id > 0", "o.id > 0", "e.label IS NOT NULL"]
        assert slices("qualify") == [sql[sql.index("QUALIFY"):sql.index(" = 1")+4]]
        assert slices("order") == ["ORDER BY a.updated DESC NULLS FIRST, a.priority"]
        assert [kind for kind, _, _ in query.joins.values()] == ["left", "inner"]
        assert query.partition == {"latest": "customer"}
        assert query.orders["latest"] == [(Column("a", "updated", "TIMESTAMP"), "desc", "first"),
                                          (Column("a", "priority", "INTEGER"), "asc", "last")]
        refs = [sql[s.start:s.end] for s, c in query.refs.items() if c.alias == "d"]
        assert refs == ["d.customer", "d.label", "d.price", "d.label"]
        expected = [(*s[1:], sql[s.start:s.end]) for s in query.sources]
    run = case.cli(out=case.out)
    assert run.returncode == 0 and not run.stderr and run.stdout.startswith("Phase 1 summary: identical\nCheck A: passed\n") and "Check B: passed\nCheck C: passed\n" in run.stdout
    assert case.out.exists()
    with connect(str(case.out), read_only=True) as db:
        for side in ("old", "new"):
            assert db.execute("SELECT * EXCLUDE (side, source_id) FROM sources WHERE side=? ORDER BY source_id",
                              [side]).fetchall() == expected

@pytest.mark.parametrize("sql,measure", [
    (DEDUPE.replace("e.label IS NOT NULL", "e.label IS NOT NULL AND e.priority = 1"), "revenue"),
    (AREA, "revenue"),
    (DEDUPE.replace("a.priority > 0", "a.updated >= '2024-02-29 12:30:00'")
     .replace("e.label IS NOT NULL", "e.label IS NOT NULL AND e.priority = 1"), "revenue"),
    *((SIMPLE.replace("sum(amount)", expr), "revenue") for expr in ("count(*)", "count(amount)", 'sum("null")', 'sum(orders."null")')),
    *((SIMPLE.replace("group by", f"where amount < {value} group by"), "revenue") for value in ("9"*36 + ".99", "13." + "9"*28)),
    *((SIMPLE.replace("as revenue", f"AS {name}"), name) for name in ("as", "from", "value")),
    (SIMPLE.replace("as revenue", 'AS "from"'), "from"), (SIMPLE.replace("as revenue", '"value"'), "value"),
    ('select SUM("amount") revenue, "region" from "orders" as "from" where id >= -2 group by region', "revenue"),
    ("""with dim as (select customer k, label as place from addresses where label <> 'X')
       select d.place as region, sum(o.amount) revenue from orders o
       inner join dim d on d.k = o.customer group by d.place""", "revenue"),
])
def test_supported_queries_bind_in_duckdb(case, sql, measure):
    args = case.args()
    args.by, args.measure = "area" if sql == AREA else "region", measure
    case.queries(sql, sql)
    assert (run := case.cli("--by", args.by, "--measure", measure)).returncode == 0 and not run.stderr and run.stdout.startswith("Phase 1 summary: identical\nCheck A: passed\n") and "Check B: passed\nCheck C: passed\n" in run.stdout and not case.out.exists()
    with snapshot(args) as snap:
        query = Query(sql, "old", snap, args)
        assert snap.db.execute(query.sql).fetchall()

def test_contracts(case):
    for fact in ("absent.id", "orders.missing", "orders.amount", "orders.id;"):
        assert case.reject(2, fact=fact) == "CONTRACT\n"
    assert case.reject(2, "--evidence-budget", "-1") == "CONTRACT\n"
    case.queries(SIMPLE, SIMPLE.replace("sum(amount)", "count(*)"))
    assert case.reject(2) == "CONTRACT\n"
    for sql in (SIMPLE.replace("revenue", "sales"), AREA):
        case.queries(SIMPLE, sql)
        assert case.reject(2) == "OUTPUT_NAME\n"
    case.queries(AREA.replace("area", "missing"), AREA.replace("by area", "by missing"))
    assert case.reject(6, "--by", "missing") == "new:1:74 COLUMN\n"
    sql = SIMPLE.replace("region,", 'region as "all",').replace("by region", 'by "all"')
    case.queries(sql, sql.replace('by "all"', 'by ALL'))
    assert case.reject(6, "--by", "all") == "new:1:69 GRAMMAR\n"
    case.queries(SIMPLE.replace("orders", "absent"), SIMPLE)
    assert case.reject(2, fact="absent.id") == "CONTRACT\n"

@pytest.mark.parametrize("ddl,reason", [
    ("alter table orders add column rowid bigint", "old:1:44 IDENTITY"),
    ("alter table orders rename to source; create view orders as select * from source", "old:1:44 BASE_TABLE"),
    ("create or replace table orders(id int, region varchar, amount as (id + 1))", "old:1:44 BASE_TABLE"),
    ("create macro evil(a) as a + 1", "MACRO"),
    ("alter table addresses alter column price type decimal(38,2)", "new:8:27 PRECISION"),
    *((f"alter table orders drop amount; alter table orders add amount {dtype}", "old:1:20 TYPE")
      for dtype in ("decimal(12,2)[]", "decimal(12,2)[2]", "timestamp[]")),
])
def test_v14_catalog(case, ddl, reason):
    case.execute(ddl)
    case.queries(SIMPLE, DEDUPE)
    assert case.reject(6) == reason + "\n"


@pytest.mark.parametrize("column", ["file_row_number", "FILE_ROW_NUMBER", "rowid", "RowId"])
@pytest.mark.parametrize("referenced", [True, False])
def test_cli_rejects_parquet_shadowed_identity(case, column, referenced):
    path = case.root / "sales.parquet"
    with connect(str(case.db), read_only=True) as db:
        query = f'SELECT *, 99 AS "{column}" FROM orders'
        db.sql(query if referenced else query + " LIMIT 0").write_parquet(str(path))
    fact = "orders.id"
    if referenced:
        sql = SIMPLE.replace("orders", "sales")
        case.queries(sql, sql)
        fact = "sales.id"
    assert case.reject(6, "--parquet", f"sales={path}", fact=fact) == "IDENTITY\n"


def test_default_text(case):
    case.execute("alter table orders add note varchar default 'GENERATED ALWAYS AS('")
    assert (run := case.cli()).returncode == 0 and not run.stderr and run.stdout.startswith("Phase 1 summary: identical\nCheck A: passed\n") and "Check B: passed\nCheck C: passed\n" in run.stdout and not case.out.exists()

def test_v15_renamed_cte_key(case):
    sql = DEDUPE.replace("SELECT *", "SELECT a.customer AS key_col, label, price")
    sql = sql.replace("d.customer", "d.key_col")
    with snapshot(case.args()) as snap:
        query = Query(sql, "new", snap, case.args())
        assert query.ctes["latest"]["key_col"] == Column("a", "customer", "INTEGER")
        source, = [s for s, c in query.refs.items() if c.alias == "d" and c.name == "customer"]
        assert sql[source.start:source.end] == "d.key_col"
        assert source.side == "new"

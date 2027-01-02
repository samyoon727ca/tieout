import time
from decimal import Decimal

import duckdb
import pytest
import sqlglot
from conftest import SIMPLE
from sqlglot.dialects.duckdb import DuckDB

from tieout.core.frontend import (
    Column,
    Query,
    _find_dollar_identifier,
    parse_queries,
    tokenize_sql,
)
from tieout.core.phase1 import run_phase1
from tieout.core.preflight import prepare
from tieout.core.replay import bind_query
from tieout.core.snapshot import Fence, connect, fold_ascii, snapshot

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
    ("1:44 IDENTIFIER", SIMPLE.replace("orders", "'/tmp/other.parquet'")),
    *(("1:44 GRAMMAR", SIMPLE.replace("orders", src)) for src in ("(select * from orders)", "join")),
    ("1:51 GRAMMAR", SIMPLE.replace("orders", "orders using sample 2")),
    *(("1:8 GRAMMAR", SIMPLE.replace("select", prefix)) for prefix in ("SELECT DISTINCT", "select distinct on (region)")),
    *(("1:57 GRAMMAR", SIMPLE.replace("group by", f"where {expr} group by")) for expr in ("TRUE = TRUE", "NULL IS NULL")),
    ("2:9 GRAMMAR", SIMPLE.replace("group by", "\n  where select = 0 group by")),
    ("1:28 PARSE", SIMPLE.replace("as revenue", "value")), ("1:15 PARSE", SIMPLE.replace("region,", "region Key,")),
    ("3:26 PARSE", DEDUPE.replace("SELECT *", "SELECT customer, label value, price")),
    *(("3:50 TEMPORAL_LITERAL", DEDUPE.replace("a.priority > 0", f"a.updated = '{v}'")) for v in ("not a date", "infinity", "-infinity")),
    ("1:16 GROUP_TYPE", SIMPLE.replace("region,", "region, id,")),
    ("1:57 TYPE", SIMPLE.replace("group by", "where bad <> 'NaN' group by")),
    *(("1:66 GRAMMAR", SIMPLE.replace("group by", f"where region = {literal} group by"))
      for literal in ("$$bad$key$$", "$tag$bad$key$tag$")),
    ("1:66 PARSE", SIMPLE.replace("group by", "where region = $$bad$key group by")),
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


def test_fold_ascii():
    assert fold_ascii("Orders_123") == "orders_123"
    assert fold_ascii("ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz_0123456789") == (
        "abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz_0123456789"
    )
    for char in ("\u212a", "\u0130", "\u017f"):
        assert fold_ascii(char) == char
    assert fold_ascii("Orders_\u212a\u0130\u017f") == "orders_\u212a\u0130\u017f"


UNICODE_POSITIONS = [
    ("cte_name", "1:6", (
        "WITH {tok} AS (SELECT customer, label FROM addresses)\n"
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o JOIN {tok} d ON o.customer = d.customer\n"
        "GROUP BY d.label"
    )),
    ("base_table", "3:6", (
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o\n"
        "JOIN {tok} d ON o.customer = d.customer\n"
        "GROUP BY d.label"
    )),
    ("table_alias", "2:16", (
        "SELECT region, SUM(amount) AS revenue\n"
        "FROM orders AS {tok}\n"
        "GROUP BY region"
    )),
    ("column_name", "3:7", (
        "SELECT region, SUM(amount) AS revenue\n"
        "FROM orders\n"
        "WHERE {tok} > 0\n"
        "GROUP BY region"
    )),
    ("cte_col_alias", "2:29", (
        "WITH dim AS (\n"
        "  SELECT customer, label AS {tok} FROM addresses\n"
        ")\n"
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o JOIN dim d ON o.customer = d.customer\n"
        "GROUP BY d.label"
    )),
    ("group_output_alias", "1:18", (
        "SELECT region AS {tok}, SUM(amount) AS revenue\n"
        "FROM orders\n"
        "GROUP BY region"
    )),
    ("measure_output_alias", "1:31", (
        "SELECT region, SUM(amount) AS {tok}\n"
        "FROM orders\n"
        "GROUP BY region"
    )),
    ("partition_by", "4:20", (
        "WITH latest AS (\n"
        "  SELECT * FROM addresses AS a\n"
        "  QUALIFY ROW_NUMBER() OVER (\n"
        "    PARTITION BY a.{tok}\n"
        "    ORDER BY a.updated DESC\n"
        "  ) = 1\n"
        ")\n"
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o JOIN latest d ON o.customer = d.customer\n"
        "GROUP BY d.label"
    )),
    ("order_by", "5:16", (
        "WITH latest AS (\n"
        "  SELECT * FROM addresses AS a\n"
        "  QUALIFY ROW_NUMBER() OVER (\n"
        "    PARTITION BY a.customer\n"
        "    ORDER BY a.{tok} DESC\n"
        "  ) = 1\n"
        ")\n"
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o JOIN latest d ON o.customer = d.customer\n"
        "GROUP BY d.label"
    )),
    ("crlf_after_unicode_comment", "4:9", (
        "-- \u212a \u0130 \u017f\r\n"
        "SELECT region, SUM(amount) AS revenue\r\n"
        "FROM orders\r\n"
        "  WHERE {tok} > 0\r\n"
        "GROUP BY region"
    )),
]
UNICODE_TOKEN_GAPS = ("\u0085", "\u1680", "\u2028", "\u2029")


@pytest.mark.parametrize("char", ["\u212a", "\u0130", "\u017f", "\u212a$$", "bad$key"])
@pytest.mark.parametrize("quoted", [False, True])
def test_unsupported_identifiers_rejected_unit(case, char, quoted):
    tok = f'"{char}"' if quoted else char
    with snapshot(case.args()) as snap:
        for _, loc, template in UNICODE_POSITIONS:
            sql = template.format(tok=tok)
            for side in ("old", "new"):
                with pytest.raises(Fence, match=rf"^{side}:{loc} IDENTIFIER$"):
                    Query(sql, side, snap, case.args())
            crlf_sql = sql.replace("\n", "\r\n") if "\r\n" not in sql else sql
            with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
                Query(crlf_sql, "new", snap, case.args())


def test_dollars_in_literals_and_comments(case):
    sql = (
        "-- bad$key ' \u212a$$\r\n"
        "select region, sum(amount) as revenue from orders /* outer /* bad$key */ \u212a$$ */\r\n"
        "where region <> 'it''s \u212a$$ and bad$key' group by region"
    )
    with snapshot(case.args()) as snap:
        query = Query(sql, "old", snap, case.args())
        assert query.predicates[0].test == "<> 'it''s \u212a$$ and bad$key'"
        assert snap.db.execute(query.sql).fetchall()
    case.queries(sql, sql)
    run = case.cli()
    assert run.returncode == 0 and not run.stderr

    # Multi-dollar unquoted identifiers and unsupported dollar SQL fail with exit 6 and no artifact.
    for expected, bad_sql in (
        ("old:1:57 IDENTIFIER", SIMPLE.replace("group by", "where a$b$c is not null group by")),
        ("old:1:57 IDENTIFIER", SIMPLE.replace("group by", "where a$$b$$ is not null group by")),
        ("old:1:8 GRAMMAR", "SELECT '$'; SELECT 1"),
    ):
        case.queries(bad_sql, SIMPLE)
        assert case.reject(6) == f"{expected}\n"


def test_tokenize_sql_independent_of_duckdb(case, monkeypatch):
    def forbid_duckdb_tokenize(_sql):
        raise AssertionError("duckdb.tokenize must not be called before allowlisting")

    with monkeypatch.context() as mp:
        mp.setattr(duckdb, "tokenize", forbid_duckdb_tokenize)

        for valid_lex in (
            "SELECT '$'; SELECT 1",
            "SELECT 'it''s bad$key' FROM orders",
            "SELECT $$bad$key$$ FROM orders",
            "SELECT $tag$bad$key$tag$ FROM orders",
            "SELECT E'it\\'bad$key' FROM orders",
            "SELECT E'a'\n'b\\'bad$key' FROM orders",
            "-- bad$key\r\nSELECT 1",
            "-- bad$key\x0cbad$key",
            "/* outer /* bad$key */ \u212a$$ */ SELECT 1",
            "SELECT 1_000$a, 1.5e+2$a, $1$a FROM orders",
        ):
            tokenize_sql(valid_lex, "old")

        for expected, bad_sql in (
            ("old:1:8 IDENTIFIER", "SELECT bad$key FROM orders"),
            ("old:1:8 IDENTIFIER", "SELECT \u212a$$ FROM orders"),
            ("old:1:8 IDENTIFIER", "SELECT a$b$c FROM orders"),
            ("old:1:8 IDENTIFIER", "SELECT a$$b$$ FROM orders"),
            ("old:1:8 IDENTIFIER", "SELECT a$tag$b$tag$ FROM orders"),
            ("old:1:9 IDENTIFIER", "SELECT 0x10$a FROM orders"),
            ("old:1:9 IDENTIFIER", "SELECT 1e$a FROM orders"),
            ("old:1:10 IDENTIFIER", "SELECT $1_a$b FROM orders"),
            ("old:1:9 IDENTIFIER", "SELECT 1__0$a FROM orders"),
            ("old:1:11 IDENTIFIER", "SELECT 1_0_$a FROM orders"),
            ("old:1:13 IDENTIFIER", "SELECT 'a\\' bad$key FROM orders"),
            ("old:1:8 IDENTIFIER", 'SELECT "a""bad$key" FROM orders'),
            ("old:1:17 IDENTIFIER", "SELECT E'it\\\\', bad$key FROM orders"),
            ("old:1:12 IDENTIFIER", "-- bad$key\rbad$key"),
            ("old:2:1 IDENTIFIER", "-- bad$key\r\nbad$key"),
            ("old:1:8 PARSE", "SELECT E'it\\'bad$key FROM orders"),
            ("old:1:8 PARSE", "SELECT E'a'\n'b\\'bad$key FROM orders"),
            ("old:1:8 PARSE", "SELECT /* unterminated bad$key"),
            ("old:1:8 PARSE", "SELECT 'unterminated bad$key"),
            ("old:1:8 PARSE", "SELECT $1_0$a FROM orders"),
            ("old:1:8 PARSE", "SELECT $$bad$key FROM orders"),
            ("old:1:8 PARSE", "SELECT $tag$bad$key FROM orders"),
            ("old:1:8 IDENTIFIER", "SELECT $$\u212a$$ FROM orders"),
            # Earlier lexical errors take precedence in source order over a later dollar identifier.
            ("old:1:8 IDENTIFIER", "SELECT \u212a, bad$key FROM orders"),
            ("old:1:8 IDENTIFIER", "SELECT \u212a, \u212a$$ FROM orders"),
            ("old:1:8 IDENTIFIER", 'SELECT "bad col", bad$key FROM orders'),
            ("old:1:8 PARSE", "SELECT /*/* x */*/ bad$key FROM orders"),
            ("old:1:8 PARSE", "SELECT /*/* */ bad$key FROM orders"),
        ):
            with pytest.raises(Fence, match=rf"^{expected}$"):
                tokenize_sql(bad_sql, "old")

    with snapshot(case.args()) as snap, monkeypatch.context() as mp:
        mp.setattr(duckdb, "tokenize", forbid_duckdb_tokenize)
        for expected, sql in (
            ("old:1:8 GRAMMAR", "SELECT '$'; SELECT 1"),
            ("old:1:8 GRAMMAR", "SELECT E'it\\'bad$key' FROM orders"),
            ("old:1:8 GRAMMAR", "SELECT E'a'\n'b\\'bad$key' FROM orders"),
            ("old:1:66 GRAMMAR", SIMPLE.replace("group by", "where region = E'it\\'bad$key' group by")),
            ("old:1:66 GRAMMAR", SIMPLE.replace("group by", "where region = E'a'\n'b\\'bad$key' group by")),
        ):
            with pytest.raises(Fence, match=rf"^{expected}$"):
                Query(sql, "old", snap, case.args())


@pytest.mark.parametrize("char", (*UNICODE_TOKEN_GAPS, "\u00a0", "\u2000", "\u3000", "\x0b", "\x1f"))
def test_unicode_token_gaps_rejected_unit(case, char):
    cte_after = (
        f"-- {char} in a comment\r\n"
        f"WITH k{char} AS (SELECT customer, label FROM addresses)\r\n"
        "SELECT d.label AS region, SUM(o.amount) AS revenue\r\n"
        "FROM orders o JOIN k d ON o.customer = d.customer\r\n"
        "GROUP BY d.label"
    )
    cte_before = cte_after.replace(f"WITH k{char}", f"WITH {char}k")
    cte_middle = cte_after.replace(f"WITH k{char}", f"WITH k{char}a")
    with snapshot(case.args()) as snap:
        for loc, query in (
            ("2:7", cte_after),
            ("2:6", cte_before),
            ("2:7", cte_middle),
            ("2:1", f"-- {char}\r\n{char}{SIMPLE}"),
            ("2:1", f"{SIMPLE}; -- {char}\r\n{char}"),
            ("1:51", SIMPLE.replace("group by", f"group{char}by")),
        ):
            with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
                Query(query, "new", snap, case.args())


def test_block_comment_desync_rejected_and_valid_comments_accepted(case):
    with snapshot(case.args()) as snap:
        for loc, bad in (
            ("1:1", f"/*/* */ {SIMPLE}"),
            ("1:8", SIMPLE.replace("region", "/*/*\u212a*/*/ region", 1)),
            ("1:18", f"/* a /* b */* */ SELECT 2 /* */ */ {SIMPLE}"),
            ("1:67", f"{SIMPLE} /*/* */"),
        ):
            with pytest.raises(Fence, match=rf"^old:{loc} PARSE$"):
                Query(bad, "old", snap, case.args())
        for good in (
            f"/* outer /* inner */ outer */ {SIMPLE}",
            SIMPLE.replace("region", "/* /*\u212a*/ */ region", 1),
            f"-- comment\r{SIMPLE}",
        ):
            query = Query(good, "old", snap, case.args())
            assert snap.db.execute(query.sql).fetchall()
    case.queries(f"/*/* */ {SIMPLE}", SIMPLE)
    assert case.reject(6) == "old:1:1 PARSE\n"
    case.queries(SIMPLE.replace("region", "/*/*\u212a*/*/ region", 1), SIMPLE)
    assert case.reject(6) == "old:1:8 PARSE\n"


@pytest.mark.parametrize("kind,loc,template,char,quoted,side", [
    ("cte_name", "1:6", UNICODE_POSITIONS[0][2], "\u212a", False, "old"),
    ("cte_name", "1:6", UNICODE_POSITIONS[0][2], "\u212a", True, "new"),
    ("base_table", "3:6", UNICODE_POSITIONS[1][2], "\u0130", False, "old"),
    ("base_table", "3:6", UNICODE_POSITIONS[1][2], "\u0130", True, "new"),
    ("table_alias", "2:16", UNICODE_POSITIONS[2][2], "\u017f", False, "old"),
    ("table_alias", "2:16", UNICODE_POSITIONS[2][2], "\u017f", True, "new"),
    ("column_name", "3:7", UNICODE_POSITIONS[3][2], "\u212a", False, "new"),
    ("cte_col_alias", "2:29", UNICODE_POSITIONS[4][2], "\u0130", True, "old"),
    ("group_output_alias", "1:18", UNICODE_POSITIONS[5][2], "\u017f", False, "old"),
    ("measure_output_alias", "1:31", UNICODE_POSITIONS[6][2], "\u212a", True, "new"),
    ("partition_by", "4:20", UNICODE_POSITIONS[7][2], "\u0130", False, "old"),
    ("order_by", "5:16", UNICODE_POSITIONS[8][2], "\u017f", True, "new"),
    ("crlf_after_unicode_comment", "4:9", UNICODE_POSITIONS[9][2], "\u212a", False, "old"),
    ("crlf_after_unicode_comment", "4:9", UNICODE_POSITIONS[9][2], "\u0130", True, "new"),
])
def test_unicode_identifiers_rejected_cli(case, kind, loc, template, char, quoted, side):
    tok = f'"{char}"' if quoted else char
    bad_sql = template.format(tok=tok)
    if side == "old":
        case.queries(bad_sql, SIMPLE)
    else:
        case.queries(SIMPLE, bad_sql)
    assert case.reject(6) == f"{side}:{loc} IDENTIFIER\n"


@pytest.mark.parametrize("loc,sql", [
    ("1:1", "\u017felect region, sum(amount) as revenue from orders group by region"),
    ("1:15", "select region a\u017f region, sum(amount) as revenue from orders group by region"),
    ("1:51", "select region, sum(amount) as revenue from orders group\u00a0by region"),
    ("1:51", "select region, sum(amount) as revenue from orders group\x0bby region"),
    ("1:1", "\ufeff" + SIMPLE),
    ("1:66", SIMPLE.replace("group by", "where region = E'\u212a' group by")),
    ("1:66", SIMPLE.replace("group by", "where region = $$\u212a$$ group by")),
])
def test_non_ascii_non_identifier_tokens_rejected(case, loc, sql):
    case.queries(SIMPLE, sql)
    assert case.reject(6) == f"new:{loc} IDENTIFIER\n"


@pytest.mark.parametrize("ident", ['"bad col"', '""', '"123"', '"a""b"', '"a.b"', '"a\nb"'])
def test_unsupported_quoted_ascii_identifiers_rejected(case, ident):
    sql = f"SELECT region, SUM(amount) AS revenue\nFROM orders\nWHERE {ident} > 0\nGROUP BY region"
    with snapshot(case.args()) as snap, pytest.raises(Fence, match=r"^old:3:7 IDENTIFIER$"):
        Query(sql, "old", snap, case.args())
    case.queries(sql, SIMPLE)
    assert case.reject(6) == "old:3:7 IDENTIFIER\n"
    case.queries(SIMPLE, sql.replace("\n", "\r\n"))
    assert case.reject(6) == "new:3:7 IDENTIFIER\n"


def test_non_ascii_cli_output_contract_and_precedence(case):
    case.execute("alter table orders add column k varchar; update orders set k = region")
    sql_k_group = "select k, sum(amount) as revenue from orders group by k"
    sql_k_group_alias = "select region as k, sum(amount) as revenue from orders group by region"
    sql_k_measure = "select region, sum(amount) as k from orders group by region"

    # Valid ASCII SQL with non-ASCII --by / --measure must not fold to match 'k'.
    case.queries(sql_k_group, sql_k_group)
    assert case.reject(2, "--by", "\u212a", "--measure", "revenue") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "\u0130", "--measure", "revenue") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "\u017f", "--measure", "revenue") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "\u212a", "--measure", "k") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "k", "--measure", "\u212a") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "\u212a", "--measure", "\u212a") == "CONTRACT\n"
    case.queries(sql_k_measure, sql_k_measure)
    assert case.reject(2, "--by", "region", "--measure", "\u212a") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "region", "--measure", "\u0130") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "region", "--measure", "\u017f") == "OUTPUT_NAME\n"
    assert case.reject(2, "--by", "region", "--measure", "k\u2028") == "OUTPUT_NAME\n"

    # When either SQL file uses an unsupported identifier, exit 6 IDENTIFIER takes precedence over exit 2.
    sql_bad_by = "SELECT region AS \u212a, SUM(amount) AS revenue FROM orders GROUP BY region"
    case.queries(sql_bad_by, SIMPLE)
    assert case.reject(6, "--by", "\u212a", "--measure", "revenue") == "old:1:18 IDENTIFIER\n"

    sql_bad_measure = "SELECT region, SUM(amount) AS \u212a FROM orders GROUP BY region"
    case.queries(sql_bad_measure, sql_bad_measure)
    assert case.reject(6, "--by", "region", "--measure", "\u212a") == "old:1:31 IDENTIFIER\n"
    case.queries(SIMPLE, sql_bad_measure)
    assert case.reject(6, "--by", "region", "--measure", "revenue") == "new:1:31 IDENTIFIER\n"
    assert case.reject(6, "--by", "region", "--measure", "\u212a") == "new:1:31 IDENTIFIER\n"

    # Valid ASCII old SQL must not raise OUTPUT_NAME before invalid new SQL is validated.
    for old_sql, new_sql, by_arg, measure_arg, expected in (
        (sql_k_measure, sql_k_measure.replace("as k", "as \u212a"), "region", "\u212a", "new:1:31 IDENTIFIER"),
        (sql_k_measure, sql_k_measure.replace("as k", 'as "\u212a"'), "region", "\u212a", "new:1:31 IDENTIFIER"),
        (sql_k_measure, sql_k_measure.replace("as k", "as \u017f"), "region", "\u017f", "new:1:31 IDENTIFIER"),
        (sql_k_measure, sql_k_measure.replace("as k", "as k\u2028"), "region", "k\u2028", "new:1:32 IDENTIFIER"),
        (sql_k_group, "select k, sum(amount) as \u212a from orders group by k", "k", "\u212a", "new:1:26 IDENTIFIER"),
        (sql_k_group_alias, sql_k_group_alias.replace("as k", "as \u212a"), "\u212a", "revenue", "new:1:18 IDENTIFIER"),
        (sql_k_group, sql_k_group_alias.replace("as k", 'as "\u212a"'), "\u212a", "revenue", "new:1:18 IDENTIFIER"),
        (sql_k_group, sql_k_group_alias.replace("as k", "as \u0130"), "\u0130", "revenue", "new:1:18 IDENTIFIER"),
        (sql_k_group_alias, "select region as \u212a, sum(amount) as revenue from orders group by \u212a", "\u212a", "revenue", "new:1:18 IDENTIFIER"),
        (SIMPLE, SIMPLE.replace("as revenue", 'as "bad col"'), "region", "bad col", "new:1:31 IDENTIFIER"),
        (sql_k_measure, SIMPLE + " having count(*) > 1", "region", "revenue", "new:1:67 TRAILING_SQL"),
        (sql_k_measure + " having count(*) > 1", SIMPLE, "region", "revenue", "old:1:61 TRAILING_SQL"),
    ):
        case.queries(old_sql, new_sql)
        assert case.reject(6, "--by", by_arg, "--measure", measure_arg) == f"{expected}\n"

    # Unit checks for parse_queries precedence and direct Query default OUTPUT_NAME enforcement.
    args = case.args()
    args.measure = "\u212a"
    with snapshot(args) as snap:
        with pytest.raises(Fence, match=r"^new:1:31 IDENTIFIER$"):
            parse_queries(sql_k_measure, sql_bad_measure, snap, args)
        with pytest.raises(ValueError, match=r"^OUTPUT_NAME$"):
            parse_queries(sql_k_measure, sql_k_measure, snap, args)
        with pytest.raises(ValueError, match=r"^OUTPUT_NAME$"):
            Query(sql_k_measure, "old", snap, args)
        bad_fact_args = case.args()
        bad_fact_args.fact = "orders"
        with pytest.raises(Fence, match=r"^old:1:31 IDENTIFIER$"):
            Query(sql_bad_measure, "old", snap, bad_fact_args)


def test_non_ascii_cli_fact_contract_and_precedence(case):
    case.execute("""
        CREATE OR REPLACE TABLE Orders (
            "\u212a" INTEGER, "\u0130" INTEGER, "\u017f" INTEGER, "bad col" INTEGER,
            "\u212a$$" INTEGER, "bad$key" INTEGER, region VARCHAR, amount DECIMAL(12,2)
        );
        INSERT INTO Orders VALUES
            (1, 11, 21, 31, 41, 51, 'East', 10.00),
            (2, 12, 22, 32, 42, 52, 'West', 20.00),
            (3, 13, 23, 33, 43, 53, 'East', 30.00),
            (4, 14, 24, 34, 44, 54, 'North', 40.00),
            (5, 15, 25, 35, 45, 55, 'South', 50.00);
        CREATE TABLE "\u212a" (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO "\u212a" VALUES (1, 'East', 10.00), (2, 'West', 20.00);
        CREATE TABLE "\u0130" (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO "\u0130" VALUES (1, 'East', 10.00), (2, 'West', 20.00);
        CREATE TABLE "\u017f" (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO "\u017f" VALUES (1, 'East', 10.00), (2, 'West', 20.00);
        CREATE TABLE "bad table" (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO "bad table" VALUES (1, 'East', 10.00), (2, 'West', 20.00);
        CREATE TABLE k (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO k VALUES (1, 'East', 10.00), (2, 'West', 20.00);
    """)

    # Non-ASCII or unsupported fact columns referenced in SQL must fail with exit 6 IDENTIFIER on either side.
    col_cases = (
        ("orders.\u212a", '"\u212a"'),
        ("orders.\u212a", "\u212a"),
        ("orders.\u0130", '"\u0130"'),
        ("orders.\u0130", "\u0130"),
        ("orders.\u017f", '"\u017f"'),
        ("orders.\u017f", "\u017f"),
        ("orders.bad col", '"bad col"'),
        ("orders.\u212a$$", "\u212a$$"),
        ("orders.bad$key", "bad$key"),
    )
    with connect(str(case.db), read_only=True) as db:
        for _, tok in col_cases:
            sql = f"select region, sum(amount) as revenue from orders where {tok} is not null group by region"
            assert db.execute(sql).fetchall()

    for fact_arg, tok in col_cases:
        sql = f"select region, sum(amount) as revenue from orders where {tok} is not null group by region"
        case.queries(sql, SIMPLE)
        assert case.reject(6, fact=fact_arg) == "old:1:57 IDENTIFIER\n"
        case.queries(SIMPLE, sql)
        assert case.reject(6, fact=fact_arg) == "new:1:57 IDENTIFIER\n"
        crlf_sql = (
            "select region, sum(amount) as revenue\r\n"
            "from orders\r\n"
            f"  where {tok} is not null\r\n"
            "group by region"
        )
        case.queries(crlf_sql, SIMPLE)
        assert case.reject(6, fact=fact_arg) == "old:3:9 IDENTIFIER\n"
        case.queries(SIMPLE, crlf_sql)
        assert case.reject(6, fact=fact_arg) == "new:3:9 IDENTIFIER\n"

    # Non-ASCII or unsupported fact tables referenced in SQL must fail with exit 6 IDENTIFIER before snapshot lookup.
    table_cases = (
        ("\u212a.id", '"\u212a"'),
        ("\u212a.id", "\u212a"),
        ("\u212a.id", "'\u212a'"),
        ("\u0130.id", '"\u0130"'),
        ("\u0130.id", "\u0130"),
        ("\u0130.id", "'\u0130'"),
        ("\u017f.id", '"\u017f"'),
        ("\u017f.id", "\u017f"),
        ("\u017f.id", "'\u017f'"),
        ("bad table.id", '"bad table"'),
        ("bad table.id", "'bad table'"),
    )
    with connect(str(case.db), read_only=True) as db:
        for _, tok in table_cases:
            sql = f"select region, sum(amount) as revenue from {tok} group by region"
            assert db.execute(sql).fetchall()

    for fact_arg, tok in table_cases:
        sql = f"select region, sum(amount) as revenue from {tok} group by region"
        case.queries(sql, SIMPLE)
        assert case.reject(6, fact=fact_arg) == "old:1:44 IDENTIFIER\n"
        case.queries(SIMPLE, sql)
        assert case.reject(6, fact=fact_arg) == "new:1:44 IDENTIFIER\n"

    # SQL identifier violations also take precedence over equal --by/--measure contract rejection.
    sql_dup_unicode = "select region as \u212a, sum(amount) as \u212a from orders group by region"
    case.queries(sql_dup_unicode, SIMPLE)
    assert case.reject(6, "--by", "\u212a", "--measure", "\u212a") == "old:1:18 IDENTIFIER\n"
    case.queries(SIMPLE, sql_dup_unicode)
    assert case.reject(6, "--by", "\u212a", "--measure", "\u212a") == "new:1:18 IDENTIFIER\n"

    # When both SQL files are valid ASCII, unsupported --fact identifiers still fail cleanly with exit 2 CONTRACT.
    case.queries(SIMPLE, SIMPLE)
    for fact_arg in ("orders.\u212a", "orders.\u0130", "orders.\u017f", "orders.bad col", "\u212a.id", "\u0130.id", "\u017f.id", "bad table.id"):
        assert case.reject(2, fact=fact_arg) == "CONTRACT\n"
    sql_k = "select region, sum(amount) as revenue from k group by region"
    case.queries(sql_k, sql_k)
    assert case.reject(2, fact="\u212a.id") == "CONTRACT\n"

    # Even when a table has both ASCII k and Unicode K columns (which collide under DuckDB lower()),
    # SQL referencing "K" fails before snapshot catalog inspection with exit 6 IDENTIFIER.
    case.execute("ALTER TABLE Orders ADD COLUMN k INTEGER; UPDATE Orders SET k = \"\u212a\"")
    sql_kelvin_col = 'select region, sum(amount) as revenue from orders where "\u212a" is not null group by region'
    case.queries(sql_kelvin_col, SIMPLE)
    assert case.reject(6, fact="orders.\u212a") == "old:1:57 IDENTIFIER\n"
    case.queries(SIMPLE, sql_kelvin_col)
    assert case.reject(6, fact="orders.\u212a") == "new:1:57 IDENTIFIER\n"
    case.queries(SIMPLE, SIMPLE)
    assert case.reject(2, fact="orders.\u212a") == "CONTRACT\n"


def test_mixed_case_ascii_and_unicode_literals_and_comments_supported(case):
    case.execute("""
        CREATE OR REPLACE TABLE Orders(
            ID INTEGER, CustomerID INTEGER, "Region" VARCHAR, Amount DECIMAL(12,2)
        );
        INSERT INTO Orders VALUES
            (1, 10, '\u212aelvin', 10.00),
            (2, 20, 'kelvin', 20.00),
            (3, 30, '\u0130zmir', 30.00),
            (4, 40, '\u017f', 40.00),
            (5, 50, 'caf\u00e9', 50.00);
        CREATE OR REPLACE TABLE Addresses(
            CustomerID INTEGER, Label VARCHAR, Updated TIMESTAMP, Priority INTEGER
        );
        INSERT INTO Addresses VALUES
            (10, '\u212aelvin', TIMESTAMP '2024-01-01 00:00:00', 1),
            (20, 'kelvin', TIMESTAMP '2024-01-01 00:00:00', 1),
            (30, '\u0130zmir', TIMESTAMP '2024-01-01 00:00:00', 1),
            (40, '\u017f', TIMESTAMP '2024-01-01 00:00:00', 1),
            (50, 'caf\u00e9', TIMESTAMP '2024-01-01 00:00:00', 1);
    """)
    missing = "".join(UNICODE_TOKEN_GAPS)
    old_sql = (
        "-- \u212a \u0130 \u017f leading comment\r\n"
        "WITH LatestAddr AS (\r\n"
        "  SELECT CustomerID, Label FROM Addresses AS Addr\r\n"
        "  WHERE Addr.Label <> '\u017f' AND Addr.Label <> 'caf\u00e9'\r\n"
        "  QUALIFY ROW_NUMBER() OVER (\r\n"
        "    PARTITION BY Addr.CustomerID ORDER BY Addr.Updated DESC, Addr.Priority\r\n"
        "  ) = 1\r\n"
        ")\r\n"
        f"/* \u212a \u0130 \u017f /* nested {missing} */ {missing} */\r\n"
        'SELECT Ord."Region", SUM(Ord.Amount) AS Revenue\r\n'
        "FROM Orders AS Ord\r\n"
        "LEFT JOIN LatestAddr AS Dim ON Ord.CustomerID = Dim.CustomerID\r\n"
        "WHERE Ord.\"Region\" <> '\u0130zmir'\r\n"
        f"  AND Ord.\"Region\" <> '{missing}'\r\n"
        f'GROUP BY Ord."Region" -- {missing}\r\n'
    )
    new_sql = old_sql.replace(f"<> '{missing}'", "<> '\u212aelvin'")
    case.queries(old_sql, old_sql)

    args = case.args()
    args.fact, args.by, args.measure = "Orders.ID", "Region", "Revenue"
    with snapshot(args) as snap:
        query = Query(old_sql, "old", snap, args)
        for s in query.sources:
            for offset, line, column in ((s.start, s.line, s.column), (s.end, s.end_line, s.end_column)):
                assert (line, column) == (old_sql[:offset].count("\n") + 1, len(old_sql[:offset].split("\n")[-1]) + 1)
            assert old_sql[s.start:s.end].strip() == old_sql[s.start:s.end] != ""

        def slices(kind):
            return [old_sql[s.start:s.end] for s in query.sources if s.kind == kind]

        assert slices("scan") == ["Addresses AS Addr", "Orders AS Ord", "LatestAddr AS Dim"]
        assert slices("projection") == ["CustomerID", "Label", 'Ord."Region"', "SUM(Ord.Amount) AS Revenue"]
        assert slices("expression") == ["SUM(Ord.Amount)"]
        assert slices("predicate") == [
            "Addr.Label <> '\u017f'",
            "Addr.Label <> 'caf\u00e9'",
            "Ord.\"Region\" <> '\u0130zmir'",
            f"Ord.\"Region\" <> '{missing}'",
        ]
        assert [p.test for p in query.filters["latestaddr"].values()] == ["<> '\u017f'", "<> 'caf\u00e9'"]
        assert [p.test for p in query.predicates] == ["<> '\u0130zmir'", f"<> '{missing}'"]
        expected_sources = [(*s[1:], old_sql[s.start:s.end]) for s in query.sources]

    # Identical self-comparison with mixed-case ASCII contract & Unicode literals/data/comments.
    run = case.cli("--by", "Region", "--measure", "Revenue", fact="Orders.ID", out=case.out)
    assert run.returncode == 0 and not run.stderr
    assert run.stdout.startswith("Phase 1 summary: identical\nCheck A: passed\n")
    assert "Group '\u212aelvin' 10.00 \u2192 10.00 (delta 0.00)\n" in run.stdout
    assert "Group 'kelvin' 20.00 \u2192 20.00 (delta 0.00)\n" in run.stdout
    assert "Group '\u017f' 40.00 \u2192 40.00 (delta 0.00)\n" in run.stdout
    assert "Group 'caf\u00e9' 50.00 \u2192 50.00 (delta 0.00)\n" in run.stdout
    assert "Check B: passed\nCheck C: passed\n" in run.stdout
    assert case.out.exists()
    with connect(str(case.out), read_only=True) as db:
        assert db.execute("SELECT * EXCLUDE (side, source_id) FROM sources WHERE side='old' ORDER BY source_id").fetchall() == expected_sources

    # Changing the Unicode literal predicate to exclude '\u212aelvin' (while keeping ASCII 'kelvin')
    # must detect exactly fact 1 and reconcile cleanly through replay and review inspection.
    diff_out = case.root / "diff_review.duckdb"
    case.queries(old_sql, new_sql)
    diff = case.cli("--by", "Region", "--measure", "Revenue", fact="Orders.ID", out=diff_out)
    assert diff.returncode == 1 and not diff.stderr
    assert "Group '\u212aelvin' 10.00 \u2192 absent (delta -10.00)\n" in diff.stdout
    assert "Group 'kelvin' 20.00 \u2192 20.00 (delta 0.00)\n" in diff.stdout
    assert "Gross 10.00\nChanged facts 1\n" in diff.stdout
    assert "Check B: passed\nCheck C: passed\n" in diff.stdout
    shown = case.show(1, review=diff_out)
    assert shown.returncode == 0 and not shown.stderr
    assert repr("Ord.\"Region\" <> '\u212aelvin'") in shown.stdout


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("cte_name,column", [
    ("\u212a", 6),
    *((f"k{char}", 7) for char in UNICODE_TOKEN_GAPS),
])
def test_unicode_cte_vs_base_table_offsetting_swap_rejected(case, threads, cte_name, column):
    case.execute("""
        CREATE OR REPLACE TABLE orders(id INTEGER, customer INTEGER, amount DECIMAL(12,2));
        INSERT INTO orders VALUES (1, 1, 100.00), (2, 2, 100.00);
        CREATE TABLE k(customer INTEGER, label VARCHAR);
        INSERT INTO k VALUES (1, 'East'), (2, 'West');
        CREATE TABLE alt(customer INTEGER, label VARCHAR);
        INSERT INTO alt VALUES (1, 'West'), (2, 'East');
    """)
    base_k_sql = (
        f"WITH {cte_name} AS (SELECT customer, label FROM alt)\n"
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o\n"
        "JOIN k d ON o.customer = d.customer\n"
        "GROUP BY d.label\n"
    )
    cte_sql = base_k_sql.replace("JOIN k d", f"JOIN {cte_name} d")
    ascii_alt_sql = (
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o\n"
        "JOIN alt d ON o.customer = d.customer\n"
        "GROUP BY d.label\n"
    )

    # Confirm in real DuckDB that grouped totals match identically while the two facts swap groups.
    with connect(str(case.db), read_only=True) as db:
        expected_totals = [("East", Decimal("100.00")), ("West", Decimal("100.00"))]
        assert db.execute(f"SELECT * FROM ({base_k_sql}) ORDER BY region").fetchall() == expected_totals
        assert db.execute(f"SELECT * FROM ({cte_sql}) ORDER BY region").fetchall() == expected_totals
        assert db.execute(
            f"WITH {cte_name} AS (SELECT customer, label FROM alt) "
            "SELECT o.id, b.label, c.label FROM orders o "
            "JOIN k b ON o.customer = b.customer "
            f"JOIN {cte_name} c ON o.customer = c.customer ORDER BY o.id"
        ).fetchall() == [(1, "East", "West"), (2, "West", "East")]

    # In the reported bypass, the valid old query and the CTE in new both read alt.
    # DuckDB reads k in new, so equal totals hide the two changed facts.
    case.queries(ascii_alt_sql, base_k_sql)
    assert case.reject(6, "--threads", str(threads)) == f"new:1:{column} IDENTIFIER\n"

    case.queries(base_k_sql, cte_sql)
    assert case.reject(6, "--threads", str(threads)) == f"old:1:{column} IDENTIFIER\n"


def test_query_binds_tokens_directly_to_sql(case):
    case.execute("""
        CREATE OR REPLACE TABLE orders(id INTEGER, customer INTEGER, amount DECIMAL(12,2));
        INSERT INTO orders VALUES (1, 1, 100.00), (2, 2, 100.00);
        CREATE TABLE k(customer INTEGER, label VARCHAR);
        INSERT INTO k VALUES (1, 'East'), (2, 'West');
        CREATE TABLE alt(customer INTEGER, label VARCHAR);
        INSERT INTO alt VALUES (1, 'West'), (2, 'East');
    """)
    ascii_sql = (
        "WITH K AS (SELECT customer, label FROM alt)\n"
        "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
        "FROM orders o\n"
        "JOIN k d ON o.customer = d.customer\n"
        "GROUP BY d.label\n"
    )
    kelvin_sql = ascii_sql.replace("WITH K ", "WITH \u212a ")
    case.queries(kelvin_sql, ascii_sql)
    ascii_lexed = tokenize_sql(ascii_sql, "old")
    with snapshot(case.args()) as snap:
        valid_old = Query(ascii_sql, "old", snap, case.args())
        valid_new = Query(ascii_sql, "new", snap, case.args())
        assert bind_query(valid_old).meta[0] == ascii_sql
        assert run_phase1(valid_old, prepare(valid_old), valid_new, prepare(valid_new)).identical

        with pytest.raises(TypeError):
            Query(kelvin_sql, "old", snap, case.args(), _lexed=ascii_lexed)  # type: ignore[call-arg]
        with pytest.raises(Fence, match=r"^old:1:6 IDENTIFIER$"):
            Query(kelvin_sql, "old", snap, case.args())
        with pytest.raises(Fence, match=r"^old:1:6 IDENTIFIER$"):
            parse_queries(kelvin_sql, ascii_sql, snap, case.args())


def test_single_quoted_duckdb_names_rejected_and_literals_preserved(case):
    case.execute("""
        CREATE TABLE "\u212a" (id INTEGER, customer INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO "\u212a" VALUES (1, 1, 'East', 10.00), (2, 2, 'West', 20.00);
        CREATE TABLE "bad table" (id INTEGER, customer INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO "bad table" VALUES (1, 1, 'East', 10.00), (2, 2, 'West', 20.00);
    """)

    # Queries accepted by real DuckDB where single-quoted / string-quoted tokens act as names.
    duckdb_name_cases = [
        # CTE positions
        ("1:6", (
            "WITH '\u212a' AS (SELECT customer, label FROM addresses)\n"
            "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
            'FROM orders o JOIN "\u212a" d ON o.customer = d.customer\n'
            "GROUP BY d.label"
        ), {}),
        ("1:6", (
            "WITH 'k' AS (SELECT customer, label FROM addresses)\n"
            "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
            "FROM orders o JOIN k d ON o.customer = d.customer\n"
            "GROUP BY d.label"
        ), {}),
        ("2:3", (
            "WITH a AS (SELECT customer, label FROM addresses),\n"
            "  '\u212a' AS (SELECT customer, label FROM addresses)\n"
            "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
            'FROM orders o JOIN "\u212a" d ON o.customer = d.customer\n'
            "GROUP BY d.label"
        ), {}),
        ("1:8", (
            "WITH d('\u212a', label) AS (SELECT customer, label FROM addresses)\n"
            "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
            'FROM orders o JOIN d ON o.customer = d."\u212a"\n'
            "GROUP BY d.label"
        ), {}),
        ("1:6", (
            "WITH $$k$$ AS (SELECT customer, label FROM addresses)\n"
            "SELECT d.label AS region, SUM(o.amount) AS revenue\n"
            "FROM orders o JOIN k d ON o.customer = d.customer\n"
            "GROUP BY d.label"
        ), {}),
        # Alias positions
        ("1:18", "SELECT region AS '\u212a', SUM(amount) AS revenue FROM orders GROUP BY region", {"by": "\u212a"}),
        ("1:18", "SELECT region AS 'region', SUM(amount) AS revenue FROM orders GROUP BY region", {}),
        ("1:18", "SELECT region AS 'bad col', SUM(amount) AS revenue FROM orders GROUP BY region", {"by": "bad col"}),
        ("1:31", "SELECT region, SUM(amount) AS '\u212a' FROM orders GROUP BY region", {"measure": "\u212a"}),
        ("1:54", "SELECT region, SUM(amount) AS revenue FROM orders AS '\u212a' GROUP BY region", {}),
        ("2:29", (
            "WITH dim AS (\n"
            "  SELECT customer, label AS '\u212a' FROM addresses\n"
            ")\n"
            'SELECT d."\u212a" AS region, SUM(o.amount) AS revenue\n'
            "FROM orders o JOIN dim d ON o.customer = d.customer\n"
            'GROUP BY d."\u212a"'
        ), {}),
        ("1:89", (
            "SELECT o.r AS region, SUM(o.a) AS revenue "
            "FROM (SELECT region, amount FROM orders) AS o('r', 'a') GROUP BY o.r"
        ), {}),
        # Physical table positions, including matching invalid --fact arguments
        ("1:44", "SELECT region, SUM(amount) AS revenue FROM '\u212a' GROUP BY region", {"fact": "\u212a.id"}),
        ("1:44", "SELECT region, SUM(amount) AS revenue FROM 'bad table' GROUP BY region", {"fact": "bad table.id"}),
        ("1:44", "SELECT region, SUM(amount) AS revenue FROM 'orders' GROUP BY region", {}),
        ("1:44", "SELECT region, SUM(amount) AS revenue FROM $$orders$$ GROUP BY region", {}),
        ("1:44", "SELECT region, SUM(amount) AS revenue FROM E'orders' GROUP BY region", {}),
        ("2:20", (
            "SELECT o.region, SUM(o.amount) AS revenue\n"
            "FROM orders o JOIN '\u212a' d ON o.customer = d.customer\n"
            "GROUP BY o.region"
        ), {}),
        ("2:31", (
            "SELECT o.region, SUM(o.amount) AS revenue\n"
            "FROM orders o LEFT OUTER JOIN '\u212a' d ON o.customer = d.customer\n"
            "GROUP BY o.region"
        ), {}),
        ("2:16", (
            "SELECT o.region, SUM(o.amount) AS revenue\n"
            "FROM orders o, '\u212a' d\n"
            "WHERE o.customer = d.customer\n"
            "GROUP BY o.region"
        ), {}),
        ("1:49", "SELECT region, SUM(amount) AS revenue FROM ONLY '\u212a' GROUP BY region", {"fact": "\u212a.id"}),
        ("1:81", (
            "SELECT o.region, SUM(o.amount) AS revenue "
            "FROM orders o JOIN addresses a USING ('customer') GROUP BY o.region"
        ), {}),
    ]

    with connect(str(case.db), read_only=True) as db:
        for _, sql, _ in duckdb_name_cases:
            assert db.execute(sql).fetchall() is not None

    for loc, sql, opts in duckdb_name_cases:
        extra: list[str] = []
        if "by" in opts:
            extra.extend(["--by", opts["by"]])
        if "measure" in opts:
            extra.extend(["--measure", opts["measure"]])
        fact = opts.get("fact", "orders.id")

        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        crlf_sql = sql.replace("\n", "\r\n")
        with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
            tokenize_sql(crlf_sql, "new")

        case.queries(sql, SIMPLE)
        assert case.reject(6, *extra, fact=fact) == f"old:{loc} IDENTIFIER\n"
        case.queries(SIMPLE, crlf_sql)
        assert case.reject(6, *extra, fact=fact) == f"new:{loc} IDENTIFIER\n"

    # Subquery single-quoted table name inside WHERE / EXISTS / ARRAY also fails with IDENTIFIER.
    for expected, bad_sql in (
        ("old:1:79 IDENTIFIER", "SELECT region, SUM(amount) AS revenue FROM orders WHERE id IN (SELECT id FROM '\u212a') GROUP BY region"),
        ("old:1:79 IDENTIFIER", "SELECT region, SUM(amount) AS revenue FROM orders WHERE EXISTS (SELECT 1 FROM '\u212a') GROUP BY region"),
        ("old:1:29 IDENTIFIER", "SELECT ARRAY(SELECT id FROM '\u212a')"),
    ):
        with pytest.raises(Fence, match=rf"^{expected}$"):
            tokenize_sql(bad_sql, "old")

    # Positive controls: Unicode and keyword-valued string literals remain valid string literals.
    literal_sql = (
        "SELECT region, SUM(amount) AS revenue FROM orders "
        "WHERE region <> '\u212a' AND region <> 'from' AND region <> 'as' "
        "AND region <> 'with' AND region <> 'join' GROUP BY region"
    )
    case.queries(literal_sql, literal_sql)
    run = case.cli()
    assert run.returncode == 0 and not run.stderr
    for non_name_sql in (
        "SELECT TRIM(BOTH ' ' FROM '\u212a') AS region, SUM(amount) AS revenue FROM orders GROUP BY region",
        "SELECT TRIM(FROM ' \u212a ') AS region, SUM(amount) AS revenue FROM orders GROUP BY region",
        "SELECT EXTRACT(YEAR FROM '2024-01-01') FROM orders",
        "SELECT '\u212a' AS region, SUM(amount) AS revenue FROM orders GROUP BY region",
    ):
        tokenize_sql(non_name_sql, "old")
        case.queries(non_name_sql, SIMPLE)
        assert "IDENTIFIER" not in case.reject(6)


def test_escaped_string_names_and_preceding_token_errors(case):
    case.execute("""
        CREATE OR REPLACE TABLE orders(id INTEGER, customer INTEGER, region VARCHAR, amount DECIMAL(12,2), "\u212a" INTEGER);
        INSERT INTO orders VALUES (1, 1, 'East', 10.00, 1), (2, 2, 'West', 20.00, 2);
        CREATE OR REPLACE TABLE addresses(customer INTEGER, label VARCHAR);
        INSERT INTO addresses VALUES (1, 'East'), (2, 'West');
    """)

    escaped_kelvin_alias = "select region, sum(amount) as E'\u212a\\'s' from orders group by region"
    escaped_lower_alias = "select region, sum(amount) as e'\u212a\\'s' from orders group by region"
    escaped_ascii_alias = "select region, sum(amount) as E'a\\'s' from orders group by region"
    escaped_cont_alias = "select region, sum(amount) as E'a'\n'\u212a\\'s' from orders group by region"
    with_kelvin_and_escaped = (
        'WITH "\u212a" AS (SELECT customer, label FROM addresses) '
        "SELECT d.label AS region, SUM(o.amount) AS revenue "
        'FROM orders o JOIN "\u212a" d ON o.customer = d.customer '
        "WHERE o.region <> E'it\\'s' GROUP BY d.label"
    )
    with_kelvin_and_unterminated = (
        'WITH "\u212a" AS (SELECT customer, label FROM addresses) '
        "SELECT d.label AS region, SUM(o.amount) AS revenue "
        'FROM orders o JOIN "\u212a" d ON o.customer = d.customer '
        "WHERE o.region <> E'it\\'s' AND o.region <> 'unterminated"
    )
    ascii_escaped_then_kelvin = (
        "select region, sum(amount) as revenue from orders "
        'where region <> E\'it\\\'s\' and "\u212a" > 0 group by region'
    )
    escaped_unicode_literal = (
        "select region, sum(amount) as revenue from orders "
        "where region <> E'a\\'\u212a' group by region"
    )

    with connect(str(case.db), read_only=True) as db:
        for executable in (
            escaped_kelvin_alias,
            escaped_lower_alias,
            escaped_ascii_alias,
            escaped_cont_alias,
            with_kelvin_and_escaped,
            ascii_escaped_then_kelvin,
            escaped_unicode_literal,
        ):
            assert db.execute(executable).fetchall() is not None

    for loc, sql, extra in (
        ("1:31", escaped_kelvin_alias, []),
        ("1:31", escaped_kelvin_alias, ["--measure", "\u212a's"]),
        ("1:31", escaped_lower_alias, ["--measure", "\u212a's"]),
        ("1:31", escaped_ascii_alias, []),
        ("1:31", escaped_ascii_alias, ["--measure", "a's"]),
        ("1:31", escaped_cont_alias, ["--measure", "a\u212a's"]),
        ("1:6", with_kelvin_and_escaped, []),
        ("1:6", with_kelvin_and_unterminated, []),
        ("1:80", ascii_escaped_then_kelvin, []),
        ("1:67", escaped_unicode_literal, []),
    ):
        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        crlf_sql = sql.replace("\n", "\r\n")
        with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
            tokenize_sql(crlf_sql, "new")
        case.queries(sql, SIMPLE)
        assert case.reject(6, *extra) == f"old:{loc} IDENTIFIER\n"
        case.queries(SIMPLE, crlf_sql)
        assert case.reject(6, *extra) == f"new:{loc} IDENTIFIER\n"


def test_prefix_aliases_and_contextual_keywords_duckdb_sweep(case):
    case.execute("""
        CREATE TABLE "\u212a" (id INTEGER, customer INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO "\u212a" VALUES (1, 1, 'East', 10.00), (2, 2, 'West', 20.00);
    """)

    prefix_sql = "select region, sum(amount) as revenue from o: '\u212a' group by region"
    set_alias_sql = "select region, sum(amount) as revenue from orders set('\u212a', customer, region, amount) group by region"
    values_alias_sql = "select region, sum(amount) as revenue from orders values('\u212a', customer, region, amount) group by region"
    duckdb_cases = [
        ("1:47", prefix_sql, "orders.id"),
        ("1:47", prefix_sql, "\u212a.id"),
        ("1:52", "select region, sum(amount) as revenue from o: ONLY '\u212a' group by region", "\u212a.id"),
        ("1:49", "select region, sum(amount) as revenue from set: '\u212a' group by region", "\u212a.id"),
        ("1:48", "select o.region, sum(o.amount) as revenue from 'o': orders group by o.region", "orders.id"),
        ("2:23", (
            "select o.region, sum(o.amount) as revenue\n"
            "from orders o join d: '\u212a' on o.customer = d.customer\n"
            "group by o.region"
        ), "orders.id"),
        ("2:19", (
            "select o.region, sum(o.amount) as revenue\n"
            "from orders o, d: '\u212a'\n"
            "where o.customer = d.customer\n"
            "group by o.region"
        ), "orders.id"),
        ("1:52", "select o.region, sum(o.amount) as revenue from (o: '\u212a' cross join addresses a) group by o.region", "orders.id"),
        ("1:55", set_alias_sql, "orders.id"),
        ("1:58", values_alias_sql, "orders.id"),
    ]
    with connect(str(case.db), read_only=True) as db:
        for _, sql, _ in duckdb_cases:
            assert db.execute(sql).fetchall() is not None

        # Sweep all DuckDB keywords in real DuckDB for contextual aliases and prefix aliases.
        keywords = [row[0] for row in db.execute("SELECT keyword_name FROM duckdb_keywords() ORDER BY keyword_name").fetchall()]
        alias_checked = 0
        prefix_checked = 0
        for kw in keywords:
            alias_sql = f"SELECT * FROM orders {kw}('\u212a')"
            try:
                db.execute(alias_sql).fetchall()
            except duckdb.Error:
                pass
            else:
                alias_checked += 1
                col = alias_sql.index("'\u212a'") + 1
                with pytest.raises(Fence, match=rf"^old:1:{col} IDENTIFIER$"):
                    tokenize_sql(alias_sql, "old")

            kw_prefix_sql = f"SELECT * FROM {kw}: '\u212a'"
            try:
                db.execute(kw_prefix_sql).fetchall()
            except duckdb.Error:
                pass
            else:
                prefix_checked += 1
                col = kw_prefix_sql.index("'\u212a'") + 1
                with pytest.raises(Fence, match=rf"^old:1:{col} IDENTIFIER$"):
                    tokenize_sql(kw_prefix_sql, "old")
        assert alias_checked > 300 and prefix_checked > 300

    for loc, sql, fact in duckdb_cases:
        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        crlf_sql = sql.replace("\n", "\r\n")
        with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
            tokenize_sql(crlf_sql, "new")
        case.queries(sql, SIMPLE)
        assert case.reject(6, fact=fact) == f"old:{loc} IDENTIFIER\n"
        case.queries(SIMPLE, crlf_sql)
        assert case.reject(6, fact=fact) == f"new:{loc} IDENTIFIER\n"

    # Non-executable quoted-name syntax rejected lexically as IDENTIFIER.
    for expected, bad_sql in (
        ("old:1:8 IDENTIFIER", "select '\u212a': region, sum(amount) as revenue from orders group by region"),
        ("old:1:56 IDENTIFIER", "select region, sum(amount) as revenue from orders semi('\u212a') group by region"),
        ("old:1:81 IDENTIFIER", "select region, sum(amount) as revenue from (values (1, '\u212a'), (2, 'b')) as t(id, '\u212a') group by region"),
    ):
        with pytest.raises(Fence, match=rf"^{expected}$"):
            tokenize_sql(bad_sql, "old")

    # Executable grammar stays bounded: ASCII prefix aliases, contextual alias column lists,
    # parenthesized/struct/cast Unicode literals, and VALUES subqueries remain fenced without IDENTIFIER.
    for expected, fenced_sql in (
        ("old:1:44 SCAN", "select region, sum(amount) as revenue from o: orders group by region"),
        ("old:1:54 GRAMMAR", "select region, sum(amount) as revenue from orders set(a) group by region"),
        ("old:1:57 GRAMMAR", "select region, sum(amount) as revenue from orders where ('\u212a' = region) group by region"),
        ("old:1:8 GRAMMAR", "select {'\u212a': region}, sum(amount) as revenue from orders group by region"),
        ("old:1:70 GRAMMAR", "select region, sum(amount) as revenue from orders where region <> '\u212a'::varchar group by region"),
        ("old:1:44 GRAMMAR", "select region, sum(amount) as revenue from (values (1, '\u212a'), (2, 'b')) as t(id, region) group by region"),
    ):
        tokenize_sql(fenced_sql, "old")
        case.queries(fenced_sql, SIMPLE)
        assert case.reject(6) == f"{expected}\n"


def test_large_lf_only_comments_with_dollar_literal(case, record_property):
    prefix = "-- comment line without carriage return\n" * 40_000
    sql_literal = prefix + "select region, sum(amount) as revenue from orders where region <> '$' group by region"
    t0 = time.perf_counter()
    assert _find_dollar_identifier(sql_literal) is None
    record_property("large_comment_dollar_literal_seconds", time.perf_counter() - t0)

    sql_ident = prefix + "select region, sum(amount) as revenue from orders where bad$key is not null group by region"
    expected_offset = sql_ident.index("bad$key")
    t0 = time.perf_counter()
    assert _find_dollar_identifier(sql_ident) == expected_offset
    record_property("large_comment_dollar_ident_seconds", time.perf_counter() - t0)

    small_prefix = "-- comment line\n" * 5_000
    valid_sql = small_prefix + "select region, sum(amount) as revenue from orders where region <> '$' group by region"
    with snapshot(case.args()) as snap:
        query = Query(valid_sql, "old", snap, case.args())
        assert query.predicates[0].test == "<> '$'"
        assert snap.db.execute(query.sql).fetchall()
    case.queries(valid_sql, valid_sql)
    run = case.cli()
    assert run.returncode == 0 and not run.stderr

    bad_sql = small_prefix + "select region, sum(amount) as revenue from orders where bad$key is not null group by region"
    case.queries(bad_sql, SIMPLE)
    assert case.reject(6) == "old:5001:57 IDENTIFIER\n"


def test_unicode_comments_inside_multiword_keywords(case):
    case.execute("update addresses set label = 'E' where priority = 1")
    simple_variants = [
        "select region, sum(amount) as revenue from orders group /* \u212a */ by region",
        "select region, sum(amount) as revenue from orders group/* \u212a */by region",
        "select region, sum(amount) as revenue from orders group -- \u212a\n by region",
        "select region, sum(amount) as revenue from orders group -- \u212a\r\n by region",
        "select region, sum(amount) as revenue from orders group /* a /* \u212a */ b */ by region",
    ]
    with connect(str(case.db), read_only=True) as db:
        for sql in simple_variants:
            assert db.execute(sql).fetchall()
    for sql in simple_variants:
        case.queries(sql, sql)
        run = case.cli()
        assert run.returncode == 0 and not run.stderr

    full_sql = (
        "WITH latest AS (\r\n"
        "  SELECT * FROM addresses AS a\r\n"
        "  WHERE a.priority > 0\r\n"
        "  QUALIFY ROW_NUMBER() OVER (\r\n"
        "    PARTITION /* \u212a */ BY a.customer\r\n"
        "    ORDER /* \u0130 */ BY a.updated DESC NULLS /* \u017f */ FIRST, a.priority\r\n"
        "  ) = 1\r\n"
        ")\r\n"
        "SELECT d.label AS region, SUM(o.quantity * d.price) AS revenue\r\n"
        "FROM orders o\r\n"
        "LEFT /* \u212a */ OUTER /* \u0130 */ JOIN latest AS d ON o.customer = d.customer\r\n"
        "WHERE o.id IS /* \u017f */ NOT /* \u212a */ NULL\r\n"
        "GROUP /* \u212a */ BY d.label;\r\n"
    )
    with snapshot(case.args()) as snap:
        assert snap.db.execute(full_sql).fetchall()
        query = Query(full_sql, "old", snap, case.args())
        assert isinstance(query.tree, sqlglot.exp.Select)
        for s in query.sources:
            for offset, line, column in ((s.start, s.line, s.column), (s.end, s.end_line, s.end_column)):
                assert (line, column) == (full_sql[:offset].count("\n") + 1, len(full_sql[:offset].split("\n")[-1]) + 1)
            assert full_sql[s.start:s.end].strip() == full_sql[s.start:s.end] != ""

        def slices(kind):
            return [full_sql[s.start:s.end] for s in query.sources if s.kind == kind]

        assert slices("order") == ["ORDER /* \u0130 */ BY a.updated DESC NULLS /* \u017f */ FIRST, a.priority"]
        assert slices("qualify") == [full_sql[full_sql.index("QUALIFY"):full_sql.index("= 1") + 3]]
        assert slices("join") == ["LEFT /* \u212a */ OUTER /* \u0130 */ JOIN latest AS d ON o.customer = d.customer"]
        assert slices("predicate") == ["a.priority > 0", "o.id IS /* \u017f */ NOT /* \u212a */ NULL"]
        expected_sources = [(*s[1:], full_sql[s.start:s.end]) for s in query.sources]

    case.queries(full_sql, full_sql)
    run = case.cli(out=case.out)
    assert run.returncode == 0 and not run.stderr
    assert run.stdout.startswith("Phase 1 summary: identical\nCheck A: passed\n")
    assert "Check B: passed\nCheck C: passed\n" in run.stdout
    with connect(str(case.out), read_only=True) as db:
        assert db.execute(
            "SELECT * EXCLUDE (side, source_id) FROM sources WHERE side='old' ORDER BY source_id"
        ).fetchall() == expected_sources

    # Also verify changed-fact diff and `tieout show` inspect the original multiword-comment spans cleanly.
    diff_out = case.root / "multiword_diff.duckdb"
    alt_sql = full_sql.replace("a.priority\r\n", "a.priority DESC\r\n")
    case.queries(full_sql, alt_sql)
    diff = case.cli(out=diff_out)
    assert diff.returncode == 1 and not diff.stderr
    assert "Check A: passed\n" in diff.stdout and "Check B: passed\nCheck C: passed\n" in diff.stdout
    shown = case.show(10, review=diff_out)
    assert shown.returncode == 0 and not shown.stderr
    assert "ORDER /* \u0130 */ BY a.updated DESC NULLS /* \u017f */ FIRST, a.priority" in shown.stdout


def test_qualified_clause_keywords_in_on_clause_and_contract_precedence(case):
    clause_keywords = (
        "order", "group", "where", "select", "having", "qualify",
        "limit", "offset", "fetch", "window", "union", "intersect", "except",
    )
    cols = ", ".join(f'"{kw}" INTEGER' for kw in clause_keywords)
    vals = ", ".join("1" for _ in clause_keywords)
    case.execute(f"""
        CREATE OR REPLACE TABLE orders(
            id INTEGER, customer INTEGER, region VARCHAR, amount DECIMAL(12,2), {cols}
        );
        INSERT INTO orders VALUES
            (1, 1, 'East', 10.00, {vals}),
            (2, 1, 'West', 20.00, {vals});
        CREATE TABLE k(customerid INTEGER);
        INSERT INTO k VALUES (1);
        CREATE TABLE "\u212a"(id INTEGER, customer INTEGER);
        INSERT INTO "\u212a" VALUES (1, 1);
    """)

    order_sql = (
        "SELECT o.region, sum(o.amount) AS revenue "
        "FROM orders o JOIN k d ON o.order=d.customerid, '\u212a' t "
        "GROUP BY o.region"
    )
    multiline_order_sql = (
        "SELECT o.region, sum(o.amount) AS revenue\r\n"
        "FROM orders o JOIN k d ON o.order=d.customerid,\r\n"
        "  '\u212a' t\r\n"
        "GROUP BY o.region"
    )
    queries_to_verify = [
        ("1:91", order_sql),
        ("3:3", multiline_order_sql),
    ]
    for kw in clause_keywords:
        lhs_sql = (
            "SELECT o.region, sum(o.amount) AS revenue "
            f"FROM orders o JOIN k d ON o.{kw}=d.customerid, '\u212a' t GROUP BY o.region"
        )
        rhs_sql = (
            "SELECT o.region, sum(o.amount) AS revenue "
            f"FROM orders o JOIN k d ON d.customerid=o.{kw}, '\u212a' t GROUP BY o.region"
        )
        prefix_sql = (
            "SELECT o.region, sum(o.amount) AS revenue "
            f"FROM orders o JOIN k d ON o.{kw}=d.customerid, t: '\u212a' GROUP BY o.region"
        )
        join_sql = (
            "SELECT o.region, sum(o.amount) AS revenue "
            f"FROM orders o JOIN k d ON o.{kw}=d.customerid "
            "LEFT JOIN '\u212a' t ON o.id=t.id GROUP BY o.region"
        )
        for sql in (lhs_sql, rhs_sql, prefix_sql, join_sql):
            queries_to_verify.append((f"1:{sql.index(chr(0x212a))}", sql))

    with connect(str(case.db), read_only=True) as db:
        for _, sql in queries_to_verify:
            assert db.execute(sql).fetchall() is not None

    for loc, sql in queries_to_verify:
        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "new")

    # Installed CLI checks, including invalid --fact precedence and no artifact emission.
    for loc, sql in (
        ("1:91", order_sql),
        ("3:3", multiline_order_sql),
        (f"1:{queries_to_verify[2][1].index(chr(0x212a))}", queries_to_verify[2][1]),
        (f"1:{queries_to_verify[6][1].index(chr(0x212a))}", queries_to_verify[6][1]),
    ):
        for fact_arg in ("orders.id", "orders.\u212a", "\u212a.id", "orders.bad col"):
            case.queries(sql, SIMPLE)
            assert case.reject(6, fact=fact_arg) == f"old:{loc} IDENTIFIER\n"
            case.queries(SIMPLE, sql)
            assert case.reject(6, fact=fact_arg) == f"new:{loc} IDENTIFIER\n"

    # Positive control: qualified keyword in ON followed by ordinary WHERE literal keeps GRAMMAR fence.
    fenced_sql = (
        "SELECT o.region, sum(o.amount) AS revenue "
        "FROM orders o JOIN k d ON o.order=d.customerid "
        "WHERE o.region <> '\u212a' GROUP BY o.region"
    )
    with connect(str(case.db), read_only=True) as db:
        assert db.execute(fenced_sql).fetchall() is not None
    tokenize_sql(fenced_sql, "old")
    case.queries(fenced_sql, SIMPLE)
    assert case.reject(6) == "old:1:69 GRAMMAR\n"


def test_is_distinct_from_preserves_literals_and_fences_grammar(case):
    case.execute("""
        CREATE OR REPLACE TABLE orders(
            id INTEGER, region VARCHAR, amount DECIMAL(12,2), "distinct" VARCHAR, "\u212a" INTEGER
        );
        INSERT INTO orders VALUES (1, 'East', 10.00, 'East', 1), (2, 'West', 20.00, 'West', 2);
        CREATE TABLE "\u212a"(id INTEGER, region VARCHAR, amount DECIMAL(12,2), "distinct" VARCHAR);
        INSERT INTO "\u212a" VALUES (1, 'East', 10.00, 'East');
    """)

    ident_cases = [
        (
            "1:92",
            'select region, sum(amount) as revenue from orders where region IS DISTINCT FROM \'East\' AND "\u212a" = 1 group by region',
        ),
        (
            "1:96",
            'select region, sum(amount) as revenue from orders where region IS NOT DISTINCT FROM \'East\' AND "\u212a" = 1 group by region',
        ),
        (
            "1:89",
            'select region, sum(amount) as revenue from orders where region IS DISTINCT FROM \'\u212a\' AND "\u212a" = 1 group by region',
        ),
        (
            "1:93",
            'select region, sum(amount) as revenue from orders where region IS NOT DISTINCT FROM \'\u212a\' AND "\u212a" = 1 group by region',
        ),
        (
            "1:97",
            "select region, sum(amount) as revenue from orders where region IS NOT DISTINCT FROM '\u0130zmir' AND \u212a = 1 group by region",
        ),
        (
            "1:94",
            'select region, sum(amount) as revenue from orders where (region IS DISTINCT FROM \'East\') AND "\u212a" = 1 group by region',
        ),
        (
            "1:120",
            'select region, sum(amount) as revenue from orders where region IS /* \u212a */ NOT /* \u0130 */ DISTINCT /* \u017f */ FROM \'East\' AND "\u212a" = 1 group by region',
        ),
        (
            "3:7",
            (
                "select region, sum(amount) as revenue\r\n"
                "from orders where region IS DISTINCT FROM '\u212a'\r\n"
                '  AND "\u212a" = 1\r\n'
                "group by region"
            ),
        ),
        # Genuine FROM-clause string-quoted tables after IS DISTINCT FROM or a column/alias named distinct still fail.
        (
            "1:101",
            "select region, sum(amount) as revenue from orders where region IS DISTINCT FROM (select region from '\u212a' limit 1) group by region",
        ),
        (
            "1:79",
            "select region, sum(amount) as revenue from orders where id in (select id from '\u212a' where region IS DISTINCT FROM 'East') group by region",
        ),
        (
            "1:44",
            "select region IS DISTINCT FROM 'East' from '\u212a'",
        ),
        (
            "1:24",
            "select o.distinct from '\u212a' o",
        ),
        (
            "1:28",
            "select id as distinct from '\u212a'",
        ),
    ]

    with connect(str(case.db), read_only=True) as db:
        for _, sql in ident_cases:
            assert db.execute(sql).fetchall() is not None

    for loc, sql in ident_cases:
        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        crlf_sql = sql.replace("\n", "\r\n") if "\r\n" not in sql else sql
        with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
            tokenize_sql(crlf_sql, "new")

    for loc, sql in ident_cases[:4] + [ident_cases[7], ident_cases[8]]:
        for fact_arg in ("orders.id", "orders.\u212a"):
            case.queries(sql, SIMPLE)
            assert case.reject(6, fact=fact_arg) == f"old:{loc} IDENTIFIER\n"
            case.queries(SIMPLE, sql)
            assert case.reject(6, fact=fact_arg) == f"new:{loc} IDENTIFIER\n"

    # Without an invalid identifier, IS [NOT] DISTINCT FROM preserves the GRAMMAR fence (never IDENTIFIER).
    fenced_cases = (
        "select region, sum(amount) as revenue from orders where region IS DISTINCT FROM 'East' group by region",
        "select region, sum(amount) as revenue from orders where region IS NOT DISTINCT FROM 'East' group by region",
        "select region, sum(amount) as revenue from orders where region IS DISTINCT FROM '\u212a' group by region",
        "select region, sum(amount) as revenue from orders where region IS NOT DISTINCT FROM '\u212a' group by region",
        "select region, sum(amount) as revenue from orders where orders.distinct IS DISTINCT FROM '\u212a' group by region",
    )
    with connect(str(case.db), read_only=True) as db:
        for sql in fenced_cases:
            assert db.execute(sql).fetchall() is not None
    for sql in fenced_cases:
        tokenize_sql(sql, "old")
        case.queries(sql, SIMPLE)
        err = case.reject(6)
        assert err.endswith(" GRAMMAR\n") and "IDENTIFIER" not in err


def test_star_modifiers_exclude_rename_replace_identifiers_and_grammar_fence(case):
    case.execute("""
        CREATE TABLE alt(id INTEGER, "\u212a" INTEGER, a INTEGER, b INTEGER, s VARCHAR);
        INSERT INTO alt VALUES (1, 2, 3, 4, 'East');
        CREATE TABLE "\u212a"(id INTEGER, a INTEGER, b INTEGER);
        INSERT INTO "\u212a" VALUES (1, 2, 3);
    """)

    def wrap(cte_select: str) -> str:
        return f"WITH d AS ({cte_select}) SELECT region, sum(amount) AS revenue FROM orders GROUP BY region"

    ident_cases = [
        # Exact reviewer repros for EXCLUDE and RENAME (parenthesized and unparenthesized)
        ("1:30", wrap("SELECT * EXCLUDE ('\u212a') FROM alt")),
        ("1:29", wrap("SELECT * EXCLUDE '\u212a' FROM alt")),
        ("1:33", wrap("SELECT * EXCLUDE (a, '\u212a') FROM alt")),
        ("1:34", wrap("SELECT * EXCLUDE (alt.'\u212a') FROM alt")),
        ("1:33", wrap("SELECT * EXCLUDE alt.'\u212a' FROM alt")),
        ("1:34", wrap("SELECT alt.* EXCLUDE ('\u212a') FROM alt")),
        ("1:33", wrap("SELECT alt.* EXCLUDE '\u212a' FROM alt")),
        ("1:30", wrap("SELECT * EXCLUDE ('a') FROM alt")),
        ("1:29", wrap("SELECT * EXCLUDE 'a' FROM alt")),
        ("1:30", wrap("SELECT * EXCLUDE (E'a') FROM alt")),
        ("1:30", wrap("SELECT * EXCLUDE ($$a$$) FROM alt")),
        ("1:29", wrap("SELECT * RENAME ('\u212a' AS unused) FROM alt")),
        ("1:28", wrap("SELECT * RENAME '\u212a' AS unused FROM alt")),
        ("1:38", wrap("SELECT * RENAME (a AS a2, '\u212a' AS unused) FROM alt")),
        ("1:33", wrap("SELECT * RENAME (alt.'\u212a' AS unused) FROM alt")),
        ("1:32", wrap("SELECT * RENAME alt.'\u212a' AS unused FROM alt")),
        ("1:33", wrap("SELECT alt.* RENAME ('\u212a' AS unused) FROM alt")),
        ("1:32", wrap("SELECT alt.* RENAME '\u212a' AS unused FROM alt")),
        ("1:29", wrap("SELECT * RENAME ('a' AS unused) FROM alt")),
        ("1:28", wrap("SELECT * RENAME 'a' AS unused FROM alt")),
        # Chained modifiers (REPLACE string literals must be skipped while later RENAME names are caught)
        ("1:41", wrap("SELECT * EXCLUDE (a) RENAME ('\u212a' AS unused) FROM alt")),
        ("1:38", wrap("SELECT * EXCLUDE a RENAME '\u212a' AS unused FROM alt")),
        ("1:48", wrap("SELECT * REPLACE ('\u212a' AS s) RENAME ('\u212a' AS unused) FROM alt")),
        ("1:45", wrap("SELECT * REPLACE '\u212a' AS s RENAME '\u212a' AS unused FROM alt")),
        ("1:50", wrap("SELECT * REPLACE (1 + 2) AS a RENAME ('\u212a' AS unused) FROM alt")),
        ("1:58", wrap("SELECT * EXCLUDE a REPLACE ('\u212a' AS s) RENAME ('\u212a' AS unused) FROM alt")),
        # COLUMNS(* ...), DISTINCT ON (...) *, ORDER BY *
        ("1:38", wrap("SELECT COLUMNS(* EXCLUDE ('\u212a')) FROM alt")),
        ("1:37", wrap("SELECT COLUMNS(* RENAME ('\u212a' AS unused)) FROM alt")),
        ("1:47", wrap("SELECT DISTINCT ON (id) * EXCLUDE ('\u212a') FROM alt")),
        ("1:51", wrap("SELECT id FROM alt ORDER BY * EXCLUDE ('\u212a')")),
        # Multiline CRLF coordinates
        (
            "3:12",
            (
                "WITH d AS (\r\n"
                "  SELECT *\r\n"
                "  EXCLUDE ('\u212a') FROM alt\r\n"
                ")\r\n"
                "SELECT region, sum(amount) AS revenue FROM orders GROUP BY region"
            ),
        ),
        (
            "3:11",
            (
                "WITH d AS (\r\n"
                "  SELECT *\r\n"
                "  RENAME ('\u212a' AS unused) FROM alt\r\n"
                ")\r\n"
                "SELECT region, sum(amount) AS revenue FROM orders GROUP BY region"
            ),
        ),
    ]

    with connect(str(case.db), read_only=True) as db:
        for _, sql in ident_cases:
            assert db.execute(sql).fetchall() is not None

    for loc, sql in ident_cases:
        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        crlf_sql = sql.replace("\n", "\r\n") if "\r\n" not in sql else sql
        with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
            tokenize_sql(crlf_sql, "new")

    cli_subset = [
        ident_cases[0],   # EXCLUDE ('K')
        ident_cases[1],   # EXCLUDE 'K'
        ident_cases[11],  # RENAME ('K' AS unused)
        ident_cases[12],  # RENAME 'K' AS unused
        ident_cases[22],  # REPLACE ('K' AS s) RENAME ('K' AS unused)
        ident_cases[26],  # COLUMNS(* EXCLUDE ('K'))
        ident_cases[30],  # CRLF EXCLUDE
        ident_cases[31],  # CRLF RENAME
    ]
    for loc, sql in cli_subset:
        for fact_arg in ("orders.id", "orders.\u212a"):
            case.queries(sql, SIMPLE)
            assert case.reject(6, fact=fact_arg) == f"old:{loc} IDENTIFIER\n"
            case.queries(SIMPLE, sql)
            assert case.reject(6, fact=fact_arg) == f"new:{loc} IDENTIFIER\n"

    # ASCII star modifiers and Unicode literals in REPLACE or subsequent projections stay outside
    # the executable grammar (PROJECTION fence, never IDENTIFIER).
    fenced_star_cases = (
        wrap("SELECT * EXCLUDE (a) FROM alt"),
        wrap("SELECT * EXCLUDE a FROM alt"),
        wrap("SELECT * RENAME (a AS unused) FROM alt"),
        wrap("SELECT * RENAME a AS unused FROM alt"),
        wrap("SELECT * REPLACE ('\u212a' AS s) FROM alt"),
        wrap("SELECT * REPLACE '\u212a' AS s FROM alt"),
        wrap("SELECT * EXCLUDE (a), '\u212a' AS x FROM alt"),
        wrap("SELECT * EXCLUDE a, '\u212a' AS x FROM alt"),
        wrap("SELECT * RENAME (a AS a2), '\u212a' AS x FROM alt"),
        wrap("SELECT * RENAME a AS a2, '\u212a' AS x FROM alt"),
    )
    with connect(str(case.db), read_only=True) as db:
        for sql in fenced_star_cases:
            assert db.execute(sql).fetchall() is not None
    for sql in fenced_star_cases:
        tokenize_sql(sql, "old")
        case.queries(sql, SIMPLE)
        assert case.reject(6) == "old:1:21 PROJECTION\n"


def test_prefix_alias_star_modifiers_and_contract_precedence(case):
    case.execute("""
        CREATE TABLE alt(id INTEGER, "\u212a" INTEGER, a INTEGER, b INTEGER, s VARCHAR);
        INSERT INTO alt VALUES (1, 2, 3, 4, 'East');
    """)

    def wrap(cte_select: str) -> str:
        return f"WITH d AS ({cte_select}) select region, sum(amount) as revenue from orders group by region"

    ident_cases = [
        # Exact reviewer reproductions for prefix-aliased star EXCLUDE and RENAME
        ("1:33", wrap("SELECT x: * EXCLUDE ('\u212a') FROM alt")),
        ("1:32", wrap("SELECT x: * EXCLUDE '\u212a' FROM alt")),
        ("1:32", wrap("SELECT x: * RENAME ('\u212a' AS unused) FROM alt")),
        ("1:31", wrap("SELECT x: * RENAME '\u212a' AS unused FROM alt")),
        # Chained modifiers, qualified/ASCII/E-string/dollar-quoted names, comments, DISTINCT ON
        ("1:44", wrap("SELECT x: * EXCLUDE (a) RENAME ('\u212a' AS unused) FROM alt")),
        ("1:41", wrap("SELECT x: * EXCLUDE a RENAME '\u212a' AS unused FROM alt")),
        ("1:51", wrap("SELECT x: * REPLACE ('\u212a' AS s) RENAME ('\u212a' AS unused) FROM alt")),
        ("1:48", wrap("SELECT x: * REPLACE '\u212a' AS s RENAME '\u212a' AS unused FROM alt")),
        ("1:61", wrap("SELECT x: * EXCLUDE a REPLACE ('\u212a' AS s) RENAME ('\u212a' AS unused) FROM alt")),
        ("1:37", wrap("SELECT x: * EXCLUDE (alt.'\u212a') FROM alt")),
        ("1:36", wrap("SELECT x: * RENAME (alt.'\u212a' AS unused) FROM alt")),
        ("1:33", wrap("SELECT x: * EXCLUDE ('a') FROM alt")),
        ("1:32", wrap("SELECT x: * RENAME ('a' AS unused) FROM alt")),
        ("1:33", wrap("SELECT x: * EXCLUDE (E'a') FROM alt")),
        ("1:32", wrap("SELECT x: * RENAME ($$a$$ AS unused) FROM alt")),
        ("1:35", wrap('SELECT "x": * EXCLUDE (\'\u212a\') FROM alt')),
        ("1:32", wrap("SELECT x:* EXCLUDE ('\u212a') FROM alt")),
        ("1:31", wrap("SELECT x:* RENAME ('\u212a' AS unused) FROM alt")),
        ("1:50", wrap("SELECT x /* \u212a */ : /* \u0130 */ * EXCLUDE ('\u212a') FROM alt")),
        ("1:50", wrap("SELECT DISTINCT ON (id) x: * EXCLUDE ('\u212a') FROM alt")),
        ("1:49", wrap("SELECT DISTINCT ON (id) x: * RENAME ('\u212a' AS unused) FROM alt")),
        ("1:55", wrap("SELECT * REPLACE ('\u212a' AS s), y: * EXCLUDE ('\u212a') FROM alt")),
        ("1:54", wrap("SELECT * REPLACE ('\u212a' AS s), y: * RENAME ('\u212a' AS unused) FROM alt")),
        ("1:39", wrap("SELECT replace: * EXCLUDE ('\u212a') FROM alt")),
        ("1:37", wrap("SELECT rename: * RENAME ('\u212a' AS unused) FROM alt")),
        # Multiline CRLF coordinates
        (
            "3:14",
            (
                "WITH d AS (\r\n"
                "  SELECT x:\r\n"
                "  * EXCLUDE ('\u212a') FROM alt\r\n"
                ")\r\n"
                "select region, sum(amount) as revenue from orders group by region"
            ),
        ),
        (
            "3:13",
            (
                "WITH d AS (\r\n"
                "  SELECT x:\r\n"
                "  * RENAME ('\u212a' AS unused) FROM alt\r\n"
                ")\r\n"
                "select region, sum(amount) as revenue from orders group by region"
            ),
        ),
    ]

    with connect(str(case.db), read_only=True) as db:
        for _, sql in ident_cases:
            assert db.execute(sql).fetchall() is not None

        # Sweep DuckDB keywords as projection prefix aliases before star modifiers.
        keywords = [
            row[0] for row in db.execute("SELECT keyword_name FROM duckdb_keywords() ORDER BY keyword_name").fetchall()
        ]
        excl_checked = 0
        rename_checked = 0
        for kw in keywords:
            excl_sql = f"SELECT {kw}: * EXCLUDE ('\u212a') FROM alt"
            try:
                db.execute(excl_sql).fetchall()
            except duckdb.Error:
                pass
            else:
                excl_checked += 1
                col = excl_sql.index("'\u212a'") + 1
                with pytest.raises(Fence, match=rf"^old:1:{col} IDENTIFIER$"):
                    tokenize_sql(excl_sql, "old")

                ren_sql = f"SELECT {kw}: * RENAME ('\u212a' AS unused) FROM alt"
                assert db.execute(ren_sql).fetchall() is not None
                rename_checked += 1
                ren_col = ren_sql.index("'\u212a'") + 1
                with pytest.raises(Fence, match=rf"^old:1:{ren_col} IDENTIFIER$"):
                    tokenize_sql(ren_sql, "old")

                pos_sql = f"SELECT {kw}: * REPLACE ('\u212a' AS s) FROM alt"
                assert db.execute(pos_sql).fetchall() is not None
                tokenize_sql(pos_sql, "old")
        assert excl_checked > 300 and rename_checked == excl_checked

    for loc, sql in ident_cases:
        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        crlf_sql = sql.replace("\n", "\r\n") if "\r\n" not in sql else sql
        with pytest.raises(Fence, match=rf"^new:{loc} IDENTIFIER$"):
            tokenize_sql(crlf_sql, "new")

    # Installed-CLI regressions for both forms, both sides, invalid --fact precedence, and absent --out artifact.
    cli_subset = [
        ident_cases[0],   # SELECT x: * EXCLUDE ('K')
        ident_cases[1],   # SELECT x: * EXCLUDE 'K'
        ident_cases[2],   # SELECT x: * RENAME ('K' AS unused)
        ident_cases[3],   # SELECT x: * RENAME 'K' AS unused
        ident_cases[6],   # SELECT x: * REPLACE ('K' AS s) RENAME ('K' AS unused)
        ident_cases[25],  # CRLF EXCLUDE
        ident_cases[26],  # CRLF RENAME
    ]
    for loc, sql in cli_subset:
        for fact_arg in ("orders.id", "orders.\u212a", "\u212a.id", "orders.bad col"):
            case.queries(sql, SIMPLE)
            assert case.reject(6, fact=fact_arg) == f"old:{loc} IDENTIFIER\n"
            case.queries(SIMPLE, sql)
            assert case.reject(6, fact=fact_arg) == f"new:{loc} IDENTIFIER\n"

    # Positive / non-IDENTIFIER controls: valid ASCII star modifiers and Unicode literals in REPLACE or
    # subsequent projections remain fenced by Query (COLUMN, never IDENTIFIER) with no artifact emitted.
    fenced_cases = (
        wrap("SELECT x: * EXCLUDE (a) FROM alt"),
        wrap("SELECT x: * RENAME (a AS unused) FROM alt"),
        wrap("SELECT x: * REPLACE ('\u212a' AS s) FROM alt"),
        wrap("SELECT x: * EXCLUDE (a) REPLACE ('\u212a' AS s) FROM alt"),
        wrap("SELECT x: * EXCLUDE (a), '\u212a' AS y FROM alt"),
        wrap("SELECT x: * RENAME (a AS a2), '\u212a' AS y FROM alt"),
    )
    with connect(str(case.db), read_only=True) as db:
        for sql in fenced_cases:
            assert db.execute(sql).fetchall() is not None
    for sql in fenced_cases:
        tokenize_sql(sql, "old")
        case.queries(sql, SIMPLE)
        assert case.reject(6) == "old:1:19 COLUMN\n"


def test_begin_command_prefix_and_statement_boundaries(case):
    case.execute("""
        CREATE TABLE Begin (
            id INTEGER, region VARCHAR, amount DECIMAL(12,2)
        );
        INSERT INTO Begin VALUES (1, '\u212a', 10.00), (2, 'East', 20.00);
        CREATE TABLE alt (
            id INTEGER, "\u212a" INTEGER, begin INTEGER, a INTEGER, s VARCHAR
        );
        INSERT INTO alt VALUES (1, 2, 3, 4, 'East');
    """)

    sql_rename_lit = "select region, sum(amount) as revenue from Begin ReName where region = '\u212a' group by region"
    sql_exec_lit = "select region, sum(amount) as revenue from Begin Execute where region = '\u212a' group by region"
    sql_rename_qual = (
        "select ReName.region, sum(ReName.amount) as revenue "
        "from Begin ReName where ReName.region = '\u212a' group by ReName.region"
    )
    sql_rename_diff = sql_rename_lit.replace("= '\u212a'", "<> '\u212a'")

    # Valid mixed-case Begin + implicit ReName/Execute aliases with Unicode literals pass end-to-end
    # with exact original source spans at both 1 and 4 DuckDB threads.
    for sql, alias_name, expected_scan in (
        (sql_rename_lit, "rename", "Begin ReName"),
        (sql_exec_lit, "execute", "Begin Execute"),
        (sql_rename_qual, "rename", "Begin ReName"),
    ):
        case.queries(sql, sql)
        args = case.args()
        args.fact = "Begin.id"
        with snapshot(args) as snap:
            assert snap.db.execute(sql).fetchall() == [("\u212a", Decimal("10.00"))]
            query = Query(sql, "old", snap, args)
            assert isinstance(query.tree, sqlglot.exp.Select)
            assert list(query.scans.values()) == [("begin", alias_name)]
            assert [sql[s.start:s.end] for s in query.sources if s.kind == "scan"] == [expected_scan]
            for s in query.sources:
                for offset, line, column in ((s.start, s.line, s.column), (s.end, s.end_line, s.end_column)):
                    assert (line, column) == (sql[:offset].count("\n") + 1, len(sql[:offset].split("\n")[-1]) + 1)
                assert sql[s.start:s.end].strip() == sql[s.start:s.end] != ""

    for threads in (1, 4):
        for old_sql, new_sql in (
            (sql_rename_lit, sql_rename_lit),
            (sql_exec_lit, sql_exec_lit),
            (sql_rename_lit, sql_rename_qual),
        ):
            case.queries(old_sql, new_sql)
            run = case.cli("--threads", str(threads), fact="Begin.id")
            assert run.returncode == 0 and not run.stderr
            assert run.stdout.startswith("Phase 1 summary: identical\nCheck A: passed\n")
            assert "Group '\u212a' 10.00 \u2192 10.00 (delta 0.00)\n" in run.stdout
            assert "Check B: passed\nCheck C: passed\n" in run.stdout

    diff_out = case.root / "begin_rename_diff.duckdb"
    case.queries(sql_rename_lit, sql_rename_diff)
    diff = case.cli("--threads", "1", fact="Begin.id", out=diff_out)
    assert diff.returncode == 1 and not diff.stderr
    assert "Gross 30.00\nChanged facts 2\n" in diff.stdout
    assert "Check B: passed\nCheck C: passed\n" in diff.stdout
    shown = case.show(1, review=diff_out)
    assert shown.returncode == 0 and not shown.stderr
    assert "region <> '\u212a'" in shown.stdout

    # Add a non-ASCII column to Begin to verify real DuckDB acceptance and exit-6 IDENTIFIER rejection.
    case.execute('ALTER TABLE Begin ADD COLUMN "\u212a" INTEGER; UPDATE Begin SET "\u212a" = id')

    # Sweep every keyword in DuckDB.Tokenizer.COMMANDS accepted by DuckDB as an implicit alias after Begin.
    command_keywords = sorted(
        k.title() for k, tt in DuckDB.Tokenizer.KEYWORDS.items() if tt in DuckDB.Tokenizer.COMMANDS
    )
    checked_commands = 0
    case.queries(sql_rename_lit, sql_rename_lit)
    args = case.args()
    args.fact = "Begin.id"
    with snapshot(args) as snap:
        for kw in command_keywords:
            lit_sql = f"select region, sum(amount) as revenue from Begin {kw} where region = '\u212a' group by region"
            try:
                assert snap.db.execute(lit_sql).fetchall() == [("\u212a", Decimal("10.00"))]
            except duckdb.Error:
                continue
            checked_commands += 1
            query = Query(lit_sql, "old", snap, args)
            assert isinstance(query.tree, sqlglot.exp.Select)
            assert list(query.scans.values()) == [("begin", fold_ascii(kw))]

            for tok in ('"\u212a"', "\u212a"):
                bad_sql = f"select region, sum(amount) as revenue from Begin {kw} where {tok} = 1 group by region"
                assert snap.db.execute(bad_sql).fetchall() == [("\u212a", Decimal("10.00"))]
                col = bad_sql.index(tok) + 1
                with pytest.raises(Fence, match=rf"^old:1:{col} IDENTIFIER$"):
                    tokenize_sql(bad_sql, "old")
                with pytest.raises(Fence, match=rf"^old:1:{col} IDENTIFIER$"):
                    Query(bad_sql, "old", snap, args)
    assert checked_commands >= 8

    # Invalid quoted and unquoted identifiers after Begin ReName / Begin Execute fail with IDENTIFIER (not PARSE).
    begin_ident_cases = [
        ("1:63", 'select region, sum(amount) as revenue from Begin ReName where "\u212a" = 1 group by region'),
        ("1:63", "select region, sum(amount) as revenue from Begin ReName where \u212a = 1 group by region"),
        ("1:64", 'select region, sum(amount) as revenue from Begin Execute where "\u212a" = 1 group by region'),
        ("1:64", "select region, sum(amount) as revenue from Begin Execute where \u212a = 1 group by region"),
        (
            "3:9",
            (
                "select region, sum(amount) as revenue\r\n"
                "from Begin ReName\r\n"
                '  where "\u212a" = 1\r\n'
                "group by region"
            ),
        ),
        (
            "3:9",
            (
                "select region, sum(amount) as revenue\r\n"
                "from Begin Execute\r\n"
                "  where \u212a = 1\r\n"
                "group by region"
            ),
        ),
    ]
    with connect(str(case.db), read_only=True) as db:
        for _, sql in begin_ident_cases:
            assert db.execute(sql).fetchall() == [("\u212a", Decimal("10.00"))]
    for loc, sql in begin_ident_cases:
        for fact_arg in ("Begin.id", "Begin.\u212a"):
            case.queries(sql, sql_rename_lit)
            assert case.reject(6, fact=fact_arg) == f"old:{loc} IDENTIFIER\n"
            case.queries(sql_rename_lit, sql)
            assert case.reject(6, fact=fact_arg) == f"new:{loc} IDENTIFIER\n"

    # Chained star modifiers with `begin` (and all DuckDB-accepted keywords) before RENAME / REPLACE.
    def wrap(cte_select: str) -> str:
        return f"WITH d AS ({cte_select}) select region, sum(amount) as revenue from orders group by region"

    chained_begin_cases = [
        ("1:46", wrap("SELECT x: * EXCLUDE begin RENAME ('\u212a' AS unused) FROM alt")),
        ("1:43", wrap("SELECT * EXCLUDE begin RENAME ('\u212a' AS unused) FROM alt")),
        ("1:65", wrap("SELECT x: * EXCLUDE begin REPLACE ('\u212a' AS s) RENAME ('\u212a' AS unused) FROM alt")),
        ("1:51", wrap("SELECT x: * REPLACE 1 AS begin RENAME ('\u212a' AS unused) FROM alt")),
        (
            "3:11",
            (
                "WITH d AS (\r\n"
                "  SELECT x: * EXCLUDE begin\r\n"
                "  RENAME ('\u212a' AS unused) FROM alt\r\n"
                ")\r\n"
                "select region, sum(amount) as revenue from orders group by region"
            ),
        ),
    ]
    with connect(str(case.db), read_only=True) as db:
        for _, sql in chained_begin_cases:
            assert db.execute(sql).fetchall() is not None
        standalone = "SELECT x: * EXCLUDE begin RENAME ('\u212a' AS unused) FROM alt"
        assert db.execute(standalone).fetchall() is not None
        with pytest.raises(Fence, match=r"^old:1:35 IDENTIFIER$"):
            tokenize_sql(standalone, "old")

        # Sweep duckdb_keywords() for `SELECT x: * EXCLUDE <kw> RENAME ('K' AS unused) FROM alt`.
        keywords = [
            row[0] for row in db.execute("SELECT keyword_name FROM duckdb_keywords() ORDER BY keyword_name").fetchall()
        ]
    with connect() as mem:
        excl_ren_checked = 0
        for kw in keywords:
            try:
                mem.execute(f'CREATE OR REPLACE TABLE alt(id INTEGER, "\u212a" INTEGER, s VARCHAR, "{kw}" INTEGER)')
                mem.execute("INSERT INTO alt VALUES (1, 2, 'East', 3)")
            except duckdb.Error:
                mem.execute('CREATE OR REPLACE TABLE alt(id INTEGER, "\u212a" INTEGER, s VARCHAR)')
                mem.execute("INSERT INTO alt VALUES (1, 2, 'East')")
            sql = f"SELECT x: * EXCLUDE {kw} RENAME ('\u212a' AS unused) FROM alt"
            try:
                mem.execute(sql).fetchall()
            except duckdb.Error:
                continue
            excl_ren_checked += 1
            col = sql.index("'\u212a'") + 1
            with pytest.raises(Fence, match=rf"^old:1:{col} IDENTIFIER$"):
                tokenize_sql(sql, "old")
        assert excl_ren_checked > 300

    for loc, sql in chained_begin_cases:
        for fact_arg in ("orders.id", "orders.\u212a"):
            case.queries(sql, SIMPLE)
            assert case.reject(6, fact=fact_arg) == f"old:{loc} IDENTIFIER\n"
            case.queries(SIMPLE, sql)
            assert case.reject(6, fact=fact_arg) == f"new:{loc} IDENTIFIER\n"

    # Multi-token commands at token 0 and after ';' do not collapse tokens into synthetic strings.
    for expected, sql in (
        ("old:1:16 IDENTIFIER", 'EXPLAIN SELECT "\u212a" FROM orders'),
        ("old:1:13 IDENTIFIER", 'SHOW SELECT "\u212a" FROM orders'),
        ("old:1:83 IDENTIFIER", SIMPLE + '; EXPLAIN SELECT "\u212a" FROM orders'),
        ("old:1:80 IDENTIFIER", SIMPLE + '; SHOW SELECT "\u212a" FROM orders'),
        ("old:1:77 IDENTIFIER", SIMPLE + '; CALL foo("\u212a")'),
        ("old:1:1 GRAMMAR", "EXPLAIN " + SIMPLE),
        ("old:1:68 TRAILING_SQL", SIMPLE + "; EXPLAIN SELECT 1"),
    ):
        case.queries(sql, SIMPLE)
        assert case.reject(6) == f"{expected}\n"


def test_multiword_sqlglot_keywords_as_table_alias_column_lists(case):
    case.execute("""
        CREATE TABLE Double (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO Double VALUES (1, 'East', 10.00);
        CREATE TABLE Char (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO Char VALUES (1, 'East', 10.00);
        CREATE TABLE Character (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO Character VALUES (1, 'East', 10.00);
        CREATE TABLE Grouping (id INTEGER, region VARCHAR, amount DECIMAL(12,2));
        INSERT INTO Grouping VALUES (1, 'East', 10.00);
    """)
    cases = [
        ("1:61", "select region, sum(amount) as revenue from Double Precision('\u212a') group by region"),
        ("1:66", "select region, sum(amount) as revenue from main.Double Precision('\u212a') group by region"),
        ("2:11", "select region, sum(amount) as revenue from Double\r\nPrecision('\u212a') group by region"),
        ("1:57", "select region, sum(amount) as revenue from Char Varying('\u212a') group by region"),
        ("1:58", "select region, sum(amount) as revenue from Character Set('\u212a') group by region"),
        ("1:62", "select region, sum(amount) as revenue from Character Varying('\u212a') group by region"),
        ("1:58", "select region, sum(amount) as revenue from Grouping Sets('\u212a') group by region"),
    ]
    with connect(str(case.db), read_only=True) as db:
        for _, sql in cases:
            assert db.execute(sql).fetchall() == [("East", Decimal("10.00"))]
    for loc, sql in cases:
        with pytest.raises(Fence, match=rf"^old:{loc} IDENTIFIER$"):
            tokenize_sql(sql, "old")
        case.queries(sql, SIMPLE)
        assert case.reject(6) == f"old:{loc} IDENTIFIER\n"
        case.queries(SIMPLE, sql)
        assert case.reject(6) == f"new:{loc} IDENTIFIER\n"

import duckdb
import pytest
from conftest import SIMPLE

from tieout.core.frontend import Query
from tieout.core.preflight import audit, prepare
from tieout.core.snapshot import connect, snapshot

WINDOW = """with d as (select customer as k, label as place, price from addresses
 qualify row_number() over(partition by customer order by updated desc) = 1)
select d.place as region, sum(o.amount) as revenue from orders o
left join d on o.customer = d.k
group by d.place"""


def check(case, status, *flags):
    run = case.cli(*flags, out="review.duckdb" if status == 3 else None)
    assert run.returncode == status, (run.stdout, run.stderr)
    assert not run.stderr and not case.out.exists()
    assert ("Phase 1 summary" in run.stdout) == (status in (0, 1))
    return run.stdout


def test_v05_short_circuit(case):
    # Both first-place choices would overflow the original SUM.
    case.execute("""
        alter table orders alter amount type hugeint;
        update orders set amount = '-170141183460469231731687303715884105728';
        insert into orders(id, customer, amount) values (30, 1, -1), (40, 1, NULL);
    """)
    case.queries(WINDOW, WINDOW)
    with snapshot(case.args()) as snap, pytest.raises(duckdb.OutOfRangeException, match="Overflow"):
        snap.db.execute(WINDOW).fetchall()

    expected = "".join(
        f"Active harmful tie qualify {side}:2:2-2:76 join {side}:4:1-4:32 partition='1' "
        "members=[('addresses', 0), ('addresses', 1)] affected facts=3 "
        "exposed base value=170141183460469231731687303715884105729\n"
        for side in ("old", "new")
    ).encode()
    for threads in ("1", "4"):
        run = case.cli("--threads", threads, out="review.duckdb", raw=True)
        assert run.returncode == 3 and run.stderr == b""
        assert not case.out.exists()
        assert run.stdout == expected


def test_v05_distinct_exposure(case):
    case.execute("""
        insert into orders(id, customer, amount) values
            (30, 1, -12.30), (40, 1, NULL), (50, 1, 0), (60, 1, -0.09), (70, 1, 50);
    """)
    sql = WINDOW.replace("group by", """join addresses a on a.customer = o.customer
        where o.id < 70 and a.priority > 0 group by""")
    case.queries(SIMPLE, sql)
    assert check(case, 3).endswith("affected facts=5 exposed base value=24.69\n")


@pytest.mark.parametrize("expr", [
    "count(*)", "count(o.amount)", "count(d.place)", "sum(d.price)", "sum(o.quantity * d.price)",
])
def test_v05_other_measures(case, expr):
    case.queries(SIMPLE.replace("sum(amount)", "count(*)") if expr.startswith("count") else SIMPLE,
                 WINDOW.replace("sum(o.amount)", expr))
    report = check(case, 3)
    assert "affected facts=1" in report and "exposed" not in report


def test_v06_filtered_winner_classes(case):
    case.execute("""
        update addresses set label = NULL, updated = '2020-01-01';
        insert into addresses(customer, label, updated, priority) values
            (1, NULL, '2020-01-01', 3), (1, 'excluded', '2020-01-01', 0),
            (1, 'later', '2021-01-01', 0), (1, 'last', NULL, 2),
            (10, 'X', NULL, 1), (10, 'Y', NULL, 1),
            (3, NULL, NULL, 1), (3, 'Z', NULL, 1),
            (NULL, 'X', NULL, 1), (NULL, 'Z', NULL, 1);
        insert into orders(id, customer) values (30, 3), (40, NULL);
    """)
    sql = WINDOW.replace("addresses", "addresses where priority > 0").replace(
        "group by", "where o.id <> 30 group by")
    case.queries(sql, SIMPLE)
    report = check(case, 1)
    assert report.count("Warning: latent harmful tie") == 3
    assert report.index("partition='3'") < report.index("partition='10'") < report.index("partition=NULL")
    assert report.count("affected facts=0") == 3
    assert report.count("Harmless winner class") == 1
    assert "members=[('addresses', 0), ('addresses', 1), ('addresses', 2)] label=('addresses', 0)" in report
    with snapshot(case.args()) as snap:
        query = Query(sql, "old", snap, case.args())
        first, *rest = audit(query, prepare(query))
        assert first.members == (("addresses", 0), ("addresses", 1), ("addresses", 2))
        assert first.label == first.members[0] and all(t.label is None for t in rest)
        assert query.sql == sql


@pytest.mark.parametrize("order,ids", [
    ("updated desc, priority", (2, 3)),
    ("updated asc, priority desc", (0, 1)),
    ("updated desc nulls first, priority desc nulls last", (4, 5)),
    ("updated desc nulls first, priority nulls first", (6, 7)),
])
def test_v06_original_order(case, order, ids):
    case.execute("""
        update addresses set updated='2023-01-01', priority=2;
        insert into addresses(customer, label, updated, priority) values
          (1, 'A', '2024-01-01', 1), (1, 'B', '2024-01-01', 1),
          (1, 'C', NULL, 2), (1, NULL, NULL, 2),
          (1, 'D', NULL, NULL), (1, 'E', NULL, NULL), (1, 'F', '2024-01-01', 3);
    """)
    case.queries(WINDOW.replace("updated desc", order), SIMPLE)
    assert f"members={[('addresses', i) for i in ids]}" in check(case, 3)


def test_v06_two_required_occurrences(case):
    sql = WINDOW.replace("left join", "join").replace("group by", "join d e on e.k=o.id group by")
    case.queries(SIMPLE, sql)
    report = check(case, 1)
    assert "latent harmful tie" in report and "Harmless winner class" in report
    case.execute("insert into addresses(customer, label) values (10, 'X'), (10, 'Y')")
    report = check(case, 3)
    assert report.count("Active harmful tie") == 1 and "partition='1'" in report
    assert "latent harmful tie" in report and "partition='10'" in report
    # Reusing the same CTE for a different role changes the consumed columns.
    case.queries(SIMPLE, sql.replace("sum(o.amount)", "sum(e.price)"))
    assert check(case, 3).count("Active harmful tie") == 1
    case.execute("update addresses set price=1 where label='X'")
    assert check(case, 3).count("Active harmful tie") == 2


def test_v06_left_misses(case):
    sql = WINDOW.replace("group by", """left join addresses a on a.customer=o.customer
        where a.price is null group by""")
    case.queries(sql, SIMPLE)
    # Only customer 2 survives. Its LEFT miss has no dependency on partition 1.
    assert "latent harmful tie" in check(case, 1)
    case.execute("update addresses set price = NULL where priority=1")
    assert "affected facts=1" in check(case, 3)
    sql = WINDOW.replace("group by", "left join d e on e.k=o.id group by")
    case.queries(SIMPLE, sql)
    assert "affected facts=1" in check(case, 3)


def test_v06_parquet(case):
    path = case.root / "local addresses.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("select * from addresses order by priority desc").write_parquet(str(path))
    case.queries(SIMPLE, WINDOW.replace("addresses", "places"))
    report = check(case, 3, "--parquet", f"places={path}")
    assert "members=[('places', 'local addresses.parquet', 0), ('places', 'local addresses.parquet', 1)]" in report
    assert str(case.root) not in report


ORDINARY = """select o.region, sum(a.price) as revenue from orders o
left join addresses a on a.customer = o.customer group by o.region"""


@pytest.mark.parametrize("expr", ["sum(a.price)", "sum(o.quantity * a.price)", "count(a.label)"])
def test_v09_many_valued_lookup(case, expr):
    case.execute("update addresses set customer=99, price=NULL")
    old = WINDOW if expr.startswith("sum") else SIMPLE.replace("sum(amount)", "count(*)")
    case.queries(old, ORDINARY.replace("sum(a.price)", expr))
    assert case.reject(6) == "new:2:1 MANY_VALUED_LOOKUP\n"


def test_v09_lookup_validation_precedes_active_tie(case):
    case.queries(WINDOW, ORDINARY)
    assert case.reject(6) == "new:2:1 MANY_VALUED_LOOKUP\n"


def test_v09_filtered_lookups(case):
    case.execute("""
        insert into addresses(customer, label) values (NULL, 'E'), (NULL, 'E');
        update addresses set label='O''Brien  East' where label='E'
    """)
    filtered = """with prices as (select customer, price as cost from addresses
                   where label='O''Brien  East') """ + ORDINARY.replace(
        "addresses", "prices").replace("a.price", "a.cost")
    case.queries(filtered, ORDINARY.replace("group by", "where a.priority = 1 group by"))
    check(case, 1)
    case.execute("insert into addresses(customer, label) values (1, 'O''Brien  East')")
    assert "old:" in case.reject(6)


@pytest.mark.parametrize("expr", ["sum(o.amount)", "count(*)", "count(o.amount)"])
def test_v09_ordinary_fanout(case, expr):
    sql = ORDINARY.replace("sum(a.price)", expr)
    case.queries(sql, sql)
    check(case, 0)


def test_v09_second_ordinary_lookup_with_dimension_measure(case):
    two_lookups = (
        "SELECT o.region, SUM(p.price) AS revenue FROM orders o\n"
        "JOIN addresses p ON p.customer=o.customer\n"
        "JOIN addresses a ON a.customer=o.customer\n"
        "WHERE p.priority=1 GROUP BY o.region"
    )
    with snapshot(case.args()) as snap:
        assert snap.db.execute(two_lookups).fetchall() == [("a", 8)]
    for expr in ("SUM(p.price)", "SUM(o.quantity * p.price)", "COUNT(p.label)"):
        old = SIMPLE.replace("sum(amount)", "count(*)") if expr.startswith("COUNT") else SIMPLE
        sql = two_lookups.replace("SUM(p.price)", expr)
        case.queries(old, sql)
        assert case.reject(6) == "new:3:1 MANY_VALUED_LOOKUP\n"
        case.queries(old, sql.replace("\nJOIN addresses a", "\nLEFT JOIN addresses a"))
        assert case.reject(6) == "new:3:1 MANY_VALUED_LOOKUP\n"
        case.queries(old, sql.replace("WHERE p.priority=1", "WHERE p.priority=1 AND a.priority=2"))
        check(case, 1)

    for expr in ("SUM(o.amount)", "COUNT(*)", "COUNT(o.amount)"):
        old = SIMPLE.replace("sum(amount)", "count(*)") if expr.startswith("COUNT") else SIMPLE
        case.queries(old, two_lookups.replace("SUM(p.price)", expr))
        check(case, 1)

    # Deduped joins remain exempt, while any ordinary join under a dimension measure is checked.
    deduped_and_ordinary = WINDOW.replace("sum(o.amount)", "sum(d.price)").replace(
        "group by", "join addresses a on a.customer = o.customer\ngroup by"
    )
    case.queries(SIMPLE, deduped_and_ordinary)
    assert case.reject(6) == "new:5:1 MANY_VALUED_LOOKUP\n"
    case.queries(SIMPLE, deduped_and_ordinary.replace("\ngroup by", " where a.priority = 1\ngroup by"))
    assert "Active harmful tie" in check(case, 3)

    ordinary_and_deduped = WINDOW.replace("d.place as region, sum(o.amount)", "o.region, sum(p.price)").replace(
        "group by d.place", "join addresses p on p.customer = o.customer where p.priority = 1 group by o.region"
    )
    case.queries(SIMPLE, ordinary_and_deduped)
    assert "Harmless winner class" in check(case, 1)


@pytest.mark.parametrize("collation", ["NOCASE", "NOACCENT", "NFC", "POSIX", "C"])
def test_v09_collated_join_keys_rejected(case, collation):
    case.execute(f"""
        create or replace table orders(id int, customer varchar collate {collation}, region varchar, amount decimal(12,2));
        insert into orders values (10, 'a', 'E', 12.30);
        create or replace table addresses(customer varchar, label varchar, updated timestamp, priority int, price decimal(9,2));
        insert into addresses values ('A', 'E', NULL, 1, 4.00), ('a', 'W', NULL, 2, 5.00);
    """)
    deduped = WINDOW.replace("sum(o.amount)", "sum(d.price)")
    if collation == "NOCASE":
        with snapshot(case.args()) as snap:
            # Both ordinary and deduplicated joins actually fan out across 'A' and 'a'.
            assert snap.db.execute(ORDINARY).fetchall() == [("E", 9)]
            assert sorted(snap.db.execute(deduped).fetchall()) == [("E", 4), ("W", 5)]
    # Unreferenced collated columns do not block queries that avoid them.
    case.queries(SIMPLE, SIMPLE)
    check(case, 0)
    case.queries(SIMPLE, ORDINARY)
    assert case.reject(6) == "new:2:39 COLLATION\n"
    case.queries(SIMPLE, deduped)
    assert case.reject(6) == "new:4:16 COLLATION\n"


def test_v09_dimension_collation_and_default_varchar_lookup(case):
    case.execute("""
        create or replace table orders(id int, customer varchar, region varchar, amount decimal(12,2));
        insert into orders values (10, 'a', 'E', 12.30);
        create or replace table addresses(customer varchar collate nocase, label varchar, updated timestamp, priority int, price decimal(9,2));
        insert into addresses values ('A', 'E', NULL, 1, 4.00), ('a', 'W', NULL, 2, 5.00);
    """)
    via_star = "with p as (select * from addresses) " + ORDINARY.replace("addresses", "p")
    for sql in (ORDINARY, via_star, WINDOW.replace("sum(o.amount)", "sum(d.price)")):
        case.queries(SIMPLE, sql)
        assert case.reject(6).endswith(" COLLATION\n")

    # Plain default-collation VARCHAR keeps 'A' and 'a' distinct in both grouping and joins.
    case.execute("alter table addresses alter customer type varchar")
    deduped = WINDOW.replace("sum(o.amount)", "sum(d.price)")
    with snapshot(case.args()) as snap:
        assert snap.db.execute(ORDINARY).fetchall() == [("E", 5)]
        assert snap.db.execute(deduped).fetchall() == [("W", 5)]
    case.queries(ORDINARY, deduped)
    check(case, 1)
    case.execute("insert into addresses values ('a', 'W', NULL, 3, 6.00)")
    case.queries(SIMPLE, ORDINARY)
    assert case.reject(6) == "new:2:1 MANY_VALUED_LOOKUP\n"

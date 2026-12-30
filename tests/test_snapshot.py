import os
import subprocess
import sys

import duckdb
import pytest
import sqlglot
from conftest import SIMPLE

import tieout
from tieout.core.snapshot import VERSIONS, Fence, connect, local, snapshot


def test_v16_validation_only(case):
    files = [case.db, case.old, case.new]
    original = [p.read_bytes() for p in files]
    with snapshot(case.args()) as snap:
        rows, digest = snap.tables["orders"].fingerprint(snap.db)
    run = case.cli("--unit", "$", out="review.duckdb")
    assert run.returncode == 0, run.stderr
    assert not run.stderr and run.stdout.startswith("Phase 1 summary: ")
    assert VERSIONS == (tieout.__version__, duckdb.__version__, sqlglot.__version__)
    assert rows == 2
    assert run.stdout.endswith(
        f"Metadata Tieout {tieout.__version__} DuckDB {duckdb.__version__} sqlglot {sqlglot.__version__}\n"
        f"Relation orders rows=2 fingerprint={digest}\n"
    )
    assert [p.read_bytes() for p in files] == original and case.out.exists()

def test_v16_reorder(case):
    def capture(name="orders"):
        with snapshot(case.args()) as snap:
            return snap.tables[name].fingerprint(snap.db)

    count, digest = first = capture()
    assert first == capture()
    assert count == 2 and len(bytes.fromhex(digest)) == 32
    before = case.cli()
    assert before.returncode == 0 and not before.stderr and digest in before.stdout
    case.execute("create or replace table orders as select * from orders order by id desc")
    assert (reordered := capture()) != first
    original = case.db.read_bytes()
    after = case.cli()
    assert after.returncode == 0 and not after.stderr and reordered[1] in after.stdout
    assert before.stdout.replace(digest, reordered[1]) == after.stdout and case.db.read_bytes() == original
    case.execute("create or replace table orders as select * from orders order by id")
    assert capture() == first
    case.execute("alter table orders alter column quantity type bigint")
    assert capture() != first
    case.execute("create table dim(v union(i int, s varchar)); insert into dim values (1), ('1')")
    with snapshot(case.args()) as snap:
        assert snap.db.execute("select v::varchar, union_tag(v) from dim order by rowid").fetchall() == [("1", "i"), ("1", "s")]
    before = capture("dim")
    case.execute("create or replace table dim as select * from dim order by rowid desc")
    assert capture("dim") != before

def test_v16_input_change(case):
    with pytest.raises(ValueError, match="INPUT_CHANGED"), snapshot(case.args()) as snap:
        snap.tables["orders"].fingerprint(snap.db)
        case.new.write_text("changed")

def test_v16_refusal(case):
    case.out.write_bytes(b"preserve me")
    run = case.cli(out="review.duckdb")
    assert run.returncode == 2 and not run.stdout and run.stderr == "OUTPUT_EXISTS\n"
    assert case.out.read_bytes() == b"preserve me"


def test_v19_setup_failure(tmp_path):
    path = str(tmp_path / "setup.duckdb")
    with connect(path) as db:
        db.execute("CREATE MACRO duckdb_settings() AS TABLE SELECT error('setup failed') AS name, '' AS value")
    with pytest.raises(duckdb.Error) as error:
        connect(path)
    assert "setup failed" in str(error.value)
    # The traceback still holds the failed connection. A different configuration can reopen the file.
    with duckdb.connect(path, read_only=True) as reopened:
        assert reopened.execute("SELECT 1").fetchone() == (1,)


def test_v19_offline(case):
    def verify(db):
        settings = dict(db.execute("select name,value from duckdb_settings()").fetchall())
        assert settings["TimeZone"] == "UTC"
        for key in ("autoinstall_known_extensions", "autoload_known_extensions", "allow_community_extensions"):
            assert settings[key] == "false"

    with connect(str(case.db), read_only=True) as db:
        verify(db)
    with snapshot(case.args()) as snap:
        verify(snap.db)
        assert snap.db.execute("select current_setting('enable_external_access')").fetchone() == (False,)
        assert snap.db.execute("select readonly from duckdb_databases() where database_name='snap'").fetchone() == (True,)
        with pytest.raises(duckdb.Error):
            snap.db.execute("select * from read_csv(?)", [str(case.old)])

def test_v19_parquet(case):
    path = case.root / "file's orders.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("select * from orders order by id desc").write_parquet(str(path))
    original, registration = path.read_bytes(), f"sales={path}"
    with snapshot(case.args(registration)) as snap:
        table = snap.tables["sales"]
        assert (table.kind, table.filename, table.identity) == ("parquet", path.name, "file_row_number")
        orders = snap.tables["orders"]
        assert (orders.kind, orders.filename, orders.identity) == ("duckdb", "", "rowid")
        assert snap.db.execute(f"select id, {table.identity} from {table.sql} order by 2").fetchall() == [(20, 0), (10, 1)]
        assert table.fingerprint(snap.db) == (2, "a7c33688d983c507644dacb3758aba37dbe424107f8fada1dcc576143a895fd2")
    sql = SIMPLE.replace("orders", "sales")
    case.queries(sql, sql.replace("group by", "where id <> 10 group by"))
    run = case.cli("--parquet", registration, fact="sales.id", out="review.duckdb")
    assert run.returncode == 1 and run.stderr == "" and "Changed facts 1\n" in run.stdout
    assert "Relation sales rows=2 fingerprint=a7c33688d983c507644dacb3758aba37dbe424107f8fada1dcc576143a895fd2\n" in run.stdout
    assert path.read_bytes() == original and case.out.exists()
    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr and shown.stdout.startswith("Fact 10:")
    assert f"physical_identity={('sales', path.name, 1)!r}" in shown.stdout


@pytest.mark.parametrize("layout", ["parquet_dim", "parquet_both"])
def test_cli_parquet_dedupe_and_filtered_candidates_end_to_end(case, layout):
    case.execute("""
        create or replace table orders(id int, customer int, region varchar, amount decimal(12,2));
        insert into orders values (10, 1, 'East', 25.00), (20, 2, 'South', 10.00);
        create or replace table addresses(aid int, customer int, label varchar, priority int);
        insert into addresses values (101, 1, 'East', 1), (102, 1, 'West', 2), (103, 1, 'Dropped', 0), (104, 2, 'South', 1);
    """)
    addr_path = case.root / "addresses.parquet"
    ord_path = case.root / "orders.parquet"
    with connect(str(case.db), read_only=True) as db:
        db.sql("SELECT * FROM addresses ORDER BY rowid").write_parquet(str(addr_path))
        if layout == "parquet_both":
            db.sql("SELECT * FROM orders ORDER BY rowid").write_parquet(str(ord_path))

    fact_rel = "pq_orders" if layout == "parquet_both" else "orders"
    fact_arg = f"{fact_rel}.id"
    flags = ["--parquet", f"pq_addresses={addr_path}"]
    if layout == "parquet_both":
        flags.extend(["--parquet", f"pq_orders={ord_path}"])

    tpl = (
        "with picked as ("
        "select customer, label from pq_addresses where priority >= 1 "
        "qualify row_number() over (partition by customer order by priority {order}) = 1"
        f") select a.label as region, sum(o.amount) as revenue from {fact_rel} o "
        "join picked a on o.customer = a.customer group by a.label"
    )
    old_sql, new_sql = tpl.format(order="asc"), tpl.format(order="desc")
    case.queries(old_sql, new_sql)

    watched = [case.db, addr_path, *([ord_path] if layout == "parquet_both" else [])]
    before = [p.read_bytes() for p in watched]
    run = case.cli(*flags, fact=fact_arg, out="review.duckdb")
    assert run.returncode == 1 and not run.stderr, (run.stdout, run.stderr)
    assert "Phase 1 summary: changes detected\nCheck A: passed\n" in run.stdout
    assert "Changed facts 1\n" in run.stdout and "Check B: passed\nCheck C: passed\n" in run.stdout
    relations = [line for line in run.stdout.splitlines() if line.startswith("Relation ")]
    assert [line.split(" fingerprint=")[0] for line in relations] == sorted([
        f"Relation {fact_rel} rows=2", "Relation pq_addresses rows=4",
    ])
    assert [p.read_bytes() for p in watched] == before and case.out.exists()

    review_bytes = case.out.read_bytes()
    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr and case.out.read_bytes() == review_bytes
    expected_fact = (fact_rel, ord_path.name, 0) if layout == "parquet_both" else ("orders", 0)
    assert f"physical_identity={expected_fact!r}" in shown.stdout
    for row_num in (0, 1, 2):
        assert f"physical_identity={('pq_addresses', addr_path.name, row_num)!r}" in shown.stdout
    assert "Competitor:" in shown.stdout and "rank=1" in shown.stdout and "rank=2" in shown.stdout
    assert "Filtered:" in shown.stdout and "truth='FALSE'" in shown.stdout

    case.queries(old_sql, old_sql)
    same = case.cli(*flags, fact=fact_arg)
    assert same.returncode == 0 and not same.stderr
    assert "Phase 1 summary: identical\nCheck A: passed\n" in same.stdout
    assert "Changed facts 0\n" in same.stdout and "Check B: passed\nCheck C: passed\n" in same.stdout


@pytest.mark.parametrize("column", ["file_row_number", "FILE_ROW_NUMBER", "rowid", "RowId"])
@pytest.mark.parametrize("empty", [False, True])
def test_snapshot_rejects_parquet_shadowed_identity(case, column, empty):
    path = case.root / "shadowed.parquet"
    with connect() as db:
        db.sql(f'SELECT 99 AS "{column}" LIMIT {0 if empty else 1}').write_parquet(str(path))
    with pytest.raises(Fence, match="^IDENTITY$"), snapshot(case.args(f"shadowed={path}")):
        pytest.fail("snapshot opened a Parquet relation with a shadowed identity")
    assert not case.out.exists()


def test_unreadable_parquet(case):
    path = case.root / "invalid.parquet"
    path.write_bytes(b"invalid parquet")
    registration = f"invalid={path}"
    with pytest.raises(Fence, match="^LOCAL_PARQUET$"), snapshot(case.args(registration)):
        pytest.fail("snapshot opened an invalid Parquet file")
    assert case.reject(6, "--parquet", registration) == "LOCAL_PARQUET\n"


@pytest.mark.parametrize("bad", ["s3://bucket/input", "https://example.invalid/x", "file:///tmp/x",
                                 "//host/share", "*.parquet", "files[1]", "orders?.db"])
def test_v19_remote_and_globs(case, bad):
    assert case.reject(2, db=bad) == "LOCAL_PATH\n"
    assert case.reject(2, "--parquet", "input=" + bad) == "LOCAL_PATH\n"

def test_v19_embedded_nul():
    with pytest.raises(ValueError, match="^LOCAL_PATH$"):
        local("a\x00b")

def test_v19_symlink_loop(case):
    loop = case.root / "loop"
    loop.symlink_to(loop)
    assert case.reject(2, db=loop) == "LOCAL_PATH\n"
    case.new.unlink()
    case.new.symlink_to(loop)
    assert case.reject(2) == "LOCAL_PATH\n"

def test_v19_subprocess_isolation():
    if sys.platform == "linux" and "GITHUB_ACTIONS" in os.environ:
        cmd = [sys.executable, "-c", "import socket; print(socket.if_nameindex())"]
        assert subprocess.check_output(cmd, text=True).strip() == "[(1, 'lo')]"

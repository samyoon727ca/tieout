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
    run = case.cli("--unit", "$", out="review.duckdb")
    assert run.returncode == 0, run.stderr
    assert not run.stderr and run.stdout.startswith("Phase 1 summary: ")
    assert VERSIONS == (tieout.__version__, duckdb.__version__, sqlglot.__version__)
    assert str(VERSIONS) in run.stdout and "'orders': (2," in run.stdout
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
    assert run.returncode == 1 and run.stderr == "" and "'sales': (2," in run.stdout and "Changed facts 1\n" in run.stdout
    assert path.read_bytes() == original and case.out.exists()
    shown = case.show(10)
    assert shown.returncode == 0 and not shown.stderr and shown.stdout.startswith("Fact 10:")
    assert f"physical_identity={('sales', path.name, 1)!r}" in shown.stdout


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

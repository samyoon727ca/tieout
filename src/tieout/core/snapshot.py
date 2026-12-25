import hashlib
import re
from argparse import Namespace
from collections.abc import Iterator
from contextlib import contextmanager
from importlib.metadata import version
from pathlib import Path
from typing import NamedTuple

import duckdb

from tieout import __version__

VERSIONS = (__version__, duckdb.__version__, version("sqlglot"))
SETTINGS = ("autoinstall_known_extensions", "autoload_known_extensions", "allow_community_extensions")
NAME = r"[A-Za-z_][A-Za-z_0-9]*"

class Fence(ValueError): ...

def connect(database: str = ":memory:", read_only: bool = False) -> duckdb.DuckDBPyConnection:
    db = duckdb.connect(database, read_only=read_only, config=dict.fromkeys(SETTINGS, "false"))
    try:
        values: dict[str, str] = dict(db.execute("SET TimeZone='UTC'; SELECT name,value FROM duckdb_settings()").fetchall())
        if any(values.get(k) != "false" for k in SETTINGS):
            raise Fence("EXTENSIONS")
        return db
    except BaseException:
        db.close()
        raise

INVALID_PATH = re.compile(r"[:?*\[\]\\\x00]|^//").search

def local(name: str, output: bool = False) -> Path:
    if not name or INVALID_PATH(name):
        raise ValueError("LOCAL_PATH")
    path = Path(name)
    try:
        if output and (path.exists() or path.is_symlink()):
            raise ValueError("OUTPUT_EXISTS")
        path = path.resolve(strict=not output)
        valid = not INVALID_PATH(str(path)) and (path.parent.is_dir() if output else path.is_file())
    except (OSError, RuntimeError) as error:
        raise ValueError("LOCAL_PATH") from error
    if not valid:
        raise ValueError("LOCAL_PATH")
    return path

def local_dir(name: str) -> tuple[Path, bool]:
    if not name or INVALID_PATH(name):
        raise ValueError("LOCAL_PATH")
    path = Path(name)
    try:
        if path.is_dir():
            path = path.resolve(strict=True)
            if INVALID_PATH(str(path)) or not path.is_dir():
                raise ValueError("LOCAL_PATH")
            return path, True
    except (OSError, RuntimeError) as error:
        raise ValueError("LOCAL_PATH") from error
    return local(name, True), False

class Table(NamedTuple):
    sql: str
    columns: dict[str, str]
    identity: str
    filename: str = ""

    def fingerprint(self, db: duckdb.DuckDBPyConnection) -> tuple[int, str]:
        digest, count = hashlib.sha256(), 0
        def record(value: object) -> None:
            data = repr(value).encode()
            digest.update(len(data).to_bytes(8, "big") + data)
        record(self)  # ordered column names and DuckDB types apply to every row
        # Binary keys include nested UNION tags. Text retains distinctions normalized by sorting.
        rows = db.execute(f"SELECT {self.identity}, create_sort_key(COLUMNS(*), 'ASC NULLS LAST'), COLUMNS(*)::VARCHAR FROM {self.sql} ORDER BY 1")
        while batch := rows.fetchmany(2048):
            for row in batch:
                record((self.sql, self.filename, row))
            count += len(batch)
        return count, digest.hexdigest()

class Snapshot(NamedTuple):
    db: duckdb.DuckDBPyConnection
    paths: tuple[Path, Path]
    tables: dict[str, Table]

@contextmanager
def snapshot(args: Namespace) -> Iterator[Snapshot]:
    old, new, path = (local(s) for s in (*args.sql, args.db))
    if args.out is not None:
        local(args.out, True)
    files: dict[str, Path] = {}
    for pair in args.parquet:
        key, _, raw = pair.partition("=")
        if not re.fullmatch(NAME, key) or key.lower() in files:
            raise ValueError("PARQUET_NAME")
        files[key.lower()] = local(raw)
    def stamps() -> list[tuple[int, ...]]:
        return [(s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns) for s in (p.stat() for p in (old, new, path, *files.values()))]
    before = stamps()
    with connect() as db:
        escaped = str(path).replace("'", "''")
        db.execute(f"ATTACH '{escaped}' AS snap (READ_ONLY, TYPE DUCKDB)")
        if db.execute("SELECT 1 FROM duckdb_functions() WHERE database_name='snap' AND function_type LIKE '%macro%'").fetchall():
            raise Fence("MACRO")
        for key, file in files.items():
            try:
                db.execute(f'CREATE TEMP TABLE "{key}" AS SELECT * FROM read_parquet(?, file_row_number=true)', [str(file)])
            except duckdb.Error as error:
                raise Fence("LOCAL_PARQUET") from error
        db.execute("SET enable_external_access=false; BEGIN; USE snap")
        tables: dict[str, Table] = {}
        catalog = db.execute("""SELECT database_name,lower(table_name),sql,
            map(list(lower(column_name) ORDER BY column_index),list(data_type ORDER BY column_index))
            FROM duckdb_columns() c LEFT JOIN duckdb_tables() t USING(database_name,schema_name,table_name)
            WHERE database_name IN ('snap','temp') AND schema_name='main' AND NOT c.internal GROUP BY ALL""").fetchall()
        if args.fact.lower().split(".")[0] not in {row[1] for row in catalog}:
            raise ValueError("CONTRACT")
        for source, name, ddl, columns in catalog:
            if (source == "temp") != (name in files):
                raise Fence("SHADOW")
            definition = (ddl or "").encode()
            if not ddl or any(definition.startswith(b"GENERATED ALWAYS AS(", i) for i, _ in duckdb.tokenize(ddl)):
                continue
            if filename := files[name].name if name in files else "":
                del columns["file_row_number"]
            tables[name] = Table(f'"{source}".main."{name}"', columns, "file_row_number" if filename else "rowid", filename)
        yield Snapshot(db, (old, new), tables)
        if stamps() != before:
            raise ValueError("INPUT_CHANGED")

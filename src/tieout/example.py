"""Build the synthetic refactor demonstration with local, offline DuckDB."""

import os
from contextlib import ExitStack, suppress
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory, mkdtemp

from .core.snapshot import connect, local

OLD = """WITH picked AS (
    SELECT * FROM addresses
    QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY created_at DESC NULLS LAST) = 1
)
SELECT a.region AS region, SUM(o.amount) AS revenue
FROM orders o
JOIN picked a ON o.customer_id = a.customer_id
GROUP BY a.region
"""

NEW = """WITH picked AS (
    SELECT * FROM addresses
    WHERE is_current = TRUE
    QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC NULLS LAST) = 1
)
SELECT a.region AS region, SUM(o.amount) AS revenue
FROM orders o
JOIN picked a ON o.customer_id = a.customer_id
JOIN channels c ON o.channel_id = c.channel_id
WHERE o.status = 'paid'
GROUP BY a.region
"""

AGGREGATE = """-- EXCEPT ALL compares full rows with NULL-safe equality.
WITH old_result AS (
{old}), new_result AS (
{new})
SELECT (SELECT count(*) FROM old_result) = 4
   AND (SELECT count(*) FROM new_result) = 4
   AND NOT EXISTS (SELECT * FROM old_result EXCEPT ALL SELECT * FROM new_result)
   AND NOT EXISTS (SELECT * FROM new_result EXCEPT ALL SELECT * FROM old_result);
"""

SEED = """
CREATE TABLE orders (
    order_id INTEGER PRIMARY KEY, customer_id INTEGER,
    channel_id INTEGER, amount DECIMAL(12,2), status VARCHAR
);
-- Set aside order 10482 and distribute each remaining population's exact cents.
INSERT INTO orders
SELECT first_id + i, customer_id, channel_id,
       CAST(cents // n + CAST(i < cents % n AS INTEGER) AS DECIMAL(12,0)) * 0.01,
       status
FROM (VALUES
    (10482, 1, 61200, 1, 1, 'paid'),
    (10483, 36, 1780800, 1, 1, 'paid'),
    (11000, 52, 1842000, 2, 1, 'paid'),
    (12000, 14, 2974000, 3, 1, NULL),
    (13000, 9, 2974000, 3, 2, 'paid'),
    (14000, 1, 10000, 3, 1, 'paid'),
    (14001, 1, 10000, 4, 1, 'paid'),
    (14002, 1, 10000, 5, 1, 'paid'),
    (14003, 1, 10000, 6, 1, 'paid')
) AS population(first_id, n, cents, customer_id, channel_id, status)
CROSS JOIN LATERAL range(n) AS member(i)
ORDER BY first_id + i;

CREATE TABLE addresses (
    address_id INTEGER PRIMARY KEY, customer_id INTEGER, region VARCHAR,
    created_at DATE, updated_at DATE, is_current BOOLEAN
);
-- Customer 1 swaps ranks. Customer 2 also loses its old winner to the CTE filter.
INSERT INTO addresses VALUES
    (88, 1, 'East',  '2025-02-01', '2025-02-02', TRUE),
    (91, 1, 'West',  '2025-01-01', '2025-03-01', TRUE),
    (92, 2, 'West',  '2025-02-01', '2025-02-02', FALSE),
    (93, 2, 'East',  '2025-01-01', '2025-03-01', TRUE),
    (94, 3, 'North', '2025-01-01', '2025-01-02', TRUE),
    (95, 4, 'South', '2025-01-01', '2025-01-02', TRUE),
    (96, 5, 'East',  '2025-01-01', '2025-01-02', TRUE),
    (97, 6, 'West',  '2025-01-01', '2025-01-02', TRUE);

CREATE TABLE channels (entry_id INTEGER PRIMARY KEY, channel_id INTEGER);
INSERT INTO channels VALUES (1, 1), (2, 2), (3, 2);
"""


def _rollback(source: Path, dest: Path) -> None:
    with suppress(OSError):
        original = source.lstat()
        if not os.path.samestat(original, dest.lstat()):
            return
        # Claim the entry before unlinking. A replacement racing the rename
        # must survive even if another writer also takes the name back.
        folder = Path(mkdtemp(prefix=".tieout-", dir=dest.parent))
        try:
            claimed = dest.rename(folder / dest.name)
            if not os.path.samestat(original, claimed.lstat()):
                os.link(claimed, dest, follow_symlinks=False)
            claimed.unlink()
        finally:
            folder.rmdir()


def refactor(directory: str) -> None:
    if not directory or "\x00" in directory:
        raise ValueError("LOCAL_PATH")
    root = Path(directory)
    try:
        exists = root.is_dir()
    except OSError as error:
        raise ValueError("LOCAL_PATH") from error
    remove_empty_root = False
    try:
        if not exists:
            root = local(directory, True)
            root.mkdir()
            remove_empty_root = True
        names = ("snap.duckdb", "snap_ties.duckdb", "old.sql", "new.sql", "aggregate_test.sql")
        destinations = [local(str(root / name), True) for name in names]
        with TemporaryDirectory(prefix=".tieout-", dir=destinations[0].parent) as work, ExitStack() as rollback:
            staged = [Path(work) / name for name in names]
            snap, ties, old, new, aggregate = staged
            with connect(str(snap)) as db:
                db.execute("SET threads=1; SET enable_external_access=false; BEGIN; " + SEED)
                db.commit()
            copyfile(snap, ties)
            with connect(str(ties)) as db:
                db.execute("SET threads=1; SET enable_external_access=false; UPDATE addresses SET created_at = '2025-02-01' WHERE address_id = 91")
            for path, sql in ((old, OLD), (new, NEW), (aggregate, AGGREGATE.format(old=OLD, new=NEW))):
                path.write_bytes(sql.encode("utf-8"))
            for source, dest in zip(staged, destinations, strict=True):
                os.link(source, dest)
                rollback.callback(_rollback, source, dest)
            rollback.pop_all()
        remove_empty_root = False
    except OSError as error:
        raise ValueError("OUTPUT_EXISTS" if isinstance(error, FileExistsError) else "OUTPUT_PUBLISH") from error
    finally:
        if remove_empty_root:
            with suppress(OSError):
                root.rmdir()

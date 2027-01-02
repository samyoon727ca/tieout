# Tieout

Tieout compares what each fact contributes to two SQL queries on the same local
snapshot. It shows moves between groups, lost rows and duplicate contributions
even when every grouped total matches.

[Repository guide](docs/GUIDE.md)
## Install from a checkout

Use Python 3.11 or 3.12. Prepare the environment with the pinned runtime
dependencies and test tools, then install the CLI with package indexes disabled.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip setuptools wheel '.[test]'
python -m pip install --no-index --no-deps --no-build-isolation .
```

## Run the $96,320 refactor demo

Run these commands in a disposable directory with the environment activated.
Tieout writes two queries, two snapshots and an aggregate test. Existing files
block publication. If another writer prevents rollback from restoring a file,
look for it in `demo/.tieout-*/`.

```sh
tieout example refactor demo
cd demo

python - <<'PY'
from pathlib import Path
import duckdb

con = duckdb.connect("snap.duckdb", read_only=True, config={
    "autoinstall_known_extensions": "false",
    "autoload_known_extensions": "false",
    "allow_community_extensions": "false",
})
assert con.execute(Path("aggregate_test.sql").read_text()).fetchall() == [(True,)]
con.close()
PY

status=0
tieout old.sql new.sql --db snap.duckdb --fact orders.order_id \
    --measure revenue --by region --unit '$' --out review.duckdb || status=$?
test "$status" -eq 1

tieout show review.duckdb --cohort 4
fact_id=$(tieout show review.duckdb --cohort 4 | sed -n '1p')
tieout show review.duckdb --fact "$fact_id"

tieout old.sql old.sql --db snap.duckdb --fact orders.order_id \
    --measure revenue --by region --unit '$'

status=0
tieout old.sql old.sql --db snap_ties.duckdb --fact orders.order_id \
    --measure revenue --by region --unit '$' || status=$?
test "$status" -eq 3
```

All four regional totals match (`aggregate_test.sql` returns `True`). The 37 East-to-West and 52 West-to-East orders offset
at $18,420 each way. In North, 14 losses and nine duplications offset at $29,740 per side.
The 112 changes total $96,320 gross and $0 net. Listing cohort 4 starts with order 10482, a $612 move.

## Compare your own SQL

```sh
tieout before.sql after.sql --db snapshot.duckdb --fact orders.id \
    --by region --measure revenue --out review.duckdb
```

Use `--parquet NAME=FILE` for each additional local Parquet relation, `--unit`
for an amount label and `--evidence-budget ROWS` to set the retained-evidence
limit. The default budget is 5,000,000 rows. Give each comparison a new output
path when using `--out`.

| Exit | Meaning |
| --- | --- |
| 0 | Identical grouped output and fact contribution states |
| 1 | Monetary or structural changes fully reconstructed and reconciled |
| 2 | Invalid invocation, input, contract or output destination |
| 3 | Active harmful dedupe tie, detected before comparison |
| 4 | Execution, exactness or verification failure |
| 5 | Evidence budget exceeded after successful contribution accounting |
| 6 | Unsupported SQL or input feature, with a reason code and source location where applicable |

Each query must be one DuckDB SELECT over a direct fact table with a unique,
non-NULL integer key. Project exactly one direct VARCHAR grouping column and
one additive measure. Supported measures are `SUM(column)`,
`SUM(fact_integer * dimension_decimal)`, `COUNT(*)` and `COUNT(column)`.
Tieout uses exact integers and fixed-scale decimals. It supports up to two
INNER or LEFT equijoins directly from the fact to dimension tables or simple
nonrecursive dimension CTEs. A supported CTE may use
`QUALIFY ROW_NUMBER() OVER (PARTITION BY join_key ORDER BY ...) = 1` with
one or two direct ordering columns. Filters support conjunctions of simple
column-to-literal comparisons and NULL tests on the fact and ordinary
dimensions. Measure lookups must be single-valued. SQL identifiers must be ASCII
(`[A-Za-z_][A-Za-z_0-9]*`, unquoted or double-quoted) with ASCII-only case
folding; Unicode is allowed in single-quoted string literals and SQL comments
(including comments between `GROUP BY`, `ORDER BY`, and `PARTITION BY`; nested
block comments with adjacent delimiters such as `/*/*...*/*/` are rejected with
`PARSE` due to SQLGlot's tokenizer). An exit-6 `IDENTIFIER` diagnostic covers
invalid, non-ASCII, or string-quoted identifiers (including single-quoted names
in `WITH`, `AS`, `FROM`, `JOIN`, `USING`, `EXCLUDE`, `RENAME`, prefix-alias, and column-alias positions), unsafe
whitespace or separator characters (including BOMs), and non-ASCII tokens
outside supported single-quoted string literals and comments (such as Unicode
`E'...'` strings, dollar-quoted strings, or non-ASCII misspelled keywords). See
the exhaustive grammar and fences in [CHARTER.md §3.3](CHARTER.md#33-supported-sql).

Tieout uses local inputs, read-only snapshot access and an in-memory session.
Certification is specific to the captured snapshot, fact grain, measure and SQL
grammar. Physical row identities are capture-specific. A review may contain
SQL, business keys, candidate values and amounts. Keep snapshots, text reports
and review files private and outside version control. `show` reads the review
without executing its stored SQL.

## Verify the release

On Ubuntu with Python 3.11 and 3.12, CI runs Ruff, strict mypy, pytest, the
installed CLI and native DuckDB in a network namespace with no external access.

```sh
sudo unshare --net --setgid="$(id -g)" --setuid="$(id -u)" \
  env PATH="$PATH" GITHUB_ACTIONS=true sh -eu -c 'ruff check && mypy && pytest -q'
```

Run `pytest -q -s -k 'v18 or million'` for the offline demo and million-order test.
The scale test checks 100 changed facts and reports elapsed time without a time limit.

# Tieout

Tieout compares what each fact contributes to two SQL queries on the same local
snapshot. It shows moves between groups, lost rows and duplicate contributions
even when every grouped total matches.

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

status=0
tieout old.sql new.sql --db snap.duckdb --fact orders.order_id \
    --measure revenue --by region --unit '$' --out review.duckdb || status=$?
test "$status" -eq 1
tieout show review.duckdb --fact 10482

tieout old.sql old.sql --db snap.duckdb --fact orders.order_id \
    --measure revenue --by region --unit '$'

status=0
tieout old.sql old.sql --db snap_ties.duckdb --fact orders.order_id \
    --measure revenue --by region --unit '$' || status=$?
test "$status" -eq 3
```

All four regional totals match. The 37 East-to-West and 52 West-to-East orders offset
at $18,420 each way. In North, 14 losses and nine duplications offset at $29,740 per side.
The 112 changes total $96,320 gross and $0 net. Inspect order 10482 for a $612 move.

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
dimensions. Measure lookups must be single-valued. See the exhaustive grammar
and fences in [CHARTER.md §3.3](CHARTER.md#33-supported-sql).

Tieout uses local inputs, read-only snapshot access and an in-memory session.
Certification is specific to the captured snapshot, fact grain, measure and SQL
grammar. Physical row identities are capture-specific. A review may contain
SQL, business keys, candidate values and amounts. Keep snapshots, text reports
and review files private and outside version control. `show` reads the review
without executing its stored SQL.

## Verify the release

Run the Ubuntu CI checks from the checkout with Python 3.11 and 3.12.
The network namespace isolates pytest, the installed CLI and native DuckDB.

```sh
ruff check
mypy
sudo unshare --net --setgid="$(id -g)" --setuid="$(id -u)" \
    env PATH="$PATH" GITHUB_ACTIONS=true pytest -q
```

Run `pytest -q` locally. Use `pytest -q -s -k 'v18 or million'` for just the demo and scale test.
V18 installs offline, executes `aggregate_test.sql` independently and checks report bytes
and ordered review tables. [CHARTER.md §5](CHARTER.md#5-milestone-1-verification--demo-contract)
covers V01–V20, SQL compatibility, six generated properties and the timed million-order
test with 100 changed facts and no time limit.

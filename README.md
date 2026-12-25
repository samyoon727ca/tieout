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

Run these commands from a disposable directory with the environment activated.
The example writes two SQL queries, a clean snapshot, a tied snapshot and an
independent aggregate test. Choose a destination where those five files are free.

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

Both queries return the same total for each region. Thirty-seven orders move
East to West and 52 move West to East, carrying $18,420 in each direction.
Fourteen North losses offset nine North duplications at $29,740 each. The report
shows zero net and $96,320 gross across 112 changed orders. Inspection shows
order 10482 moving $612 from East to West and identifies both candidate addresses
and their ranks. The tied self-comparison stops at the tie audit.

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

Run the checks from the checkout with the environment activated and the
dependencies installed. CI executes this suite on Ubuntu with Python 3.11 and
3.12. The Linux network namespace covers pytest, the installed subprocess and
native DuckDB.

```sh
ruff check
mypy
sudo unshare --net --setgid="$(id -g)" --setuid="$(id -u)" \
    env PATH="$PATH" GITHUB_ACTIONS=true pytest -q
```

For a local check without the Linux namespace, run `pytest -q`. To run just the
installed demo and the timed scale smoke test, use the same namespace command
with the following pytest arguments.

```sh
pytest -q -s tests/test_example.py tests/test_replay.py -k 'v18 or million'
```

V18 installs into a disposable workspace offline, runs `aggregate_test.sql`
independently, checks report bytes and compares review tables in canonical row
order. The suite also runs the V01–V20 matrix, clean-room SQL compatibility cases,
six generated properties and the million-order snapshot with a 100-fact evidence
slice. Scale elapsed time is reported for information. [CHARTER.md §5](CHARTER.md#5-milestone-1-verification--demo-contract)

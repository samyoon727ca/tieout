# Tieout

**Find and explain fact-level SQL changes even when every aggregate matches.**

Proposal dated 2026-12-13. Repository `tieout`. Public Python project. Milestone 1 is the first independently useful release.

## 1. Mission

An analytics engineer refactors a query that assigns orders to regions. The output still contains four regions. Every regional revenue total matches. Yet some orders moved, some disappeared and others were counted twice.

Tieout compares every fact's contribution to both queries over one fixed local snapshot. It reports the exact monetary movement, identifies structural changes that carry no money, and links the evidence to base rows and original SQL source locations.

The comparison meets at shared base rows. Each query retains its own scan occurrences, expressions and source locations. Tieout never attempts to align two query plans.

Certification applies to the supplied snapshot, declared fact grain, selected measure and supported grammar. It makes no assertion about future data or universal SQL equivalence.

## 2. Audience and differentiator

The first users are analytics engineers and data-platform maintainers reviewing compiled SQL locally or in CI.

An ordinary comparison of grouped outputs cannot reveal offsetting record-level changes. Existing table comparison, lineage, provenance and equivalence tools address related problems. Tieout's proposed contribution is a small workflow combining automatic fact-grain comparison, exact gross accounting, evidence from both queries and direct inspection of dedupe ambiguity.

A non-blocking `docs/prior-art.md` may record independently verified comparisons. M1 has no web-research prerequisite, novelty veto or mid-build scope decision. Documentation must avoid unsupported claims about other products.

## 3. Milestone 1 product contract

### 3.1 Commands

```text
tieout OLD.sql NEW.sql --db SNAP.duckdb --fact T.C --measure M --by K
    [--parquet NAME=FILE]... [--unit SYMBOL]
    [--evidence-budget ROWS] [--out REVIEW.duckdb]
tieout show REVIEW.duckdb --fact ID
tieout example refactor DIR
```

The first command is the CI gate. `show` reads stored evidence without executing stored SQL. `example refactor` creates a deterministic demonstration directory containing `old.sql`, `new.sql`, `snap.duckdb`, `snap_ties.duckdb` and `aggregate_test.sql`.

M1 supports one fact column, one grouping column and one additive measure. The default evidence budget is 5,000,000 rows. An existing output file is refused. All user-visible paths in deterministic reports use logical source names.

### 3.2 Local execution and identity

- Use a fresh in-memory DuckDB connection and attach the supplied database read-only. Scratch relations belong exclusively to the in-memory session.
- Accept ordinary local database files and explicit local Parquet files. Resolve and validate paths before opening them. Reject remote schemes, SQL-supplied file readers, globs, external catalogs and extension commands.
- Every connection, including example generation and artifact inspection, disables `autoinstall_known_extensions`, `autoload_known_extensions` and `allow_community_extensions`. Verify the effective values through `duckdb_settings()` before processing inputs. Use the pinned distribution's bundled Parquet support only. Missing local support fails explicitly.
- Register approved Parquet inputs through application-owned code with file row numbers. Stage them locally before disabling further external access where supported. Never pass user SQL to DuckDB until it has passed the statement and function allowlist.
- Reject catalog views, macros, shadowed identity columns and unsupported relation types in M1. Use fully resolved catalog names for base relations.
- Identify DuckDB rows by `(relation, rowid)` and Parquet rows by `(relation, logical filename, file_row_number)`. Keep declared business keys separately for display.
- Fingerprint each referenced relation using a streaming SHA-256 digest of its schema and length-delimited, typed records ordered by physical identity. Include the physical identity with every record. Record row counts and exact DuckDB, sqlglot and Tieout versions. Reordering distinguishable rows must change the digest when their physical identities change.
- Use one consistent snapshot per run. Reject changed local inputs detected during capture. Artifact evidence is historical and bound to that capture. M1 does not promise that a rowid remains valid in another session.
- No telemetry, network requests, timestamps or random report identifiers. Input databases and SQL files remain untouched.

### 3.3 Supported SQL

The M1 frontend uses pinned sqlglot with the DuckDB dialect. It recognizes the following bounded grammar.

| Construct | M1 contract |
|---|---|
| Statement | One SELECT with optional nonrecursive named dimension CTEs |
| Fact | One direct base-table scan in the root FROM, with a declared integer fact key |
| Dimensions | Up to two INNER or LEFT equijoins, each directly keyed from the fact to a base table or supported dimension CTE |
| Dimension CTE | One base scan, direct column projections or `*`, optional simple filter and optional supported dedupe |
| Dedupe | `QUALIFY ROW_NUMBER() OVER (PARTITION BY dimension_key ORDER BY ...) = 1`, with one or two direct order columns and explicit or resolved DuckDB direction and NULL ordering |
| Filters | Conjunctions of supported column-to-literal comparisons and `IS NULL` / `IS NOT NULL` tests on the fact or ordinary joined dimensions |
| Group | Exactly one direct VARCHAR column, possibly nullable, projected under the declared output name |
| Measure | `SUM(column)`, `SUM(fact_integer * dimension_decimal)`, `COUNT(*)` or `COUNT(column)` |
| Output | Exactly the declared grouping column and measure, grouped by that column or its resolved alias |

The partition key of a deduplicated dimension must be its join key. Downstream predicates on deduplicated dimensions are deferred so that reachability can be determined independently of any tied winner. Joins between dimensions, joins on computed keys and additional join residuals are deferred.

An ordinary dimension may have multiple matches when the measure reads only fact columns or uses `COUNT(*)`. Such multiplicity is observable evidence. A dimension supplying a measure value must have at most one eligible row per non-NULL join key, verified against its filtered input or established by its supported dedupe. This permits ordinary product-price and rate lookups. Reject an unproven many-valued measure lookup.

Require the declared fact column to contain no NULLs and no duplicates on the snapshot. Reject a missing or invalid contract with exit 2. Reject ambiguous fact occurrences and any outer join placing the fact on its nullable side with exit 6. RIGHT joins are outside the M1 grammar.

Use exact signed integer and fixed-scale DECIMAL inputs. Restrict product expressions to combinations whose exact result type is supported by DuckDB and the replay evaluator. Require compatible measure families and units across sides. Convert exact results to integer units at a common scale without rounding. Overflow, incompatible scales and unsupported promotions fail explicitly. Counts use scale zero.

The allowlist is exhaustive. Unsupported syntax includes floating-point values and expressions, division, lossy casts, arbitrary scalar expressions, CASE, COALESCE, general windows, DISTINCT ON, HAVING, UNION and UNION ALL, nested aggregates, subqueries, recursive CTEs, LIMIT, sampling, additional output expressions, non-additive measures, volatile functions, UDFs, table functions and multiple statements. This includes NaN and infinite floating-point values. Every unsupported construct has a stable reason code and a source location. There is no fallback comparison.

### 3.4 Source preservation

Capture source offsets and line/column positions from the original token stream before resolution. Assign explicit source IDs to original scans, projections, expressions, predicates, joins and window clauses. Resolve only the small supported grammar against the catalog, retaining the original source IDs through normalization.

A source span must select the actual original construct or an explicitly documented enclosing construct. Tests compare against original syntax, including aliases, CTE references, star projections and QUALIFY. Missing reliable locations cause a fence error. Never infer provenance from copied AST object identity or a repeated keyword search.

## 4. Execution and correctness

### 4.1 Ordered pipeline

```text
Validate files, contract, grammar and source locations
  -> prepare dimension inputs and audit ties
  -> stop on active harmful ties
  -> execute original outputs and per-fact contributions
  -> check A and compare every fact/group state
  -> reconstruct changed facts from base rows
  -> checks B and C
  -> form cohorts, reconcile and optionally export evidence
```

No phase depends on an external service or a human decision.

### 4.2 Tie audit before comparison

Audit each supported dedupe over its complete filtered input. Use `RANK() = 1` with the original partition and ordering semantics. Preserve all first-ranked candidates.

Determine consumed columns from side-local references to grouping, measure and join expressions. A harmful partition has at least two first-ranked candidates whose consumed values differ under NULL-safe equality.

Compute reachability without selecting a tied winner. Use eligible fact rows, ordinary dimension joins and filters, and existence of eligible keys for required deduplicated joins. A partition is active when at least one fact can survive the permitted downstream operations and use that partition. A missing match on a LEFT join does not create a dependency on an unrelated partition.

- Active harmful ties produce exit 3 immediately. Report sorted source locations, partition keys, competing base identities and distinct affected fact counts. Do not run the original aggregate, contribution rewrite, evidence reconstruction or ledger.
- Report unreached harmful partitions separately as latent warnings. They do not block certification.
- For harmless ties, represent the witness by the complete sorted equivalence class of physical identities. Use its minimum identity solely as a canonical class label. Preserve the class before comparing or exporting witnesses. Never alter the query's ORDER BY.
- For `SUM(fact_column)`, report the sum of absolute non-NULL base amounts over distinct affected facts as exposed base value. This is an exposure descriptor, not a prediction of lost revenue. For other measures report the affected fact count and omit the amount.

The audit reports deterministic results at one and four DuckDB threads. No repeat execution is used to discover ambiguity.

### 4.3 Phase 1 and check A

For each side, execute the validated original SQL unchanged and separately emit a contribution query from the resolved query description. Preserve the original FROM, joins, filters and dimension semantics. Extend the final grouping with the fact key.

For every `(fact, group)` retain the following state.

| Field | Meaning |
|---|---|
| `present` | At least one input row reached this group |
| `mult` | Number of input rows, including rows with NULL measure arguments |
| `nonnull` | Number of non-NULL measure arguments, or `mult` for COUNT(*) |
| `value` | Exact SUM or COUNT result, retaining SQL NULL for all-NULL SUM |

Represent absent entries explicitly. Use NULL-safe grouping-key equality. A missing entry, a present all-NULL SUM and a present zero-valued SUM are distinct states.

**Check A** independently reassembles grouped output from the contribution states. Compare group presence and exact scalar values with the unmodified original output on each side. Preserve all-NULL SUM semantics. Duplicate output keys, NULL fact identities and any discrepancy fail with exit 4 and suppress the ledger.

Compare every fact and group across sides. A fact changes when any component of its contribution state changes. Also compare the two original output maps directly. Output divergence with no matching contribution change is an internal failure. No aggregate comparison may eliminate facts from this phase.

### 4.4 Exact ledger

For numerical accounting only, map absent and NULL contributions to zero while preserving their structural states separately.

```text
delta(f,g) = numeric_new(f,g) - numeric_old(f,g)
positive(f) = sum over groups of max(delta(f,g), 0)
negative(f) = sum over groups of max(-delta(f,g), 0)
gross(f) = max(positive(f), negative(f))
net = sum over facts and groups of delta(f,g)
gross = sum over facts of gross(f)
```

Compute all ledger sums using arbitrary-precision integer units. Format amounts at the declared common scale. Report per-group signed deltas, changed-fact count and the count of changed facts with zero gross.

A move of $100 between two groups contributes $100 gross. A $100 disappearance and a separate $100 duplication contribute $200 gross. A zero-value disappearance contributes zero gross and one structural change.

M1 has no tolerance switch. Exit 0 requires identical original outputs and identical per-fact states, successful checks and no active harmful ties.

### 4.5 Phase 2 and checks B and C

Use the complete changed-fact set from Phase 1. Restrict the fact scan to that set. Fetch dimension candidates by the needed keys, retaining full dedupe partitions and all eligible ordinary matches. The restricted grammar makes this reduction safe because every supported partition is keyed directly from the fact.

Use one small Python replay evaluator for the supported operators on the changed slice. It consumes source values and lookup candidates independently of the contribution emitter. It implements the permitted comparisons with SQL three-valued logic, INNER/LEFT matching, exact products, grouping and additive measures. It must never substitute Phase 1 contribution values for reconstructed results.

Assign each input and emitted row a deterministic stage-local identity derived from the fact identity, stage and ordered parent/witness identities. Record parent edges, match counts and the first stage at which a row stops surviving.

- A filter records TRUE, FALSE or NULL. FALSE and NULL rows stop at that stage.
- An INNER join with no match records a casualty. A LEFT join with no match records one surviving null-extended row.
- Ordinary joins retain every matching base identity and its multiplicity.
- A dedupe records its canonical winner class and the original ordered competing partition, including ranks and ordering values.
- Record NULL origins as base-column NULLs or null extension at a particular LEFT join. Keep the source span and actual base identity in the fact evidence.
- Preserve the fate of a filtered dimension candidate independently of the fact. A failed fact-to-dimension match is keyed by fact, candidate and join occurrence.

A fact-drop explanation is permitted only when that side has no surviving output rows for the fact. Losing extra copies while other copies survive is a multiplicity or filter change. The individual pruned copies remain available for inspection.

**Check B** compares the independently replayed contribution state of every changed fact and group against Phase 1, including absent entries, NULLs and multiplicity.

**Check C** verifies every recorded input identity at every stage. A filter has exactly one survivor or one casualty per input. An INNER join has its verified number of children or one zero-match casualty. A LEFT join has `max(1, matches)` children. Every child has exactly one recorded parent. The terminal rows equal the inputs used by check B.

A B or C failure returns exit 4. The checked Phase 1 ledger may be shown with an explicit reconstruction failure. Withhold cohorts and any claim of complete explanation.

### 4.6 Evidence budget

Charge materialized evidence rows across both sides, including retrieved candidates, competing partition members, stage rows, parent edges and casualties. Account for shared candidates once when retained once. Apply remaining-budget-plus-one guards to retrieval and incremental replay before retaining excess rows. The budget bounds retained evidence rows, not DuckDB's optimizer memory or the full-snapshot audit.

Overflow returns exit 5 and the exact Phase 1 ledger with `Evidence incomplete — budget exceeded`. Withhold partial cohorts, successful review artifacts and unexplained-zero claims. No sampling is permitted.

### 4.7 Evidence and cohort construction

A fact's evidence includes both side-local traces. Compare base identities using the shared snapshot relation and physical identity. Equivalence classes compare by their sorted member identities. Never compare occurrence IDs as cross-query join keys.

For each evaluated output expression, retain the contributing set of occurrence, relation and column references, together with observed base identities and evaluated values. A product records both operands. COUNT(*) records row membership explicitly. A billing/shipping role swap remains visible when the underlying witness sets are identical.

Use the following structural evidence categories.

| Category | Grouping information |
|---|---|
| `CASUALTY` | Side, original source span, fatal kind, predicate truth value and structural NULL origin |
| `WITNESS_DIFF` | Relation, side-local occurrence and observed fate kind with source span |
| `MULT_CHANGE` | Direction of multiplicity change and contributing join or filter spans |
| `ORIGIN_CHANGE` | Group or measure role and side-local origin column sets with expression spans |
| `EXPR_CHANGE` | Measure form, expression spans and changed evaluated-result kind |
| `STATE_CHANGE` | Presence, NULL-state or non-NULL-count transition with the supporting source and replay evidence |

Cohort keys consist only of canonical structural categories, side-local source references and movement shape. Never include fact IDs, row IDs, literal group values, customer keys, timestamps, computed amounts, raw match counts, winner identities or other row-specific values. Store those details exclusively in fact-level evidence. Deduplicate repeated structural categories before forming a key.

A uniform defect across distinct facts must produce one cohort when its structural evidence and movement shape are the same. The renderer may summarize the observed group labels within that cohort.

Targeted counter-witness inspection covers complete competing dedupe partitions and single-table dimension filter fates. Report a base row as absent from a side only when its absence has actually been established. General multi-join backward tracing is deferred.

Every changed fact belongs to exactly one cohort supported by its reconstructed traces, or is explicitly unexplained. A generic movement label alone is insufficient evidence.

```text
gross = sum(cohort gross) + unexplained gross
changed facts = sum(cohort members) + unexplained facts
```

Both unexplained gross and unexplained fact count must be zero before complete reconciliation can be reported. An uncovered zero-value change is an exit 4 failure.

Render a directional transfer only when every member has one losing and one gaining group with equal absolute movement and the same direction between the displayed group labels. Otherwise render signed group vectors or a structural-change summary. Offset notes require exactly opposite complete signed group vectors. Avoid causal blame percentages and invented transaction pairings.

Sort cohorts by descending gross followed by canonical structural signature. Sort members, ties, witnesses and source references explicitly. Reports use deterministic formatting independent of terminal color and thread count.

### 4.8 Review artifact

`--out` writes a new local DuckDB file only after successful reconstruction. Build it at a temporary path and publish it atomically without overwriting an existing file.

Use a compact, versioned schema with `meta`, `sources`, `fact_delta`, `cohort` and `evidence` tables. Canonical JSON payload columns may hold nested typed evidence. Include the contract, fingerprints, tool versions, original SQL, check statuses, normalized contribution states, member assignments, row identities, competing candidates and source spans needed by `show`.

`tieout show REVIEW.duckdb --fact ID` displays both sides, including the actual grouping and measure sources, relevant casualties, match counts and competing winners. Open the artifact read-only. Validate its format before reading it. M1 provides inspection only. Independent artifact re-verification requires a later schema with sufficient replay material.

Artifacts may contain local business data. They stay outside version control and are never transmitted by Tieout.

### 4.9 Exit codes

| Code | Meaning |
|---|---|
| 0 | Certified identical under the declared contract |
| 1 | At least one monetary or structural change, fully reconstructed and reconciled |
| 2 | Invalid invocation, input, output destination or fact/measure contract |
| 3 | Active harmful tie detected before comparison |
| 4 | Execution, exactness, invariant or evidence reconstruction failure |
| 5 | Evidence budget exceeded after successful check A |
| 6 | Unsupported SQL or input feature, with stable reason and source location where applicable |

Validation runs before the tie audit. The tie audit short-circuits comparison. Check A precedes evidence collection. Failures within a phase take precedence over success in that phase. Never disguise an internal failure as a tie or a completed comparison.

## 5. Milestone 1 Verification & Demo Contract

This section is the release acceptance specification. All commands and tests below must run on Ubuntu using the installed console script, local files and bundled dependencies. No service accounts, secrets, live databases, network fixtures or owner-operated steps are required.

### 5.1 Runnable acceptance demo

After the Python scaffold installs its pinned dependencies, execute the following from a clean checkout in a disposable working directory.

```bash
set -eu
python -m pip install --no-index --no-deps --no-build-isolation .
tieout example refactor ./demo
cd demo

python - <<'PY'
import duckdb
from pathlib import Path
con = duckdb.connect('snap.duckdb', read_only=True, config={
    'autoinstall_known_extensions': 'false',
    'autoload_known_extensions': 'false',
    'allow_community_extensions': 'false',
})
assert con.execute(Path('aggregate_test.sql').read_text()).fetchall() == [(True,)]
con.close()
PY

status=0
tieout old.sql new.sql --db snap.duckdb --fact orders.order_id --measure revenue --by region --unit '$' --out review.duckdb > ledger.txt || status=$?
test "$status" -eq 1
cat ledger.txt
tieout show review.duckdb --fact 10482

tieout old.sql old.sql --db snap.duckdb --fact orders.order_id --measure revenue --by region --unit '$'

status=0
tieout old.sql old.sql --db snap_ties.duckdb --fact orders.order_id --measure revenue --by region --unit '$' > ties.txt || status=$?
test "$status" -eq 3
cat ties.txt
```

PR6 commits this sequence as the executable acceptance test. CI must additionally assert the exact approved report bytes and artifact contents. A demonstration returning an unexpected exit code fails the build.

### 5.2 Seeded fixture and arithmetic

The example generator creates synthetic orders, addresses and an ordinary auxiliary dimension. Old and new queries select different address winners by creation and update ordering. The new query also applies a NULL-sensitive status filter and has a separate dimension join with duplicate matches. Stable orders ensure four output regions on both sides.

| Changed population | Facts | Gross | Expected observation |
|---|---:|---:|---|
| East to West | 37 | $18,420.00 | Address winner changed |
| West to East | 52 | $18,420.00 | Address winner changed |
| North disappearance | 14 | $29,740.00 | NULL status fails the new filter |
| North duplication | 9 | $29,740.00 | Two ordinary dimension matches |
| Total | 112 | $96,320.00 | Net $0.00 |

The fixture contains four disjoint changed populations. Its generated amounts sum exactly to the displayed totals. The opposing region transfers cancel per group. The North losses and duplications cancel per group. `aggregate_test.sql` checks NULL-safe equality of the complete grouped output maps in both directions and verifies four result rows on each side.

The ledger must contain these exact lines.

```text
Net $0.00
Gross $96,320.00
Changed facts 112
Structural-only facts 0
Unexplained $0.00 (0 facts)
```

The remaining output must contain four reconciled cohorts, both exact offset relationships and successful A, B and C checks. The report must identify the new NULL filter and the fan-out join using source spans.

`show` for order 10482 must demonstrate a $612.00 move from East to West. The fixture uses address business keys 88 and 91 for the two winners. Display both actual physical identities, the original order clauses, their competing candidates, ranks, values and correct SQL locations. Business keys must never be presented as physical rowids unless they actually coincide.

The clean self-comparison exits 0. The tie variant introduces an active first-place tie with different consumed regions in the old query. Its self-comparison exits 3, identifies the tied candidates, and contains no contribution ledger or success claim.

### 5.3 Required real-path tests

Every end-to-end case builds its own local fixture, invokes the installed `tieout` executable in a subprocess and checks status, stdout, stderr and any requested artifact. Use real DuckDB and sqlglot. Do not mock or monkeypatch the core, database, parser, audit or checks.

| ID | Required case and acceptance |
|---|---|
| V01 | Clean self-diff and alias-only rewrites exit 0 with no changed facts |
| V02 | Opposing equal transfers leave original outputs equal and produce the hand-calculated positive gross |
| V03 | NULL disappearance and join duplication cancel numerically while retaining separate evidence |
| V04 | Changing the supported dedupe order across renamed CTEs exposes both competing source rows |
| V05 | Active harmful ties exit 3 before comparison at one and four threads, with identical bytes and no ledger |
| V06 | An unreachable harmful partition warns without blocking; identical consumed values expose one sorted harmless witness class |
| V07 | Billing and shipping swap roles with identical witness sets; the grouping origin changes |
| V08 | Absent versus zero, all-NULL SUM versus zero, disappearing all-NULL groups, zero-value fan-out and COUNT(*) versus COUNT(nullable_column) each prevent false certification |
| V09 | Duplicate and NULL fact keys exit 2; nullable-side fact joins, ambiguous scans and many-valued measure lookups exit 6 |
| V10 | A verified N:1 price lookup and exact integer-times-DECIMAL measure reconcile correctly |
| V11 | A LEFT miss is distinguished from a stored NULL; partial copy pruning never yields a fact-drop category for a surviving fact |
| V12 | One-to-many movement prints signed group vectors without a fabricated transfer arrow |
| V13 | A tiny evidence budget exits 5, preserves the successful Phase 1 summary byte-for-byte and writes no partial review artifact |
| V14 | Unsupported syntax suite includes HAVING, UNION ALL, division, floats including nonfinite values, volatile functions, external readers and multiple statements |
| V15 | Every source span selects its original construct correctly after alias and CTE resolution |
| V16 | Reordered distinguishable physical records change the fingerprint; read-only inputs retain their original bytes |
| V17 | A uniform defect across at least 1,000 distinct fact IDs, amounts, candidate IDs and timestamps yields one structural cohort |
| V18 | The complete acceptance demo matches approved output bytes and ordered logical review tables, including both offset pairs |
| V19 | Local Parquet registration retains filename and physical row number; remote input schemes are rejected before access |
| V20 | A shared candidate that matches one fact and misses another has correctly scoped evidence |

Core-level negative tests additionally introduce a deliberately wrong contribution query against real DuckDB, a missing replay row and an incorrect parent multiplicity. Require check A, B and C respectively to reject them. Exercise the failure paths through the actual check functions without production fault-injection switches.

An internal test must assert that every Phase 1 and Phase 2 spine identity is non-NULL. Another must verify that output divergence, contribution-state divergence and unexplained zero-value facts can never produce exit 0.

### 5.4 Independent generated verification

Use bounded, derandomized Hypothesis strategies over small typed source rows and a finite set of supported SQL templates. Generate NULLs, duplicate dimension matches, signed amounts, zero values, tied ordering keys and nullable group labels. Use at least 100 examples per core property in CI, with `database=None` and `deadline=None`.

An independent test-only evaluator enumerates eligible matches and tied winners for these templates directly from fixture records. It must not import the production SQL emitter, replay evaluator or ledger implementation.

Prove the following properties against the generated cases.

1. The contribution states and original output maps agree with the independent fixture evaluator on supported deterministic cases.
2. Net, gross and structural changes equal independently calculated integer-unit results.
3. Active harmful partitions agree with direct enumeration under the defined reachability and consumed-column rules.
4. Every reconstructed fact has correct terminal multiplicity, first-death evidence and non-NULL fact identity.
5. Cohort membership partitions the changed facts exactly and conserves both gross and changed-fact count.
6. Stable inputs produce identical report bytes and ordered logical artifact contents at one and four DuckDB threads, including tie-blocked runs.

Use a small family of SQL templates and explicit alias, ordering, filter and join variations. A general SQL grammar generator and a full Python SQL interpreter are outside M1.

### 5.5 Offline, compatibility and scale checks

- Verify all three extension settings on every production connection path. Run installed-CLI acceptance tests inside a network-isolated Ubuntu test environment with dependencies already installed. Python socket blocking is additional coverage only. The CLI subprocess and native DuckDB execution must share the network restriction.
- Run `pytest`, `ruff` and strict type checking on `tieout/core` using the Python scaffold. Test on Ubuntu with Python 3.11 and 3.12. Keep exact runtime dependency pins in the project's dependency configuration.
- Commit a small clean-room suite of supported and intentionally fenced dbt-style and analytical SQL examples with synthetic catalogs. Ordinary pytest tests assert the expected result and reason code of each case. No external SQL corpus, scraping job or specialized workflow is required.
- Generate a one-million-order snapshot using DuckDB `range()` and SQL expressions. Change a fixed 100 facts using a supported dimension refactor. Assert all 100 changed facts are found, check A covers the complete snapshot and the evidence scan contains only their required fact rows and complete matching dimension partitions.
- For the scale fixture with at most two ordinary matches and two candidates per required dimension key, assert explicit expected stage counts and an overall retained-evidence bound of 32 rows per changed fact. Test a high-fan-out fixture separately against the budget. Record elapsed time for information only.
- Compare review artifacts by canonical ordered table contents. DuckDB file bytes are not a reproducibility guarantee.

## 6. Delivery plan

Six small PRs deliver M1. Each PR must change fewer than 400 non-test code lines, counting additions and deletions in production source, scripts and configuration. Tests and documentation are tracked separately. Generated production code and opaque SQL strings count toward the same engineering budget. Keep implementations readable and remove optional features before exceeding the cap.

| PR | Production budget | Deliverable | Merge evidence |
|---|---:|---|---|
| 1 | 360 | Python package, offline session, local inputs, physical fingerprints, narrow frontend, source IDs and fence | V09, V14–V16 and V19 frontend/session portions |
| 2 | 330 | Dimension preparation, cardinality validation, reachable tie audit and canonical winner classes | V05, V06 and lookup validation |
| 3 | 350 | Console comparison, original execution, contribution emitter, check A, exact state comparison and summary | V01, V02, V08, V10 and broken-rewrite negative test |
| 4 | 380 | Changed-slice replay, first deaths, witness classes, targeted competitors, checks B/C and budget | V03, V04, V11, V13, V20 and negative reconstruction tests |
| 5 | 370 | Structural cohort formation, honest rendering, compact review artifact and show command | V07, V12, V17 and evidence inspection tests |
| 6 | 260 | Seeded example command, acceptance packaging and release documentation | V18, complete verification matrix, generated properties, compatibility and scale tests |

Before PR5, intermediate commands may expose development summaries but must never claim full M1 certification without all required checks. Every merged PR keeps earlier applicable tests green. The complete test suite is mandatory for M1 acceptance.

Use existing Python scaffold automation and its standard test entry points. All build, fixture generation, checks and demonstration steps are automatic. No `owner_run` tasks, manual benchmark collection or mid-milestone approvals are required.

## 7. Explicit non-goals and later work

M1 excludes remote warehouses, remote files, live services, arbitrary SQL execution, uploaded results, SQL equivalence proofs, automatic root-cause claims, plan alignment, counterfactual edit attribution, sampling and LLM-generated explanations.

The following candidates remain outside the M1 acceptance gate.

- **SQL breadth.** HAVING, UNION ALL, DISTINCT ON, general CTE graphs, fact-keyed intermediate aggregation, nested branches, broader scalar expressions and more join forms. A future HAVING implementation must reuse the full-snapshot group gate during changed-slice reconstruction.
- **Numerics.** Floating-point support requires a separately specified summation bound, explicit nonfinite-value rejection and independent verification before it can enter the grammar.
- **Evidence.** General counter-witness tracing, standalone SQL probes and artifact re-verification require dedicated contracts and corruption tests.
- **Integration.** dbt manifests, licensed external corpora, additional benchmarks and multi-measure reporting are evaluated after M1 demonstrates adoption and correctness.

No M1 acceptance test depends on completing these extensions.

## 8. Failure policy and repository hygiene

A result that cannot be proven within the supported contract must fail explicitly. Missing explanatory coverage, an invalid reconstruction or exact arithmetic failure cannot be hidden behind a warning. Scope growth is justified by reproducible unsupported cases rather than speculative feature breadth.

The public repository contains only Tieout source, documentation, clean-room SQL and seeded synthetic fixture builders. Never commit generated databases, review files, real business records, proprietary SQL, credentials or private findings. Keep issues, branches and commits focused on the project's own public behavior. Use only local owned, open-source or emulated inputs for testing.

The single C3 decision authorizes creation of `NEW:tieout` and the six-PR M1 implementation. Package publication, external announcements and distribution of user artifacts are outside that authorization. M1 is complete when the installed local CLI passes the entire verification contract without external services or manual intervention.

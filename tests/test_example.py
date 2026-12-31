"""M1 §5.1, using a fresh offline install and an independent demo oracle."""
import errno
import json
import os
import shutil
import subprocess
import sys
from hashlib import sha256
from pathlib import Path

import pytest
from test_reconcile import dump_artifact

from tieout import cli
from tieout.core.snapshot import connect
from tieout.example import refactor

FLAGS = ("--fact", "orders.order_id", "--measure", "revenue", "--by", "region", "--unit", "$")
FINGERPRINTS = {
    "addresses": (8, "41c9ae48a2276a181ea7874297b0592977590230ad103556c3baf046eab3c3e8"),
    "channels": (3, "399cc7d9fc4525c71c801127fddef1c17c75cac5866ab60b112f26fc538cd2e4"),
    "orders": (116, "0c6db47ab2c4e647cfb95d29b2f82f391b5fae8aceab85c16962c48abc36b7aa"),
}
VERSIONS = ("0.1.0", "1.4.3", "28.0.0")
GROUP_TOTALS = {"East": 1852000, "North": 5958000, "South": 10000, "West": 1852000}
ADDR_JOIN, CHAN_JOIN = {"old": "join old:7:1-7:47", "new": "join new:8:1-8:47"}, "join new:9:1-9:47"
REGION, MEASURE = {"old": "column old:5:8-5:16", "new": "column new:6:8-6:16"}, {"old": "expression old:5:28-5:41", "new": "expression new:6:28-6:41"}
SCAN, QUALIFY = {"old": "scan old:6:6-6:14", "new": "scan new:7:6-7:14"}, {"old": "qualify old:3:5-3:97", "new": "qualify new:4:5-4:97"}
CURRENT, PAID = "predicate new:3:11-3:28", "predicate new:10:7-10:24"
STATE_GAIN = ("STATE_CHANGE", "absent", "present", "nonnull_inc", *MEASURE.values())
STATE_LOSS = ("STATE_CHANGE", "present", "absent", "nonnull_dec", *MEASURE.values())
CHAN_DIFF = ("WITNESS_DIFF", "channels", CHAN_JOIN, "relation_unjoined", "old")
TRANSFER = (STATE_GAIN, STATE_LOSS, ("WITNESS_DIFF", "addresses", ADDR_JOIN["new"], "outranked", QUALIFY["old"]))
COHORTS = (
    (1, 2974000, 9, "gain", "vector 'North' +$29,740.00", [("North", 2974000)],
     (("MULT_CHANGE", "increase", CHAN_JOIN), ("STATE_CHANGE", "present", "present", "nonnull_inc", *MEASURE.values()), CHAN_DIFF)),
    (2, 2974000, 14, "loss", "vector 'North' -$29,740.00", [("North", -2974000)],
     (("CASUALTY", "new", PAID, "fact_drop_filter", "NULL", "base_null:orders.status"), STATE_LOSS,
      ("WITNESS_DIFF", "addresses", ADDR_JOIN["old"], "no_terminal", ADDR_JOIN["new"]))),
    (3, 1842000, 52, "transfer_1_to_1", "transfer 'West' -> 'East'", [("East", 1842000), ("West", -1842000)],
     (*TRANSFER, ("WITNESS_DIFF", "addresses", ADDR_JOIN["old"], "filtered_in_dim", CURRENT), CHAN_DIFF)),
    (4, 1842000, 37, "transfer_1_to_1", "transfer 'East' -> 'West'", [("East", -1842000), ("West", 1842000)],
     (*TRANSFER, ("WITNESS_DIFF", "addresses", ADDR_JOIN["old"], "outranked", QUALIFY["new"]), CHAN_DIFF)),
)

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))
def amount(cents):
    return f"${cents // 100:,}.{cents % 100:02}"
def report(changed):
    gross, count, verdict = (9632000, 112, "changes detected") if changed else (0, 0, "identical")
    lines = [f"Phase 1 summary: {verdict}", "Check A: passed", "Grouped output: identical",
             *(f"Group '{g}' {amount(cents)} → {amount(cents)} (delta $0.00)" for g, cents in GROUP_TOTALS.items()),
             "Net $0.00", f"Gross {amount(gross)}", f"Changed facts {count}", "Structural-only facts 0",
             "Unexplained $0.00 (0 facts)", "Check B: passed", "Check C: passed"]
    if changed:
        lines += [f"Cohort {cid}: gross {amount(cents)} facts={n} shape={shape} {movement} | "
                  + "; ".join(f"{k}({', '.join(fs)})" for k, *fs in cats) for cid, cents, n, shape, movement, _, cats in COHORTS]
        lines += [f"Offset: Cohort {i} and Cohort {j} have opposite group vectors" for i, j in ((1, 2), (3, 4))]
    lines.append("Metadata Tieout 0.1.0 DuckDB 1.4.3 sqlglot 28.0.0")
    lines.extend(f"Relation {name} rows={rows} fingerprint={digest}"
                 for name, (rows, digest) in sorted(FINGERPRINTS.items()) if changed or name != "channels")
    return ("\n".join(lines) + "\n").encode()
def sources(sql, side):
    new, (window, col) = side == "new", (4, "updated_at") if side == "new" else (3, "created_at")
    select, order = window + 2, f"ORDER BY {col} DESC NULLS LAST"
    expected = [
        ("scan", 2, 19, "addresses"), *([("column", 3, 11, "is_current"), ("predicate", 3, 11, "is_current = TRUE")] if new else []),
        ("column", window, 45, "customer_id"), ("column", window, 66, col), ("order", window, 57, order),
        ("qualify", window, 5, f"QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id {order}) = 1"),
        ("projection", 2, 12, "*"), ("scan", select + 1, 6, "orders o"), ("scan", select + 2, 6, "picked a"),
        ("column", select + 2, 18, "o.customer_id"), ("column", select + 2, 34, "a.customer_id"),
        ("join", select + 2, 1, "JOIN picked a ON o.customer_id = a.customer_id"),
        *([("scan", 9, 6, "channels c"), ("column", 9, 20, "o.channel_id"), ("column", 9, 35, "c.channel_id"),
           ("join", 9, 1, "JOIN channels c ON o.channel_id = c.channel_id"),
           ("column", 10, 7, "o.status"), ("predicate", 10, 7, "o.status = 'paid'")] if new else []),
        ("column", select, 8, "a.region"), ("projection", select, 8, "a.region AS region"),
        ("column", select, 32, "o.amount"), ("expression", select, 28, "SUM(o.amount)"),
        ("projection", select, 28, "SUM(o.amount) AS revenue"), ("column", 11 if new else 8, 10, "a.region"),
    ]
    lines = sql.splitlines(keepends=True)
    for sid, (kind, line, start_col, text) in enumerate(expected):
        start = sum(map(len, lines[:line - 1])) + start_col - 1
        assert sql[start:start + len(text)] == text
        yield side, sid, kind, start, start + len(text), line, start_col, line, start_col + len(text), text
def partitions():
    addresses = ((88, "East", "2025-02-01", "2025-02-02", True), (91, "West", "2025-01-01", "2025-03-01", True),
                 (92, "West", "2025-02-01", "2025-02-02", False), (93, "East", "2025-01-01", "2025-03-01", True),
                 (94, "North", "2025-01-01", "2025-01-02", True))
    for side, rowids in (("old", [(0, 1), (2, 3), (4,)]), ("new", [(1, 0), (3, 2), (4,)])):
        join, qualify = ADDR_JOIN[side], QUALIFY[side]
        for key, ids in enumerate(rowids, 1):
            events, counters = [], []
            for rank, rowid in enumerate(ids, 1):
                business, region, created, updated, current = addresses[rowid]
                extra = {"created_at": created} if side == "old" else {"is_current": current, "updated_at": updated}
                identity = ["addresses", rowid]
                fields = {"business_keys": {"address_id": business}, "physical_identity": identity, "values": {"customer_id": key, "region": region, **extra}}
                if side == "new" and rowid == 2:
                    events.append(("Filtered", CURRENT, dict(fields, truth="FALSE")))
                    counters.append((identity, "filtered_in_dim", CURRENT))
                else:
                    events.append(("Competitor", qualify, dict(fields, rank=rank)))
                    if rank == 2:
                        counters.append((identity, "outranked", qualify))
            yield [("Partition", join, {"key": key, "occurrence": "a", "relation": "addresses", "winner_class": [["addresses", ids[0]]], "counter_witnesses": counters}), *events]
    for key, ids in ((1, (0,)), (2, (1, 2))):
        yield [("Partition", CHAN_JOIN, {"key": key, "occurrence": "c", "relation": "channels", "winner_class": [], "counter_witnesses": []}),
               *(("Candidate", CHAN_JOIN, {"business_keys": {"entry_id": i + 1}, "physical_identity": ["channels", i], "values": {"channel_id": key}}) for i in ids)]
def fact_events(side, fid, rowid, region, cents, aid, key, channels, digests, dropped):
    order, address, pid, join = ["orders", rowid], ["addresses", aid], key - 1 + (3 if side == "new" else 0), ADDR_JOIN[side]
    events = [
        ("Group source", REGION[side], {"columns": ["a@picked:addresses.region"], "form": "column"}),
        ("Measure source", MEASURE[side], {"columns": ["o@orders:orders.amount"], "form": "sum_col"}),
        ("Fact", SCAN[side], {"fact_id": fid, "occurrence": "o", "relation": "orders", "physical_identity": order, "dropped": dropped}),
        ("Lookup", join, {"occurrence": "a", "partition_id": pid, "partition_sha256": digests[pid]}),
        ("Join", join, {"kind_of_join": "inner", "matches": 1, "parent": [order]}),
    ]
    if side == "new":
        cpid = 6 if channels == [0] else 7
        events += [("Lookup", CHAN_JOIN, {"occurrence": "c", "partition_id": cpid, "partition_sha256": digests[cpid]}),
                   ("Join", CHAN_JOIN, {"kind_of_join": "inner", "matches": len(channels), "parent": [order, address]})]
    if dropped:
        return [*events, ("Casualty", PAID, {"fatal": "fact_drop_filter", "truth": "NULL", "value": None, "null_origin": "base_null:orders.status", "parent": [order, address, ["channels", 0]]})]
    operand = amount(cents).removeprefix("$").replace(",", "")
    for channel in channels if side == "new" else [None]:
        member = {"o": order, "a": address} | ({} if channel is None else {"c": ["channels", channel]})
        events += [("Terminal", MEASURE[side], {"group": region, "units": cents, "operands": [operand], "membership": member}),
                   ("Origin group", REGION[side], {"occurrence": "a", "relation": "addresses", "column": "region", "witness": address, "value": region}),
                   ("Origin measure", MEASURE[side], {"occurrence": "o", "relation": "orders", "column": "amount", "witness": order, "value": operand})]
    return events
def expected_review(sql):
    meta = {
        "checks": {"check_a": "passed", "check_b": "passed", "check_c": "passed", "reconciled": True},
        "contract": {"by": "region", "fact": "orders.order_id", "family": "sum", "measure": "revenue", "scale": 2, "unit": "$"},
        "fingerprints": FINGERPRINTS, "format": "tieout.review", "offsets": [[1, 2], [3, 4]],
        "outputs": {"old": [11, 14], "new": [19, 22]}, "schema_version": 5, "sql": sql, "ties": [], "versions": VERSIONS,
        "summary": {
            "changed_facts": 112, "gross": 9632000, "net": 0, "groups": [(g, 0) for g in GROUP_TOTALS],
            "outputs_equal": True,
            "group_transitions": [(g, (True, cents), (True, cents)) for g, cents in GROUP_TOTALS.items()],
        },
    }
    parts, facts, evidence, absent = list(map(canonical, partitions())), [], [], (False, 0, 0, None)
    digests = [sha256(part.encode()).hexdigest() for part in parts]
    populations = (
        (10482, 4, "East", "West", 1, 0, 1, [61200] + [49467] * 24 + [49466] * 12), (11000, 3, "West", "East", 2, 2, 3, [35424] * 4 + [35423] * 48),
        (12000, 2, "North", "North", 3, 4, 4, [212429] * 8 + [212428] * 6), (13000, 1, "North", "North", 3, 4, 4, [330445] * 4 + [330444] * 5),
    )
    for first, cid, old, new, key, old_aid, new_aid, amounts in populations:
        copies = {1: 2, 2: 0, 3: 1, 4: 1}[cid]
        for fid, cents in enumerate(amounts, first):
            old_state, new_state = (True, 1, 1, cents), (True, copies, copies, cents * copies) if copies else absent
            states = [(old, old_state, new_state)] if old == new else sorted([(old, old_state, absent), (new, absent, new_state)])
            delta = [(old, (copies - 1) * cents)] if old == new else sorted([(old, -cents), (new, cents)])
            rowid = len(facts)
            facts.append((fid, cid, str(cents), False, canonical(states), canonical(delta)))
            evidence.append((fid, canonical({"old": fact_events("old", fid, rowid, old, cents, old_aid, key, [0], digests, False),
                                             "new": fact_events("new", fid, rowid, new, cents, new_aid, key, [1, 2] if copies == 2 else [0], digests, not copies)})))
    return {"meta": [(k, canonical(v)) for k, v in sorted(meta.items())], "sources": [r for s in ("new", "old") for r in sources(sql[s], s)],
            "cohort": [(cid, str(cents), n, shape, canonical((shape, cats)), canonical(vec)) for cid, cents, n, shape, _, vec, cats in COHORTS],
            "fact_delta": facts, "partitions": list(enumerate(parts)), "evidence": evidence}
def expected_inspection(review):
    lines = ["Fact 10482: cohort=4 gross=$612.00 shape=transfer_1_to_1", "Group 'East' -$612.00", "Group 'West' +$612.00"]
    texts = {f"{kind} {side}:{line}:{col}-{end_line}:{end_col}": text for side, _, kind, _, _, line, col, end_line, end_col, text in review["sources"]}
    payload = json.loads(dict(review["evidence"])[10482])
    present, absent = "present=True mult=1 nonnull=1 value=$612.00", "present=False mult=0 nonnull=0 value=NULL"
    for side, states, partition_ids in (("old", (present, absent), (0,)), ("new", (absent, present), (3, 6))):
        lines.extend([f"Side {side}:", f"  'East' {states[0]}", f"  'West' {states[1]}"])
        for kind, ref, fields in payload[side] + [ev for pid in partition_ids for ev in json.loads(review["partitions"][pid][1])]:
            if "physical_identity" in fields:
                fields["physical_identity"] = tuple(fields["physical_identity"])
            lines.append(f"  {kind}: {ref} {texts[ref]!r} " + " ".join(f"{k}={v!r}" for k, v in fields.items()))
    return ("\n".join(lines) + "\n").encode()


def test_v18_offline_installed_refactor(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    checkout, target, demo = (tmp_path / name for name in ("checkout", "install", "demo"))
    shutil.copytree(repo / "src", checkout / "src", ignore=shutil.ignore_patterns("__pycache__", "*.egg-info"))
    for name in ("pyproject.toml", "README.md"):
        shutil.copyfile(repo / name, checkout / name)
    env = dict(os.environ, PYTHONPATH=str(target), PIP_CONFIG_FILE=os.devnull, PIP_DISABLE_PIP_VERSION_CHECK="1", PIP_NO_CACHE_DIR="1")
    install = subprocess.run([sys.executable, "-m", "pip", "install", "--no-index", "--no-deps", "--no-build-isolation", "--target", str(target), "."],
                             cwd=checkout, env=env, capture_output=True, timeout=120, check=False)
    assert install.returncode == 0 and b"Successfully installed tieout-" in install.stdout and install.stderr == b"", install
    tieout = target / "bin" / "tieout"

    def run(argv, code, cwd=demo, stderr=b""):
        result = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, timeout=30, check=False)
        assert result.returncode == code and result.stderr == stderr, result
        return result.stdout
    assert run([tieout, "example", "refactor", "./demo"], 0, tmp_path) == b""
    names = {"old.sql", "new.sql", "snap.duckdb", "snap_ties.duckdb", "aggregate_test.sql"}
    assert {p.name for p in demo.iterdir()} == names
    original = {name: (demo / name).read_bytes() for name in names}
    oracle = """from decimal import Decimal; from pathlib import Path; import duckdb
flags = dict.fromkeys(('autoinstall_known_extensions', 'autoload_known_extensions', 'allow_community_extensions'), 'false')
with duckdb.connect('snap.duckdb', read_only=True, config=flags) as db:
    assert dict(db.execute('SELECT name, value FROM duckdb_settings()').fetchall()).items() >= flags.items()
    assert db.execute(Path('aggregate_test.sql').read_text()).fetchall() == [(True,)]
    expected = [(r, Decimal(a)) for r, a in [('East', '18520'), ('North', '59580'), ('South', '100'), ('West', '18520')]]
    assert all(sorted(db.execute(Path(p).read_text()).fetchall()) == expected for p in ('old.sql', 'new.sql'))"""
    assert run([sys.executable, "-c", oracle], 0) == b""
    assert run([tieout, "old.sql", "new.sql", "--db", "snap.duckdb", *FLAGS, "--out", "review.duckdb"], 1) == report(True)
    review, expected = demo / "review.duckdb", expected_review({s: original[f"{s}.sql"].decode() for s in ("old", "new")})
    assert dump_artifact(review) == expected
    before_show = review.read_bytes()
    expected_cohorts = {
        "1": range(13000, 13009),
        "2": range(12000, 12014),
        "3": range(11000, 11052),
        "4": range(10482, 10519),
    }
    listed = {}
    for cid, ids in expected_cohorts.items():
        listed[cid] = run([tieout, "show", "review.duckdb", "--cohort", cid], 0)
        assert listed[cid] == "".join(f"{fid}\n" for fid in ids).encode()
        assert review.read_bytes() == before_show
    all_ids = [int(line) for raw in listed.values() for line in raw.decode().splitlines()]
    assert len(all_ids) == len(set(all_ids)) == 112
    first_cohort4 = listed["4"].decode().splitlines()[0]
    assert first_cohort4 == "10482"
    assert run([tieout, "show", "review.duckdb", "--fact", first_cohort4], 0) == expected_inspection(expected) and review.read_bytes() == before_show

    for threads in ("1", "4"):
        threaded = tmp_path / f"review_t{threads}.duckdb"
        assert run([tieout, "old.sql", "new.sql", "--db", "snap.duckdb", *FLAGS, "--threads", threads, "--out", str(threaded)], 1) == report(True)
        threaded_before = threaded.read_bytes()
        for cid, expected_bytes in listed.items():
            assert run([tieout, "show", str(threaded), "--cohort", cid], 0) == expected_bytes
        assert threaded.read_bytes() == threaded_before

    for unknown in ("5", "99"):
        assert run([tieout, "show", "review.duckdb", "--cohort", unknown], 2, stderr=b"COHORT_NOT_FOUND\n") == b""
    for invalid_name in ("0", "-1", "04", "abc", "Cohort 4", ""):
        assert run([tieout, "show", "review.duckdb", "--cohort", invalid_name], 2, stderr=b"CONTRACT\n") == b""
    for bad_args, needle in (
        (["review.duckdb"], b"one of the arguments --fact --cohort is required"),
        (["review.duckdb", "--fact", "10482", "--cohort", "4"], b"not allowed with argument"),
        (["review.duckdb", "--cohort", "4", "--fact", "10482"], b"not allowed with argument"),
    ):
        bad = subprocess.run([tieout, "show", *bad_args], cwd=demo, env=env, capture_output=True, timeout=30, check=False)
        assert bad.returncode == 2 and bad.stdout == b"" and needle in bad.stderr, bad
    assert b"--cohort NAME" in b" ".join(run([tieout, "--help"], 0).split())
    assert b"--cohort NAME" in b" ".join(run([tieout, "show", "--help"], 0).split())
    assert review.read_bytes() == before_show
    assert run([tieout, "old.sql", "old.sql", "--db", "snap.duckdb", *FLAGS], 0) == report(False)
    tie_line = "Active harmful tie qualify {0}:3:5-3:97 join {0}:7:1-7:47 partition='1' members=[('addresses', 0), ('addresses', 1)] affected facts=37 exposed base value=18420.00\n"
    assert run([tieout, "old.sql", "old.sql", "--db", "snap_ties.duckdb", *FLAGS, "--out", "tied.duckdb"], 3) == (tie_line.format("old") + tie_line.format("new")).encode()
    assert run([tieout, "example", "refactor", "."], 2, stderr=b"OUTPUT_EXISTS\n") == b""
    assert {p.name for p in demo.iterdir()} == names | {review.name} and {n: (demo / n).read_bytes() for n in names} == original

def test_example_refactor_errors(tmp_path, monkeypatch, capsys):
    def fail_fs(*_args, **_kwargs):
        raise AssertionError("unexpected filesystem lookup")
    def run_example(arg, token):
        monkeypatch.setattr(sys, "argv", ["tieout", "example", "refactor", str(arg)])
        assert cli.main() == 2 and capsys.readouterr() == ("", token)
    bad_syntax = ("", "demo\x00bad", "//host/share/demo", r"\\host\share\demo", "s3://bucket/demo",
                  "https://example.invalid/demo", "file:///tmp/demo", "demo*", "demo?", "demo[1]")
    with monkeypatch.context() as mp:
        for attr in ("is_dir", "exists", "is_symlink", "resolve", "stat", "lstat"):
            mp.setattr(Path, attr, fail_fs)
        for bad in bad_syntax:
            run_example(bad, "LOCAL_PATH\n")
        for attr in ("stat", "lstat"):
            mp.setattr(os, attr, fail_fs)
        for bad in bad_syntax:
            with pytest.raises(ValueError, match="^LOCAL_PATH$"):
                refactor(bad)
    (bad_target := tmp_path / "bad:dir").mkdir()
    (bad_link := tmp_path / "bad_link").symlink_to(bad_target)
    for bad in (tmp_path / ("a" * 300), bad_link):
        run_example(bad, "LOCAL_PATH\n")
    (existing := tmp_path / "existing").mkdir()
    (good_link := tmp_path / "good_link").symlink_to(existing)
    (keep := existing / "keep.txt").write_text("ok")
    run_example(keep, "OUTPUT_EXISTS\n")
    assert keep.read_text() == "ok"
    real_link = os.link
    for target, fail_at, err, token, expected in (
        (good_link, 0, OSError(errno.ENOTSUP, "unsupported"), "OUTPUT_PUBLISH\n", {"keep.txt"}),
        (existing, 2, None, "OUTPUT_EXISTS\n", {"keep.txt", "snap.duckdb", "old.sql"}),
        (tmp_path / "fresh", 1, OSError(errno.ENOTSUP, "unsupported"), "OUTPUT_PUBLISH\n", None),
    ):
        calls, resolved = 0, target.resolve()
        def flaky_link(src, dst, *, _fail_at=fail_at, _err=err, _resolved=resolved):
            nonlocal calls
            assert Path(src).parent.parent == _resolved and Path(dst).parent == _resolved
            if calls == _fail_at:
                if _err is not None:
                    raise _err
                (rep := tmp_path / "replacement").write_text("other writer")
                rep.replace(existing / "snap.duckdb")
                Path(dst).write_text("racer")
            else:
                calls += 1
            real_link(src, dst)
        monkeypatch.setattr(os, "link", flaky_link)
        run_example(target, token)
        assert calls == fail_at and (not target.exists() if expected is None else {p.name for p in existing.iterdir()} == expected)
    assert (existing / "old.sql").read_text() == "racer" and (existing / "snap.duckdb").read_text() == "other writer"

@pytest.mark.parametrize("probe", ["exists", "is_symlink"])
def test_example_symlink_race(tmp_path, monkeypatch, capsys, probe):
    (demo := tmp_path.resolve() / "demo").mkdir()
    (demo / "keep.txt").write_text("ok")
    link, escaped, original = demo / "old.sql", tmp_path / "escaped.sql", getattr(Path, probe)
    def race(path):
        if not (found := original(path)) and path == link:
            path.symlink_to(escaped)
        return found
    monkeypatch.setattr(Path, probe, race)
    monkeypatch.setattr(sys, "argv", ["tieout", "example", "refactor", str(demo)])
    assert cli.main() == 2 and capsys.readouterr() == ("", "OUTPUT_EXISTS\n")
    assert not escaped.exists() and not escaped.is_symlink() and link.readlink() == escaped
    assert {p.name for p in demo.iterdir()} == {"keep.txt", "old.sql"} and (demo / "keep.txt").read_text() == "ok"


@pytest.mark.parametrize("layout", ["parquet_dim", "parquet_both"])
def test_refactor_demo_parquet_parity_and_check_c_exit_4(tmp_path, layout, monkeypatch):
    tieout_bin = str(Path(sys.executable).with_name("tieout"))
    demo = tmp_path / "demo"
    gen = subprocess.run([tieout_bin, "example", "refactor", str(demo)], capture_output=True, text=True, timeout=30, check=False)
    assert gen.returncode == 0 and not gen.stdout and not gen.stderr

    old_sql = (demo / "old.sql").read_text()
    new_sql = (demo / "new.sql").read_text()
    export = ["addresses"] if layout == "parquet_dim" else ["orders", "addresses", "channels"]
    flags = []
    with connect(str(demo / "snap.duckdb"), read_only=True) as db:
        for table in export:
            path = demo / f"{table}.parquet"
            db.sql(f"SELECT * FROM {table} ORDER BY rowid").write_parquet(str(path))
            flags.extend(["--parquet", f"pq_{table}={path}"])
            old_sql = old_sql.replace(f"FROM {table}", f"FROM pq_{table}")
            new_sql = new_sql.replace(f"FROM {table}", f"FROM pq_{table}").replace(f"JOIN {table}", f"JOIN pq_{table}")

    pq_old, pq_new = demo / "pq_old.sql", demo / "pq_new.sql"
    pq_old.write_text(old_sql)
    pq_new.write_text(new_sql)
    fact_arg = "pq_orders.order_id" if layout == "parquet_both" else "orders.order_id"
    review = demo / "review.duckdb"
    base_cmd = [tieout_bin, str(pq_old), str(pq_new), "--db", str(demo / "snap.duckdb"),
                "--fact", fact_arg, "--measure", "revenue", "--by", "region", "--unit", "$", *flags]

    run = subprocess.run([*base_cmd, "--out", str(review)], cwd=demo, capture_output=True, text=True, timeout=60, check=False)
    assert run.returncode == 1 and not run.stderr, (run.stdout, run.stderr)
    for expected_line in (
        "Phase 1 summary: changes detected",
        "Check A: passed",
        "Grouped output: identical",
        "Group 'East' $18,520.00 → $18,520.00 (delta $0.00)",
        "Net $0.00",
        "Gross $96,320.00",
        "Changed facts 112",
        "Structural-only facts 0",
        "Unexplained $0.00 (0 facts)",
        "Check B: passed",
        "Check C: passed",
        "Offset: Cohort 1 and Cohort 2 have opposite group vectors",
        "Offset: Cohort 3 and Cohort 4 have opposite group vectors",
    ):
        assert expected_line in run.stdout
    assert run.stdout.count("\nCohort ") == 4 and review.is_file()

    review_bytes = review.read_bytes()
    expected_fact0 = ("pq_orders", "orders.parquet", 0) if layout == "parquet_both" else ("orders", 0)
    show_move = subprocess.run([tieout_bin, "show", str(review), "--fact", "10482"], cwd=demo, capture_output=True, text=True, timeout=30, check=False)
    assert show_move.returncode == 0 and not show_move.stderr and review.read_bytes() == review_bytes
    assert "Fact 10482: cohort=4 gross=$612.00 shape=transfer_1_to_1" in show_move.stdout
    assert f"physical_identity={expected_fact0!r}" in show_move.stdout
    assert f"physical_identity={('pq_addresses', 'addresses.parquet', 0)!r}" in show_move.stdout
    assert f"physical_identity={('pq_addresses', 'addresses.parquet', 1)!r}" in show_move.stdout

    show_filtered = subprocess.run([tieout_bin, "show", str(review), "--fact", "11000"], cwd=demo, capture_output=True, text=True, timeout=30, check=False)
    assert show_filtered.returncode == 0 and not show_filtered.stderr
    assert "Filtered:" in show_filtered.stdout
    assert f"physical_identity={('pq_addresses', 'addresses.parquet', 2)!r}" in show_filtered.stdout

    same = subprocess.run(
        [tieout_bin, str(pq_old), str(pq_old), "--db", str(demo / "snap.duckdb"),
         "--fact", fact_arg, "--measure", "revenue", "--by", "region", "--unit", "$", *flags],
        cwd=demo, capture_output=True, text=True, timeout=60, check=False,
    )
    assert same.returncode == 0 and not same.stderr
    assert "Phase 1 summary: identical\nCheck A: passed\nGrouped output: identical\n" in same.stdout
    assert "Changed facts 0\n" in same.stdout

    expected_phase1 = run.stdout.split("Unexplained ")[0]
    review.unlink()
    hook_dir = tmp_path / "hook"
    hook_dir.mkdir()
    (hook_dir / "sitecustomize.py").write_text(
        "import tieout.cli as _cli\n"
        "_real = _cli.run_phase2\n"
        "def _tamper(old, left, new, right, summary, limit=5_000_000):\n"
        "    ev = _real(old, left, new, right, summary, limit)\n"
        "    dim = ev.old.stages[0].operation\n"
        "    loser = next(b for b in dim.candidates if b.values['address_id'] == 91)\n"
        "    dim.candidates.remove(loser)\n"
        "    dim.partitions[1].remove(loser)\n"
        "    return ev\n"
        "_cli.run_phase2 = _tamper\n"
    )
    existing = os.environ.get("PYTHONPATH")
    monkeypatch.setenv("PYTHONPATH", f"{hook_dir}{os.pathsep}{existing}" if existing else str(hook_dir))
    failed = subprocess.run([*base_cmd, "--out", str(review)], cwd=demo, capture_output=True, text=True, timeout=60, check=False)
    assert failed.returncode == 4 and not failed.stderr, (failed.stdout, failed.stderr)
    assert failed.stdout.startswith(expected_phase1)
    assert "\nMetadata " in failed.stdout and failed.stdout.endswith("\nCHECK_C\n")
    assert "Cohort" not in failed.stdout and "Unexplained" not in failed.stdout
    assert "Check B: passed" not in failed.stdout and "Check C: passed" not in failed.stdout
    assert not review.exists() and not list(demo.glob(".tieout-*"))

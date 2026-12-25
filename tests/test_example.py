"""M1 §5.1, using a fresh offline install and an independent demo oracle."""
import errno
import json
import os
import shutil
import subprocess
import sys
from hashlib import sha256
from pathlib import Path

from test_reconcile import dump_artifact

from tieout import cli

FLAGS = ("--fact", "orders.order_id", "--measure", "revenue", "--by", "region", "--unit", "$")
FINGERPRINTS = {
    "addresses": (8, "41c9ae48a2276a181ea7874297b0592977590230ad103556c3baf046eab3c3e8"),
    "channels": (3, "399cc7d9fc4525c71c801127fddef1c17c75cac5866ab60b112f26fc538cd2e4"),
    "orders": (116, "0c6db47ab2c4e647cfb95d29b2f82f391b5fae8aceab85c16962c48abc36b7aa"),
}
VERSIONS = ("0.1.0", "1.4.3", "28.0.0")
GROUPS = ("East", "North", "South", "West")
ADDR_JOIN = {"old": "join old:7:1-7:47", "new": "join new:8:1-8:47"}
CHAN_JOIN = "join new:9:1-9:47"
REGION = {"old": "column old:5:8-5:16", "new": "column new:6:8-6:16"}
MEASURE = {"old": "expression old:5:28-5:41", "new": "expression new:6:28-6:41"}
SCAN = {"old": "scan old:6:6-6:14", "new": "scan new:7:6-7:14"}
QUALIFY = {"old": "qualify old:3:5-3:97", "new": "qualify new:4:5-4:97"}
CURRENT, PAID = "predicate new:3:11-3:28", "predicate new:10:7-10:24"
STATE_GAIN = ("STATE_CHANGE", "absent", "present", "nonnull_inc", *MEASURE.values())
STATE_LOSS = ("STATE_CHANGE", "present", "absent", "nonnull_dec", *MEASURE.values())
CHAN_DIFF = ("WITNESS_DIFF", "channels", CHAN_JOIN, "relation_unjoined", "old")
TRANSFER = (STATE_GAIN, STATE_LOSS, ("WITNESS_DIFF", "addresses", ADDR_JOIN["new"], "outranked", QUALIFY["old"]))
COHORTS = (
    (1, 2974000, 9, "gain", "vector 'North' +$29,740.00", [("North", 2974000)], (
        ("MULT_CHANGE", "increase", CHAN_JOIN),
        ("STATE_CHANGE", "present", "present", "nonnull_inc", *MEASURE.values()), CHAN_DIFF)),
    (2, 2974000, 14, "loss", "vector 'North' -$29,740.00", [("North", -2974000)], (
        ("CASUALTY", "new", PAID, "fact_drop_filter", "NULL", "base_null:orders.status"), STATE_LOSS,
        ("WITNESS_DIFF", "addresses", ADDR_JOIN["old"], "no_terminal", ADDR_JOIN["new"]))),
    (3, 1842000, 52, "transfer_1_to_1", "transfer 'West' -> 'East'", [("East", 1842000), ("West", -1842000)], (
        *TRANSFER, ("WITNESS_DIFF", "addresses", ADDR_JOIN["old"], "filtered_in_dim", CURRENT), CHAN_DIFF)),
    (4, 1842000, 37, "transfer_1_to_1", "transfer 'East' -> 'West'", [("East", -1842000), ("West", 1842000)], (
        *TRANSFER, ("WITNESS_DIFF", "addresses", ADDR_JOIN["old"], "outranked", QUALIFY["new"]), CHAN_DIFF)),
)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def amount(cents):
    return f"${cents // 100:,}.{cents % 100:02}"


def report(changed):
    gross, count, verdict = (9632000, 112, "changes detected") if changed else (0, 0, "identical")
    lines = [f"Phase 1 summary: {verdict}", "Check A: passed", *(f"Group '{g}' $0.00" for g in GROUPS),
             "Net $0.00", f"Gross {amount(gross)}", f"Changed facts {count}", "Structural-only facts 0",
             "Unexplained $0.00 (0 facts)", "Check B: passed", "Check C: passed"]
    if changed:
        for cid, cents, n, shape, movement, _, categories in COHORTS:
            reasons = "; ".join(f"{kind}({', '.join(fields)})" for kind, *fields in categories)
            lines.append(f"Cohort {cid}: gross {amount(cents)} facts={n} shape={shape} {movement} | {reasons}")
        lines.extend(f"Offset: Cohort {i} and Cohort {j} have opposite group vectors" for i, j in ((1, 2), (3, 4)))
    fingerprints = {k: v for k, v in FINGERPRINTS.items() if changed or k != "channels"}
    return ("\n".join([*lines, f"Metadata {VERSIONS} {fingerprints}"]) + "\n").encode()


def sources(sql, side):
    new = side == "new"
    window = 4 if new else 3
    select = window + 2
    col = "updated_at" if new else "created_at"
    order = f"ORDER BY {col} DESC NULLS LAST"
    expected = [
        ("scan", 2, 19, "addresses"),
        *([("column", 3, 11, "is_current"), ("predicate", 3, 11, "is_current = TRUE")] if new else []),
        ("column", window, 45, "customer_id"), ("column", window, 66, col),
        ("order", window, 57, order),
        ("qualify", window, 5, f"QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id {order}) = 1"),
        ("projection", 2, 12, "*"), ("scan", select + 1, 6, "orders o"),
        ("scan", select + 2, 6, "picked a"), ("column", select + 2, 18, "o.customer_id"),
        ("column", select + 2, 34, "a.customer_id"),
        ("join", select + 2, 1, "JOIN picked a ON o.customer_id = a.customer_id"),
    ]
    if new:
        expected += [
            ("scan", 9, 6, "channels c"), ("column", 9, 20, "o.channel_id"), ("column", 9, 35, "c.channel_id"),
            ("join", 9, 1, "JOIN channels c ON o.channel_id = c.channel_id"),
            ("column", 10, 7, "o.status"), ("predicate", 10, 7, "o.status = 'paid'"),
        ]
    expected += [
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
    addresses = (
        (88, "East", "2025-02-01", "2025-02-02", True),
        (91, "West", "2025-01-01", "2025-03-01", True),
        (92, "West", "2025-02-01", "2025-02-02", False),
        (93, "East", "2025-01-01", "2025-03-01", True),
        (94, "North", "2025-01-01", "2025-01-02", True),
    )
    for side, rowids in (("old", [(0, 1), (2, 3), (4,)]), ("new", [(1, 0), (3, 2), (4,)])):
        for key, ids in enumerate(rowids, 1):
            join, qualify = ADDR_JOIN[side], QUALIFY[side]
            events, counters = [], []
            for rank, rowid in enumerate(ids, 1):
                business, region, created, updated, current = addresses[rowid]
                values = {"customer_id": key, "region": region}
                if side == "old":
                    values["created_at"] = created
                else:
                    values.update(is_current=current, updated_at=updated)
                identity = ["addresses", rowid]
                fields = {"business_keys": {"address_id": business}, "physical_identity": identity, "values": values}
                if side == "new" and rowid == 2:
                    events.append(("Filtered", CURRENT, dict(fields, truth="FALSE")))
                    counters.append((identity, "filtered_in_dim", CURRENT))
                else:
                    events.append(("Competitor", qualify, dict(fields, rank=rank)))
                    if rank == 2:
                        counters.append((identity, "outranked", qualify))
            header = {"key": key, "occurrence": "a", "relation": "addresses",
                      "winner_class": [["addresses", ids[0]]], "counter_witnesses": counters}
            yield [("Partition", join, header), *events]
    for key, ids in ((1, (0,)), (2, (1, 2))):
        header = {"key": key, "occurrence": "c", "relation": "channels", "winner_class": [], "counter_witnesses": []}
        yield [("Partition", CHAN_JOIN, header), *(
            ("Candidate", CHAN_JOIN, {"business_keys": {"entry_id": i + 1},
                                     "physical_identity": ["channels", i], "values": {"channel_id": key}})
            for i in ids
        )]


def fact_events(side, fid, rowid, region, cents, aid, key, channels, digests, dropped):
    order, address = ["orders", rowid], ["addresses", aid]
    events = [
        ("Group source", REGION[side], {"columns": ["a@picked:addresses.region"], "form": "column"}),
        ("Measure source", MEASURE[side], {"columns": ["o@orders:orders.amount"], "form": "sum_col"}),
        ("Fact", SCAN[side], {"fact_id": fid, "occurrence": "o", "relation": "orders", "physical_identity": order, "dropped": dropped}),
    ]
    pid, join = key - 1 + (3 if side == "new" else 0), ADDR_JOIN[side]
    events += [
        ("Lookup", join, {"occurrence": "a", "partition_id": pid, "partition_sha256": digests[pid]}),
        ("Join", join, {"kind_of_join": "inner", "matches": 1, "parent": [order]}),
    ]
    if side == "new":
        pid = 6 if channels == [0] else 7
        events += [
            ("Lookup", CHAN_JOIN, {"occurrence": "c", "partition_id": pid, "partition_sha256": digests[pid]}),
            ("Join", CHAN_JOIN, {"kind_of_join": "inner", "matches": len(channels), "parent": [order, address]}),
        ]
    if dropped:
        events.append(("Casualty", PAID, {"fatal": "fact_drop_filter", "truth": "NULL", "value": None,
                                             "null_origin": "base_null:orders.status", "parent": [order, address, ["channels", 0]]}))
    else:
        for channel in channels if side == "new" else [None]:
            member = {"o": order, "a": address}
            if channel is not None:
                member["c"] = ["channels", channel]
            operand = amount(cents).removeprefix("$").replace(",", "")
            events.extend([
                ("Terminal", MEASURE[side], {"group": region, "units": cents, "operands": [operand], "membership": member}),
                ("Origin group", REGION[side], {"occurrence": "a", "relation": "addresses", "column": "region", "witness": address, "value": region}),
                ("Origin measure", MEASURE[side], {"occurrence": "o", "relation": "orders", "column": "amount", "witness": order, "value": operand}),
            ])
    return events


def expected_review(sql):
    meta = {
        "checks": {"check_a": "passed", "check_b": "passed", "check_c": "passed", "reconciled": True},
        "contract": {"by": "region", "fact": "orders.order_id", "family": "sum", "measure": "revenue", "scale": 2, "unit": "$"},
        "fingerprints": FINGERPRINTS, "format": "tieout.review", "offsets": [[1, 2], [3, 4]],
        "outputs": {"old": [11, 14], "new": [19, 22]}, "schema_version": 4, "sql": sql, "ties": [], "versions": VERSIONS,
        "summary": {"changed_facts": 112, "gross": 9632000, "net": 0, "groups": [(g, 0) for g in GROUPS]},
    }
    parts = list(map(canonical, partitions()))
    digests = [sha256(part.encode()).hexdigest() for part in parts]
    facts, evidence = [], []
    populations = (
        (10482, 4, "East", "West", 1, 0, 1, [61200] + [49467] * 24 + [49466] * 12),
        (11000, 3, "West", "East", 2, 2, 3, [35424] * 4 + [35423] * 48),
        (12000, 2, "North", "North", 3, 4, 4, [212429] * 8 + [212428] * 6),
        (13000, 1, "North", "North", 3, 4, 4, [330445] * 4 + [330444] * 5),
    )
    absent = (False, 0, 0, None)
    for first, cid, old, new, key, old_aid, new_aid, amounts in populations:
        copies = {1: 2, 2: 0, 3: 1, 4: 1}[cid]
        for fid, cents in enumerate(amounts, first):
            old_state = (True, 1, 1, cents)
            new_state = (True, copies, copies, cents * copies) if copies else absent
            if old == new:
                states, delta = [(old, old_state, new_state)], [(old, (copies - 1) * cents)]
            else:
                states = sorted([(old, old_state, absent), (new, absent, new_state)])
                delta = sorted([(old, -cents), (new, cents)])
            rowid = len(facts)
            facts.append((fid, cid, str(cents), False, canonical(states), canonical(delta)))
            evidence.append((fid, canonical({
                "old": fact_events("old", fid, rowid, old, cents, old_aid, key, [0], digests, False),
                "new": fact_events("new", fid, rowid, new, cents, new_aid, key, [1, 2] if copies == 2 else [0], digests, not copies),
            })))
    return {
        "meta": [(k, canonical(v)) for k, v in sorted(meta.items())],
        "sources": [row for side in ("new", "old") for row in sources(sql[side], side)],
        "cohort": [(cid, str(cents), n, shape, canonical((shape, cats)), canonical(vec))
                   for cid, cents, n, shape, _, vec, cats in COHORTS],
        "fact_delta": facts, "partitions": list(enumerate(parts)), "evidence": evidence,
    }


def expected_inspection(review):
    lines = ["Fact 10482: cohort=4 gross=$612.00 shape=transfer_1_to_1", "Group 'East' -$612.00", "Group 'West' +$612.00"]
    texts = {f"{kind} {side}:{line}:{col}-{end_line}:{end_col}": text
             for side, _, kind, _, _, line, col, end_line, end_col, text in review["sources"]}
    payload = json.loads(dict(review["evidence"])[10482])
    present = "present=True mult=1 nonnull=1 value=$612.00"
    absent = "present=False mult=0 nonnull=0 value=NULL"
    for side, states, partition_ids in (("old", (present, absent), (0,)), ("new", (absent, present), (3, 6))):
        lines.extend([f"Side {side}:", f"  'East' {states[0]}", f"  'West' {states[1]}"])
        events = payload[side]
        for pid in partition_ids:
            events.extend(json.loads(review["partitions"][pid][1]))
        for kind, ref, fields in events:
            if "physical_identity" in fields:
                fields["physical_identity"] = tuple(fields["physical_identity"])
            details = " ".join(f"{key}={value!r}" for key, value in fields.items())
            lines.append(f"  {kind}: {ref} {texts[ref]!r} {details}")
    return ("\n".join(lines) + "\n").encode()


def test_v18_offline_installed_refactor(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    checkout, target, demo = (tmp_path / name for name in ("checkout", "install", "demo"))
    shutil.copytree(repo / "src", checkout / "src", ignore=shutil.ignore_patterns("__pycache__", "*.egg-info"))
    for name in ("pyproject.toml", "README.md"):
        shutil.copyfile(repo / name, checkout / name)
    env = dict(os.environ, PYTHONPATH=str(target), PIP_CONFIG_FILE=os.devnull, PIP_DISABLE_PIP_VERSION_CHECK="1", PIP_NO_CACHE_DIR="1")
    install = subprocess.run(
        [sys.executable, "-m", "pip", "install", "--no-index", "--no-deps", "--no-build-isolation", "--target", str(target), "."],
        cwd=checkout, env=env, capture_output=True, timeout=120, check=False,
    )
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

    oracle = """
from decimal import Decimal
from pathlib import Path
import duckdb
flags = dict.fromkeys(('autoinstall_known_extensions', 'autoload_known_extensions', 'allow_community_extensions'), 'false')
with duckdb.connect('snap.duckdb', read_only=True, config=flags) as db:
    assert dict(db.execute('SELECT name, value FROM duckdb_settings()').fetchall()).items() >= flags.items()
    assert db.execute(Path('aggregate_test.sql').read_text()).fetchall() == [(True,)]
    expected = [(r, Decimal(a)) for r, a in [('East', '18520'), ('North', '59580'), ('South', '100'), ('West', '18520')]]
    for path in ('old.sql', 'new.sql'):
        assert sorted(db.execute(Path(path).read_text()).fetchall()) == expected
"""
    assert run([sys.executable, "-c", oracle], 0) == b""
    compare = (tieout, "old.sql", "new.sql", "--db", "snap.duckdb", *FLAGS)
    assert run([*compare, "--out", "review.duckdb"], 1) == report(True)
    review = demo / "review.duckdb"
    sql = {side: original[f"{side}.sql"].decode() for side in ("old", "new")}
    expected = expected_review(sql)
    assert dump_artifact(review) == expected
    before_show = review.read_bytes()
    assert run([tieout, "show", "review.duckdb", "--fact", "10482"], 0) == expected_inspection(expected)
    assert review.read_bytes() == before_show
    assert run([tieout, "old.sql", "old.sql", "--db", "snap.duckdb", *FLAGS], 0) == report(False)
    assert run([tieout, "old.sql", "old.sql", "--db", "snap_ties.duckdb", *FLAGS, "--out", "tied.duckdb"], 3) == (
        b"Active harmful tie qualify old:3:5-3:97 join old:7:1-7:47 partition='1' members=[('addresses', 0), ('addresses', 1)] affected facts=37 exposed base value=18420.00\n"
        b"Active harmful tie qualify new:3:5-3:97 join new:7:1-7:47 partition='1' members=[('addresses', 0), ('addresses', 1)] affected facts=37 exposed base value=18420.00\n"
    )
    assert run([tieout, "example", "refactor", "."], 2, stderr=b"OUTPUT_EXISTS\n") == b""
    assert {p.name for p in demo.iterdir()} == names | {review.name}
    assert {name: (demo / name).read_bytes() for name in names} == original


def test_example_refactor_errors(tmp_path, monkeypatch, capsys):
    for bad in ("", "demo\x00bad", str(tmp_path / ("a" * 300))):
        monkeypatch.setattr(sys, "argv", ["tieout", "example", "refactor", bad])
        assert cli.main() == 2 and capsys.readouterr() == ("", "LOCAL_PATH\n")
    existing, real_link = tmp_path / "existing", os.link
    existing.mkdir()
    (existing / "keep.txt").write_text("ok")
    for target, fail_at, err, token, expected in (
        (existing, 0, OSError(errno.ENOTSUP, "unsupported"), "OUTPUT_PUBLISH\n", {"keep.txt"}),
        (existing, 2, None, "OUTPUT_EXISTS\n", {"keep.txt", "snap.duckdb", "old.sql"}),
        (tmp_path / "fresh", 1, OSError(errno.ENOTSUP, "unsupported"), "OUTPUT_PUBLISH\n", None),
    ):
        calls = 0

        def flaky_link(src, dst, *, _fail_at=fail_at, _err=err):
            nonlocal calls
            if calls == _fail_at:
                if _err is not None:
                    raise _err
                replacement = tmp_path / "replacement"
                replacement.write_text("other writer")
                replacement.replace(existing / "snap.duckdb")
                Path(dst).write_text("racer")
            else:
                calls += 1
            real_link(src, dst)

        monkeypatch.setattr(os, "link", flaky_link)
        monkeypatch.setattr(sys, "argv", ["tieout", "example", "refactor", str(target)])
        assert cli.main() == 2 and capsys.readouterr() == ("", token) and calls == fail_at
        assert not target.exists() if expected is None else {p.name for p in target.iterdir()} == expected
    assert (existing / "old.sql").read_text() == "racer"
    assert (existing / "snap.duckdb").read_text() == "other writer"

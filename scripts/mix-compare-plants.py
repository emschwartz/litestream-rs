# /// script
# requires-python = ">=3.11"
# ///
"""One shard of the capped mix's planted-bug comparison (.github/workflows/sim-mix-compare.yml).
Temporary: goes with that workflow."""
import json, os, re, subprocess, sys, tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path.cwd()
BASE = 2_000_001
VAR = {"full": "LSR_SIM_SWARM", "capped": "LSR_SIM_CAPPED"}


def sh(*a):
    return subprocess.run(a, cwd=ROOT, capture_output=True, text=True)


def build():
    p = sh("cargo", "test", "--profile", "sim", "-p", "lsr-sim", "--test", "sim", "--locked",
           "--no-run", "--message-format=json")
    if p.returncode:
        return None, p.stderr[-400:]
    for line in p.stdout.splitlines():
        m = json.loads(line) if line.startswith("{") else {}
        if m.get("executable") and m["target"]["name"] == "sim" and "test" in m["target"]["kind"]:
            return m["executable"], ""
    return None, "no executable"


def chunk(exe, arm, base, n):
    env = dict(os.environ, LSR_SIM_NIGHTLY_LAWS="1", LSR_SIM_SEEDS=str(n), LSR_SIM_BASE_SEED=str(base))
    env[VAR[arm]] = "1"
    try:
        p = subprocess.run([exe, "--exact", "unaided::seeds_to_first_failure", "--ignored", "--nocapture"],
                           cwd=ROOT / "crates/sim", env=env, capture_output=True, text=True, timeout=900)
    except subprocess.TimeoutExpired:
        return [(base, "TIMEOUT")]
    out = p.stdout + p.stderr
    found = [(base + int(m[1]) - 1, m[2][:200]) for m in re.finditer(r"FAILED after (\d+) seeds: (.*)", out)]
    if not re.search(r"\d+ failed of seeds from", out):
        found.append((base, "PANIC " + " | ".join(out.splitlines()[-5:])[:300]))
    return found


def first(exe, arm, base, n):
    """The first failing seed, in rounds of 100 so a found plant costs little."""
    for start in range(base, base + n, 100):
        with ThreadPoolExecutor(4) as pool:
            fails = [f for fs in pool.map(lambda b: chunk(exe, arm, b, 25), range(start, start + 100, 25)) for f in fs]
        if fails:
            seed, why = min(fails)
            return [seed - BASE + 1, why]
    return None


shard, shards = map(int, sys.argv[1].split("/"))
names = {}
for path in sorted((ROOT / "docs/planted-bugs/entries").glob("*.toml")):
    entry = tomllib.loads(path.read_text())
    if "unaided" in entry or "unaided_miss" in entry:
        name = entry.get("patch", entry["name"])
        patch = ROOT / f"docs/planted-bugs/{name}.patch"
        if patch.exists() and "crates/sim" not in patch.read_text():
            names[name] = True
only = set(os.environ.get("ONLY", "").split())
assert only <= set(names), only - set(names)
mine = sorted(only or names)[shard::shards]
exe, err = build()
assert exe, err
print("CANARY", json.dumps({"eligible": len(names), **{a: first(exe, a, BASE, 300) for a in VAR}}), flush=True)
for name in mine:
    row = {"name": name}
    if sh("git", "apply", "--whitespace=nowarn", f"docs/planted-bugs/{name}.patch").returncode:
        row["error"] = "STALE"
    else:
        exe, err = build()
        if exe:
            row |= {arm: first(exe, arm, BASE, 300) for arm in VAR}
            for hit, miss in (("full", "capped"), ("capped", "full")):
                if row[hit] and not row[miss]:
                    row[miss + "_3000"] = first(exe, miss, BASE + 300, 2700)
        else:
            row["error"] = "BUILD " + err
    print("PLANT", json.dumps(row), flush=True)
    sh("git", "checkout", "--", "crates")
    assert not sh("git", "diff", "--stat", "--", "crates").stdout, name

#!/usr/bin/env python3
"""Checks quota, borrowing, reclaim and fair ordering on a live 4-GPU cluster."""
import argparse
import json
import sys
import time

from cluster import GPU, TENANTS, Recorder, clear, job, kubectl, submit

ap = argparse.ArgumentParser()
ap.add_argument("--fake", action="store_true", help="GPUs are not real: run sleep instead of CUDA")
ap.add_argument("--shared", action="store_true", help="GPUs are time-sliced, so pods may share one")
ap.add_argument("--out", required=True)
args = ap.parse_args()
results = []


def check(name, ok, **detail):
    results.append({"check": name, "ok": bool(ok), **detail})
    print("PASS" if ok else "FAIL", name, detail, flush=True)


def until(cond, limit=60):
    start = time.time()
    while time.time() - start < limit:
        if cond():
            return round(time.time() - start, 1)
        time.sleep(0.2)
    return None


def steady(secs):
    """Lowest and highest GPUs each tenant held over a period."""
    seen = {t: [] for t in TENANTS}
    end = time.time() + secs
    while time.time() < end:
        for t in TENANTS:
            seen[t].append(rec.held(t))
        time.sleep(0.2)
    return {t: [min(v), max(v)] for t, v in seen.items()}


def jobs(prefix, tenant, n, secs=600, gpus=1):
    return [job(f"{prefix}-{i}", tenant, gpus, secs, args.fake) for i in range(n)]


def patch(tenant, guaranteed, borrow):
    kubectl("patch", "queue", tenant, "--type=merge", "-p", json.dumps(
        {"spec": {"guaranteed": {GPU: str(guaranteed)}, "borrowLimit": {GPU: str(borrow)}}}))


clear()
rec = Recorder()
nodes = json.loads(kubectl("get", "nodes", "-o", "json"))["items"]
total = sum(int(n["status"]["allocatable"].get(GPU, 0)) for n in nodes)
check("node offers 4 GPUs", total == 4, gpus=total)

# Four jobs with a cap of 2 (1 guaranteed + 1 borrowed), on an idle pool.
submit(jobs("cap", "tenant-b", 4))
until(lambda: rec.held("tenant-b") == 2)
s = steady(20)  # spans several of the scheduler's 5 s queue refreshes
check("borrow limit holds on an idle pool", s["tenant-b"] == [2, 2], held=s["tenant-b"], cap=2)

if not args.fake and not args.shared:
    until(lambda: sum(1 for r in rec.rows() if r["running"] and not r["ended"]) == 2)
    time.sleep(3)
    seen = []
    for r in rec.rows():
        if r["running"] and not r["ended"]:
            log = kubectl("logs", "-n", r["tenant"], r["pod"])
            seen.append([x.split("UUID: ")[1].rstrip(")") for x in log.splitlines() if "UUID: " in x])
    flat = [u for pod in seen for u in pod]
    check("each pod sees only its own GPU", len(seen) == 2 and all(len(p) == 1 for p in seen)
          and len(set(flat)) == 2, gpus_seen=[len(p) for p in seen], distinct=len(set(flat)))
clear("tenant-b")

submit(jobs("lend", "tenant-a", 5))
t = until(lambda: rec.held("tenant-a") == 4)
check("tenant-a borrows the idle GPUs", t is not None, held=rec.held("tenant-a"), seconds=t)

submit(jobs("owed", "tenant-c", 1))
t = until(lambda: rec.held("tenant-c") == 1)
check("tenant-c gets its guarantee back from a full pool", t is not None and rec.held("tenant-a") == 3,
      seconds=t, tenant_a=rec.held("tenant-a"))

submit(jobs("owed", "tenant-b", 3))
t = until(lambda: rec.held("tenant-b") == 1 and rec.held("tenant-a") == 2)
check("tenant-b gets its guarantee back too", t is not None, seconds=t)
s = steady(20)
check("no eviction once every guarantee is met",
      s == {"tenant-a": [2, 2], "tenant-b": [1, 1], "tenant-c": [1, 1]}, held=s)

clear("tenant-c")
t = until(lambda: rec.held("tenant-a") + rec.held("tenant-b") == 4)
check("the freed GPU is lent out again", t is not None, seconds=t)
clear()

# No guarantees at all: only the waiting order can produce the 2:1:1 split.
# tenant-c submits first, so first-come-first-served would favour it.
for tenant in TENANTS:
    patch(tenant, 0, 4)
time.sleep(6)
for tenant in reversed(TENANTS):
    submit(jobs("order", tenant, 40, secs=5))
# The empty pool goes to whoever is first, so measure once all three compete.
until(lambda: all(rec.held(x) for x in TENANTS))
start = time.time()
time.sleep(60)
end = time.time()
used = {t: 0.0 for t in TENANTS}
for r in rec.rows():
    if r["scheduled"]:
        used[r["tenant"]] += r["gpus"] * max(0, min(r["ended"] or end, end) - max(r["scheduled"], start))
share = {t: round(v / sum(used.values()), 3) for t, v in used.items()}
want = {"tenant-a": 0.5, "tenant-b": 0.25, "tenant-c": 0.25}
check("waiting jobs are started 2:1:1 by weight", all(abs(share[t] - want[t]) <= 0.06 for t in TENANTS), share=share)
clear()
for tenant, g, b in (("tenant-a", 2, 2), ("tenant-b", 1, 1), ("tenant-c", 1, 3)):
    patch(tenant, g, b)

bad = [r for r in rec.rows() if r["outcome"] == "failed"]
check("no job failed", not bad, failed=len(bad))
rec.stop()
with open(args.out, "w") as f:
    json.dump({"fake_gpus": args.fake, "shared_gpus": args.shared, "checks": results}, f, indent=2)
    f.write("\n")
passed = sum(r["ok"] for r in results)
print(f"{passed}/{len(results)} checks passed")
sys.exit(passed != len(results))

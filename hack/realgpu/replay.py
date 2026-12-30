#!/usr/bin/env python3
"""Replays a trace on the live cluster and scores it the way pkg/sim does."""
import argparse
import json
import subprocess
import time

from cluster import Recorder, clear, job, kubectl, submit

ap = argparse.ArgumentParser()
ap.add_argument("--trace", required=True)
ap.add_argument("--scheduler", choices=["fairshare", "default"], default="fairshare")
ap.add_argument("--fake", action="store_true")
ap.add_argument("--out", required=True)
args = ap.parse_args()

trace = json.load(open(args.trace))
horizon = trace["durationHours"] * 3600
total = trace["pool"]["totalGPUs"]
default = args.scheduler == "default"


def quantile(values, q):  # same interpolation as pkg/sim
    s = sorted(values)
    if not s:
        return 0.0
    i = q * (len(s) - 1)
    lo = int(i)
    return s[lo] if lo + 1 >= len(s) else s[lo] + (i - lo) * (s[lo + 1] - s[lo])


def controller(replicas):
    kubectl("-n", "kube-system", "scale", "deploy/fairshare-controller", f"--replicas={replicas}")
    kubectl("-n", "kube-system", "rollout", "status", "deploy/fairshare-controller", "--timeout=60s")
    time.sleep(3)


# The controller would evict the default scheduler's pods too, so it is off then.
controller(0 if default else 1)
clear()
rec = Recorder()
time.sleep(1)
smi = None
if not args.fake:
    smi = subprocess.Popen(["nvidia-smi", "--query-gpu=index,utilization.gpu,memory.used,power.draw",
                            "--format=csv,noheader,nounits", "-l", "1"], stdout=subprocess.PIPE, text=True)
start = time.time()
late = 0.0


def pause(until):
    """Sleeps, but gives up as soon as several jobs have failed."""
    while (left := until - time.time()) > 0:
        time.sleep(min(left, 5))
        bad = rec.failed()
        if len(bad) >= 3:
            print(json.dumps(bad, indent=1))
            raise SystemExit(f"{len(bad)} jobs failed after {time.time() - start:.0f} s, stopping")


for j in sorted(trace["jobs"], key=lambda j: j["arrival"]):
    pause(start + j["arrival"])
    submit([job(j["id"], j["tenant"], j["gpus"], j["duration"], args.fake,
                "default-scheduler" if default else "fairshare-scheduler",
                "replay-high" if default and j["priority"] else None)])
    late = max(late, time.time() - start - j["arrival"])
pause(start + horizon)
end = start + horizon
rows = [r for r in rec.rows() if r["created"] < end]
util = []
if smi:
    smi.terminate()
    util = [[float(x) for x in line.split(",")] for line in smi.stdout.read().splitlines() if line.count(",") == 3]
rec.stop()
clear()
if default:
    controller(1)

weights = {t["name"]: t["weight"] for t in trace["tenants"]}
held = {t: 0.0 for t in weights}
waits = {t: [] for t in weights}
startup = []
for r in rows:
    if r["scheduled"] and r["scheduled"] < end:
        held[r["tenant"]] += r["gpus"] * (min(r["ended"] or end, end) - r["scheduled"])
        waits[r["tenant"]].append(r["scheduled"] - r["created"])
        if r["running"]:
            startup.append(r["running"] - r["scheduled"])
used = sum(held.values())
share = {t: held[t] / used for t in weights}
every = [w for v in waits.values() for w in v]
out = {
    "scheduler": args.scheduler, "fakeGPUs": args.fake, "jobsTotal": len(trace["jobs"]),
    "jobsCompleted": sum(1 for r in rows if r["outcome"] == "succeeded" and r["ended"] < end),
    "jobsFailed": sum(1 for r in rows if r["outcome"] == "failed"),
    "gpuAllocationRatioMean": used / (total * horizon),
    "waitP50Seconds": quantile(every, .5), "waitP95Seconds": quantile(every, .95),
    "perTenantWait": {t: {"p50Seconds": quantile(v, .5), "p95Seconds": quantile(v, .95),
                          "maxSeconds": max(v, default=0), "jobs": len(v)} for t, v in waits.items()},
    "fairnessDeviation": max(abs(share[t] - w / sum(weights.values())) for t, w in weights.items()),
    "jainIndex": 1 / (len(share) * sum(s * s for s in share.values())),
    "tenantShare": share,
    "reclaims": sum(1 for r in rows if r["outcome"] == "evicted" and r["ended"] < end),
    "containerStartP50Seconds": quantile(startup, .5),
    "maxSubmitDelaySeconds": late,
}
if util:
    out["gpuUtilizationMeanPercent"] = sum(u[1] for u in util) / len(util)
    out["gpuUtilizationSamples"] = len(util)
    out["gpuPowerMeanWatts"] = sum(u[3] for u in util) / len(util)
for r in rows:
    for k in ("created", "scheduled", "running", "ended"):
        r[k] = None if r[k] is None else round(r[k] - start, 2)
out["pods"] = sorted(rows, key=lambda r: r["created"])
with open(args.out, "w") as f:
    json.dump(out, f, indent=1)
    f.write("\n")
print(json.dumps({k: v for k, v in out.items() if k not in ("pods", "perTenantWait")}, indent=1))

#!/usr/bin/env python3
"""Writes the 10-minute, 4-GPU trace that both the cluster and the simulator run.

tenant-c floods the pool in the first minute; tenant-a and tenant-b submit
steadily after that, so their guarantees have to be won back.
"""
import json
import random
import sys

rng = random.Random(4)
tenants = [("tenant-a", 2, 2, 2, 0), ("tenant-b", 1, 1, 1, 0), ("tenant-c", 1, 1, 3, 1000)]
raw = [("tenant-c", rng.choice([1, 1, 2]), rng.uniform(0, 60), rng.randint(20, 50)) for _ in range(34)]
raw += [("tenant-a", rng.choice([1, 1, 2]), rng.uniform(30, 500), rng.randint(20, 50)) for _ in range(28)]
raw += [("tenant-b", 1, rng.uniform(30, 500), rng.randint(20, 50)) for _ in range(20)]
raw.sort(key=lambda j: j[2])
prio = {t[0]: t[4] for t in tenants}
trace = {
    "seed": 4, "durationHours": 600 / 3600,
    "pool": {"totalGPUs": 4, "nodes": 1, "gpusPerNode": 4, "nvlinkGroups": 1},
    "tenants": [{"name": n, "weight": w, "guaranteed": g, "borrowLimit": b, "priorityClass": p,
                 "preemptible": True, "reclaimable": True} for n, w, g, b, p in tenants],
    "jobs": [{"id": f"job-{i:03d}", "tenant": t, "gpus": g, "arrival": round(a, 1), "duration": d,
              "priority": prio[t]} for i, (t, g, a, d) in enumerate(raw)],
}
json.dump(trace, sys.stdout, indent=1)
print()

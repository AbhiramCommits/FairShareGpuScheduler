"""Shared helpers: submit GPU jobs and record who holds which GPUs over time."""
import json
import subprocess
import threading
import time

TENANTS = ["tenant-a", "tenant-b", "tenant-c"]
GPU = "nvidia.com/gpu"
CUDA_IMAGE = "nvcr.io/nvidia/k8s/cuda-sample:nbody"

# Runs the CUDA n-body benchmark for a fixed time. timeout exits 124 when the
# time is up, which is the normal end of a job; any other failure is reported.
CUDA_CMD = """
trap 'kill $P 2>/dev/null; exit 143' TERM
nvidia-smi -L
timeout {secs} /cuda-samples/nbody -benchmark -numbodies=200000 -numdevices={gpus} -i=100000000 & P=$!
wait $P; r=$?; [ $r = 124 ] && exit 0; exit $r
"""
SLEEP_CMD = "trap 'kill $P; exit 143' TERM; sleep {secs} & P=$!; wait $P"


def kubectl(*args, stdin=None, check=True):
    r = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


def job(name, tenant, gpus, secs, fake, scheduler="fairshare-scheduler", priority=None):
    cmd = (SLEEP_CMD if fake else CUDA_CMD).format(secs=secs, gpus=gpus)
    spec = {
        "schedulerName": scheduler,
        "restartPolicy": "Never",
        "terminationGracePeriodSeconds": 10,
        "containers": [{
            "name": "job",
            "image": "busybox:1.36" if fake else CUDA_IMAGE,
            "imagePullPolicy": "IfNotPresent",
            "command": ["sh", "-c", cmd],
            "resources": {"limits": {GPU: str(gpus)}, "requests": {GPU: str(gpus)}},
        }],
    }
    if priority:
        spec["priorityClassName"] = priority
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": tenant},
        "spec": {
            "backoffLimit": 0,
            # An evicted pod is replaced at once and does not count as a failure.
            "podFailurePolicy": {"rules": [{
                "action": "Ignore",
                "onPodConditions": [{"type": "DisruptionTarget", "status": "True"}],
            }]},
            "template": {"metadata": {"labels": {"fairshare.io/queue": tenant}}, "spec": spec},
        },
    }


def submit(jobs):
    kubectl("create", "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": jobs}))


def clear(tenant=None):
    for t in [tenant] if tenant else TENANTS:
        kubectl("delete", "jobs", "--all", "-n", t, "--wait=false")
    end = time.time() + 90
    while time.time() < end:
        left = sum(len(json.loads(kubectl("get", "pods", "-n", t, "-o", "json"))["items"])
                   for t in ([tenant] if tenant else TENANTS))
        if not left:
            return
        time.sleep(1)
    raise RuntimeError("pods did not go away")


def failure(status):
    """Why a pod failed: the node's own message, or the container's exit code."""
    parts = [status.get("reason", ""), status.get("message", "")]
    for c in status.get("containerStatuses", []):
        t = c.get("state", {}).get("terminated", {})
        parts += [t.get("reason", ""), f"exit {t.get('exitCode')}", t.get("message", "")]
    return " | ".join(x for x in parts if x)[:400]


class Recorder:
    """Watches the tenants' pods and keeps one row per pod on this host's clock."""

    def __init__(self):
        self.pods = {}
        self.lock = threading.Lock()
        self.proc = subprocess.Popen(
            ["kubectl", "get", "pods", "-A", "-l", "fairshare.io/queue",
             "--watch", "--output-watch-events", "-o", "json"],
            stdout=subprocess.PIPE, text=True)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:  # one compact JSON event per line
            ev = json.loads(line)
            self._event(ev["type"], ev["object"], time.time())

    def _event(self, kind, p, now):
        meta, status = p["metadata"], p.get("status", {})
        with self.lock:
            row = self.pods.setdefault(meta["uid"], {
                "pod": meta["name"], "job": meta["labels"].get("job-name", ""),
                "tenant": meta["labels"]["fairshare.io/queue"],
                "gpus": sum(int(c["resources"]["requests"][GPU]) for c in p["spec"]["containers"]),
                "created": now, "scheduled": None, "running": None, "ended": None, "outcome": None})
            if p["spec"].get("nodeName") and row["scheduled"] is None:
                row["scheduled"] = now
            if status.get("phase") == "Running" and row["running"] is None:
                row["running"] = now
            if any(c["type"] == "DisruptionTarget" and c["status"] == "True" for c in status.get("conditions", [])):
                row["evicted"] = True
            if meta.get("deletionTimestamp"):
                row["deleting"] = True
            if row["ended"] is None:
                if status.get("phase") in ("Succeeded", "Failed"):
                    row["ended"] = now
                    row["outcome"] = "evicted" if row.get("evicted") else (
                        "deleted" if row.get("deleting") and status["phase"] == "Failed" else status["phase"].lower())
                    if row["outcome"] == "failed":
                        row["reason"] = failure(status)
                elif kind == "DELETED":
                    row["ended"] = now
                    row["outcome"] = "evicted" if row.get("evicted") else "deleted"

    def rows(self):
        with self.lock:
            return [dict(r) for r in self.pods.values()]

    def failed(self):
        return [r for r in self.rows() if r["outcome"] == "failed"]

    def held(self, tenant):
        return sum(r["gpus"] for r in self.rows()
                   if r["tenant"] == tenant and r["scheduled"] and not r["ended"])

    def stop(self):
        self.proc.terminate()

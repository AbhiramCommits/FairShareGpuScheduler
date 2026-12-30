# FairShareGpuScheduler

I built a Kubernetes scheduler plugin and a quota controller that let several teams share one pool of GPUs.
Each team gets a guaranteed number of GPUs, can borrow idle ones, and gives them back when the owner needs them.
Waiting jobs start in order of weighted share, and a cost layer turns GPU time into dollars per team.

Hardware: quota checks on 4x RTX 4090, one trace replay on 2x RTX 3060 (each shared in two), the rest on fake GPUs or in a simulator.

## Results

### Quota checks on 4x RTX 4090

One k3s node, NVIDIA device plugin, CUDA n-body jobs, three tenants with weights 2:1:1 and guarantees of 2, 1 and 1 GPUs. All 10 checks passed.

| Check | Result |
|---|---|
| Borrow limit on an idle pool | held 2 of 2 allowed, never more |
| Each pod sees only its own GPU | yes |
| tenant-a borrows idle GPUs | 4 GPUs held after 0.2 s |
| tenant-c gets its guaranteed GPU back from a full pool | 4.2 s |
| tenant-b gets its guaranteed GPU back | 4.8 s |
| Evictions once every guarantee is met | 0 |
| Start order of waiting jobs (target 0.50 / 0.25 / 0.25) | 0.488 / 0.258 / 0.254 |
| Failed jobs | 0 |

### Trace replay: live cluster against the simulator

The same 10-minute trace (82 jobs, 4 GPU slots, more work than fits) each time. Waits count only jobs that started.

| Run | GPUs allocated | Median wait | p95 wait | Fairness deviation | Reclaims | Jobs done |
|---|---:|---:|---:|---:|---:|---:|
| Fair share, 2x RTX 3060 shared in two (1 run) | 0.989 | 114 s | 407 s | 0.086 | 6 | 54 |
| Fair share, kind with fake GPUs (4 runs) | 0.945-0.990 | 41-116 s | 422-468 s | 0.061-0.125 | 6-9 | 54-58 |
| Fair share, simulator | 0.996 | 38 s | 444 s | 0.058 | 11 | 59 |
| Default scheduler, kind with fake GPUs (4 runs) | 0.962-0.981 | 20-31 s | 390-543 s | 0.167-0.289 | 0 | 55-61 |
| Default scheduler, simulator | 0.996 | 238 s | 399 s | 0.378 | 0 | 57 |

Fairness deviation is the largest gap between a tenant's share of GPU time and its entitlement, so lower is better. On the RTX 3060s, mean GPU utilisation was 97.9%.

- My scheduler shares GPUs more fairly than the default one on a live cluster, but its median wait is longer.
- The simulator is close for my scheduler's fairness and p95 wait. It is wrong about the default scheduler: it makes the median wait about ten times too long.

### Large simulated benchmark

850 jobs, 4 tenants (4:2:1:1), 32 GPUs on 4 nodes, 24 hours, from `results/benchmark.json`.

| Metric | FIFO | default-binpack | fairshare |
|---|---:|---:|---:|
| GPU allocation ratio | 0.999 | 0.999 | 0.989 |
| Median wait (s) | 14526 | 42445 | 1428 |
| p95 wait (s) | 62197 | 76754 | 21735 |
| Fairness deviation | 0.511 | 0.875 | 0.146 |
| Jobs done in 24 h | 331 | 123 | 456 |

`default-binpack` is my model of the default scheduler. The replay above shows that model is too pessimistic, so I would not read this table as a gain over the Kubernetes default.

## Validated and not validated

| Part | Status |
|---|---|
| Borrow limit, reclaim, start order | 4x RTX 4090, and fake GPUs in CI |
| Trace replay with CUDA jobs | 2 shared RTX 3060s, my scheduler only, one run |
| Trace replay on 4 whole GPUs | not done: the node rejected jobs part-way (see Limitations) |
| Default scheduler comparison | fake GPUs only |
| Multi-node packing, NVLink and NUMA placement | fake GPUs and simulator only |
| Cost metrics | non-zero in the kind end-to-end test, not checked against a bill |

## How it works

- **Scheduler plugin** (`cmd/scheduler`, `pkg/plugin`): orders waiting pods by weighted share, checks the borrow limit, places pods and reserves GPUs.
- **Quota controller** (`cmd/controller`, `pkg/controller`): when a tenant is waiting for GPUs it is guaranteed, it evicts borrowers through the Eviction API. It also serves Prometheus metrics on `:9090`.
- **Simulator** (`pkg/sim`): runs traces with the same fair-share and topology code.

Tenants are `Queue` objects (weight, guarantee, borrow limit). A pod joins one through the `fairshare.io/queue` label or a `QueueBinding`.

## How to run

```bash
go test ./... -race      # unit tests
make bench               # large simulated benchmark
hack/e2e.sh              # end-to-end test on its own kind cluster

# On an Ubuntu VM with NVIDIA drivers, as root (this installs k3s)
docker build -t fairshare-gpu-scheduler:latest . && docker save fairshare-gpu-scheduler:latest -o image.tar
IMAGE_TAR=$PWD/image.tar bash hack/realgpu/setup-vm.sh
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
python3 hack/realgpu/checks.py --out checks.json
python3 hack/realgpu/replay.py --trace testdata/trace-4gpu.json --scheduler fairshare --out replay.json
```

`SLICES=2` shares each GPU in two. The Grafana dashboard is `dashboards/chargeback.json`.

## Limitations

- NVIDIA's device plugin (v0.17.4) needed two changes on the rented VMs. Its health checks held each pod start back by up to 10 s, so they are off and a failing GPU stays in service. It also lost its GPUs after a host `systemctl daemon-reload`, which is probably what stopped my 4-GPU replay, so it now runs privileged. I reproduced that failure and tested the fix on the 2x RTX 3060 machine.
- One cluster only, and the GPU runs used a single node.
- Reclaiming a GPU kills the borrower's job. There is no checkpointing.
- Replays vary from run to run, and I have one run on physical GPUs.

## What I learned

- TODO
- TODO
- TODO

## License

MIT, see [LICENSE](./LICENSE).

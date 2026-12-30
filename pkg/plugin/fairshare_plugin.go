/*
Copyright 2026 The FairShareGpuScheduler Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package plugin

import (
	"context"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	framework "k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/abhiramkasireddi/fairshare-gpu-scheduler/pkg/fairshare"
	"github.com/abhiramkasireddi/fairshare-gpu-scheduler/pkg/topology"
)

// Name is the scheduler plugin name registered with the framework.
const Name = "FairShareGPU"

// GPUResourceName is the extended resource used for GPU accounting.
const GPUResourceName = "nvidia.com/gpu"

// FairShareGPU is the scheduler-framework plugin implementing hierarchical
// quota admission, topology-aware scoring and guarantee-safe preemption.
type FairShareGPU struct {
	handle   framework.Handle
	registry *Registry
	usage    *usageTracker // nil when no pod informer is available
}

var _ framework.QueueSortPlugin = &FairShareGPU{}
var _ framework.PreFilterPlugin = &FairShareGPU{}
var _ framework.FilterPlugin = &FairShareGPU{}
var _ framework.ScorePlugin = &FairShareGPU{}
var _ framework.PostFilterPlugin = &FairShareGPU{}
var _ framework.ReservePlugin = &FairShareGPU{}

// defaultRegistry is the process-wide registry shared by all plugin instances
// and kept up to date from the Kubernetes API by the scheduler's sync loop.
var defaultRegistry = NewRegistry()

// DefaultRegistry returns the shared registry used by the plugin.
func DefaultRegistry() *Registry { return defaultRegistry }

// New constructs the plugin. It satisfies the framework.PluginFactory signature
// used by app.WithPlugin.
func New(_ context.Context, _ runtime.Object, handle framework.Handle) (framework.Plugin, error) {
	if defaultRegistry.Tree() == nil {
		root := fairshare.QueueSpec{
			Name:        "root",
			Weight:      1,
			Guaranteed:  fairshare.ResourceVec{GPUResourceName: 32},
			BorrowLimit: fairshare.ResourceVec{GPUResourceName: 32},
		}
		def := fairshare.QueueSpec{
			Name:        "default-queue",
			Parent:      "root",
			Weight:      1,
			Guaranteed:  fairshare.ResourceVec{GPUResourceName: 32},
			BorrowLimit: fairshare.ResourceVec{GPUResourceName: 32},
			Preemptible: true,
			Reclaimable: true,
		}
		_ = defaultRegistry.SetQueues([]fairshare.QueueSpec{root, def})
	}
	pl := &FairShareGPU{handle: handle, registry: defaultRegistry}
	if handle != nil {
		if f := handle.SharedInformerFactory(); f != nil {
			u, err := newUsageTracker(f.Core().V1().Pods().Informer(), pl.queueOf)
			if err != nil {
				return nil, err
			}
			pl.usage = u
		}
	}
	return pl, nil
}

// queueOf returns the queue a pod is charged to.
func (pl *FairShareGPU) queueOf(pod *v1.Pod) string {
	if q := pl.registry.ResolveQueue(pod); q != "" {
		return q
	}
	return "default-queue"
}

// refreshUsage charges every queue with the GPUs its live pods hold now.
func (pl *FairShareGPU) refreshUsage() {
	if pl.usage != nil {
		pl.registry.SetUsage(pl.usage.now().queue)
	}
}

// Less orders waiting pods by fair share: the queue with the lowest weighted
// share goes first, then higher pod priority, then the older pod.
func (pl *FairShareGPU) Less(a, b *framework.QueuedPodInfo) bool {
	var held map[string]float64
	if pl.usage != nil {
		held = pl.usage.now().queue
	}
	return pl.goesFirst(a.Pod, b.Pod, held)
}

func (pl *FairShareGPU) goesFirst(a, b *v1.Pod, held map[string]float64) bool {
	if qa, qb := pl.queueOf(a), pl.queueOf(b); qa != qb {
		if sa, sb := pl.registry.Share(qa, held[qa]), pl.registry.Share(qb, held[qb]); sa != sb {
			return sa < sb
		}
	}
	if pa, pb := corev1helpers.PodPriority(a), corev1helpers.PodPriority(b); pa != pb {
		return pa > pb
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// nextInLine returns the waiting pod that fair share places next on the GPUs
// that are free now, or nil if none fits.
func (pl *FairShareGPU) nextInLine(schedulerName string, u usage) *v1.Pod {
	var best *v1.Pod
	for _, p := range pl.usage.waiting(schedulerName) {
		g := podGPURequest(p)
		if ok, _ := pl.registry.Admit(pl.queueOf(p), g); !ok || !pl.registry.FitsSomeNode(g, u.node) {
			pl.usage.notPlaceable(p)
			continue
		}
		if best == nil || pl.goesFirst(p, best, u.queue) {
			best = p
		}
	}
	return best
}

// Registry exposes the plugin's shared state for external configuration and tests.
func (pl *FairShareGPU) Registry() *Registry { return pl.registry }

// Name returns the plugin name.
func (pl *FairShareGPU) Name() string { return Name }

// PreFilter resolves the pod's queue via QueueBinding and enforces CanAdmit.
func (pl *FairShareGPU) PreFilter(_ context.Context, _ *framework.CycleState, pod *v1.Pod) (*framework.PreFilterResult, *framework.Status) {
	pl.refreshUsage()
	ok, reason := pl.registry.Admit(pl.queueOf(pod), podGPURequest(pod))
	if !ok {
		return nil, framework.NewStatus(framework.Unschedulable, "queue admission denied: "+reason)
	}
	// The scheduler's retry queue releases pods in the order their retry is due,
	// so check that no other queue's pod should take the free GPUs first.
	if pl.usage != nil {
		u := pl.usage.now()
		next := pl.nextInLine(pod.Spec.SchedulerName, u)
		if next != nil && pl.queueOf(next) != pl.queueOf(pod) && pl.goesFirst(next, pod, u.queue) && pl.usage.mayYieldTo(next, time.Now()) {
			return nil, framework.NewStatus(framework.Unschedulable, "queue "+pl.queueOf(next)+" has a lower share and goes first")
		}
	}
	return nil, nil
}

// PreFilterExtensions returns nil; this plugin does not implement remove.
func (pl *FairShareGPU) PreFilterExtensions() framework.PreFilterExtensions { return nil }

// Filter rejects nodes without enough free GPU.
func (pl *FairShareGPU) Filter(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeInfo *framework.NodeInfo) *framework.Status {
	if nodeInfo == nil || nodeInfo.Node() == nil {
		return framework.NewStatus(framework.Error, "node info missing")
	}
	node := nodeInfo.Node()
	if freeGPUsOnNode(node, nodeInfo) < podGPURequest(pod) {
		return framework.NewStatus(framework.Unschedulable, "insufficient free GPUs on node "+node.Name)
	}
	return nil
}

// Score delegates to topology-aware scoring.
func (pl *FairShareGPU) Score(_ context.Context, _ *framework.CycleState, pod *v1.Pod, nodeName string) (int64, *framework.Status) {
	ns, ok := pl.registry.NodeState(nodeName)
	if !ok {
		ns = topology.NodeGPUState{NodeName: nodeName, FreeGPUs: 8, TotalGPUs: 8, NVLinkGroup: "group-0", NUMANode: "0"}
	}
	return topology.ScoreNode(podGPURequest(pod), ns), nil
}

// ScoreExtensions returns this plugin to enable NormalizeScore.
func (pl *FairShareGPU) ScoreExtensions() framework.ScoreExtensions { return pl }

// NormalizeScore clamps scores into the framework's 0-100 range.
func (pl *FairShareGPU) NormalizeScore(_ context.Context, _ *framework.CycleState, _ *v1.Pod, scores framework.NodeScoreList) *framework.Status {
	for i := range scores {
		if scores[i].Score > framework.MaxNodeScore {
			scores[i].Score = framework.MaxNodeScore
		}
		if scores[i].Score < framework.MinNodeScore {
			scores[i].Score = framework.MinNodeScore
		}
	}
	return nil
}

// PostFilter holds a node for a pod that is owed GPUs under its queue's
// guarantee while the controller evicts borrowers from it. A pod that would
// itself be borrowing never displaces anyone.
func (pl *FairShareGPU) PostFilter(_ context.Context, _ *framework.CycleState, pod *v1.Pod, filtered framework.NodeToStatusMap) (*framework.PostFilterResult, *framework.Status) {
	// Returned on failure to drop any nomination left from an earlier attempt.
	clearNomination := framework.NewPostFilterResultWithNominatedNode("")
	needed := podGPURequest(pod)
	if !pl.registry.WithinGuarantee(pl.queueOf(pod), needed) {
		return clearNomination, framework.NewStatus(framework.Unschedulable, "queue would be borrowing, so it cannot preempt")
	}
	candidates := pl.gatherCandidates(filtered)
	victims, ok := SelectVictims(candidates, needed)
	if !ok {
		return clearNomination, framework.NewStatus(framework.Unschedulable, "no guarantee-safe victim found")
	}
	node := victimNode(victims)
	if node == "" {
		return clearNomination, framework.NewStatus(framework.Unschedulable, "no node fits after preemption")
	}
	return framework.NewPostFilterResultWithNominatedNode(node), nil
}

// Reserve charges the pod's queue before the binding is visible in the API.
func (pl *FairShareGPU) Reserve(_ context.Context, state *framework.CycleState, pod *v1.Pod, node string) *framework.Status {
	pl.registry.charge(pl.queueOf(pod), podGPURequest(pod))
	if pl.usage != nil {
		pl.usage.assume(pod, node)
		// GPUs may still be free: wake the next pod instead of leaving it to its
		// retry timer.
		if next := pl.nextInLine(pod.Spec.SchedulerName, pl.usage.now()); next != nil {
			activate(state, next)
		}
	}
	return nil
}

// activate asks the scheduler to retry a waiting pod once this cycle is done.
func activate(state *framework.CycleState, pod *v1.Pod) {
	data, err := state.Read(framework.PodsToActivateKey)
	if err != nil {
		return
	}
	if s, ok := data.(*framework.PodsToActivate); ok {
		s.Lock()
		defer s.Unlock()
		s.Map[pod.Namespace+"/"+pod.Name] = pod
	}
}

// Unreserve rolls back a Reserve.
func (pl *FairShareGPU) Unreserve(_ context.Context, _ *framework.CycleState, pod *v1.Pod, _ string) {
	if pl.usage != nil {
		pl.usage.forget(pod)
	}
	pl.registry.charge(pl.queueOf(pod), -podGPURequest(pod))
}

// gatherCandidates builds victim candidates from the nodes that failed filtering.
func (pl *FairShareGPU) gatherCandidates(filtered framework.NodeToStatusMap) []VictimCandidate {
	if pl.handle == nil {
		return nil
	}
	lister := pl.handle.SnapshotSharedLister()
	if lister == nil {
		return nil
	}
	infos, err := lister.NodeInfos().List()
	if err != nil {
		return nil
	}
	var out []VictimCandidate
	tree := pl.registry.Tree()
	for _, info := range infos {
		if info == nil || info.Node() == nil {
			continue
		}
		nodeName := info.Node().Name
		if len(filtered) > 0 {
			if _, failed := filtered[nodeName]; !failed {
				continue
			}
		}
		for _, pi := range info.Pods {
			if pi.Pod == nil {
				continue
			}
			out = append(out, pl.candidateFor(pi.Pod, nodeName, tree))
		}
	}
	return out
}

func (pl *FairShareGPU) candidateFor(p *v1.Pod, nodeName string, tree *fairshare.QueueNode) VictimCandidate {
	qName := pl.queueOf(p)
	q := FindQueue(tree, qName)
	alloc, guar := 0.0, 0.0
	preemptible := true
	if q != nil {
		alloc = q.Allocated[GPUResourceName]
		guar = q.Guaranteed[GPUResourceName]
		preemptible = q.Preemptible
	}
	var start time.Time
	if p.Status.StartTime != nil {
		start = p.Status.StartTime.Time
	}
	var prio int32
	if p.Spec.Priority != nil {
		prio = *p.Spec.Priority
	}
	return VictimCandidate{
		PodName:         p.Name,
		NodeName:        nodeName,
		Queue:           qName,
		Priority:        prio,
		StartTime:       start,
		GPUs:            podGPURequest(p),
		QueueAllocated:  alloc,
		QueueGuaranteed: guar,
		Preemptible:     preemptible,
	}
}

func victimNode(victims []VictimCandidate) string {
	if len(victims) == 0 {
		return ""
	}
	freed := map[string]int{}
	for _, v := range victims {
		freed[v.NodeName] += v.GPUs
	}
	best := ""
	bestFreed := -1
	for node, g := range freed {
		if g > bestFreed || (g == bestFreed && node < best) {
			best = node
			bestFreed = g
		}
	}
	return best
}

// podGPURequest sums the nvidia.com/gpu requests across a pod's containers.
// Pods that request no GPU return 0 so they do not consume extended resource
// capacity during filtering.
func podGPURequest(pod *v1.Pod) int {
	total := 0
	for _, c := range pod.Spec.Containers {
		if q, ok := c.Resources.Requests[v1.ResourceName(GPUResourceName)]; ok {
			total += int(q.Value())
		}
	}
	return total
}

// freeGPUsOnNode reports free GPU capacity considering already-assigned pods.
func freeGPUsOnNode(node *v1.Node, nodeInfo *framework.NodeInfo) int {
	total := 0
	if q, ok := node.Status.Allocatable[v1.ResourceName(GPUResourceName)]; ok {
		total = int(q.Value())
	}
	used := 0
	if nodeInfo != nil {
		for _, p := range nodeInfo.Pods {
			if p.Pod != nil {
				used += podGPURequest(p.Pod)
			}
		}
	}
	if total-used < 0 {
		return 0
	}
	return total - used
}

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
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	framework "k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/abhiramkasireddi/fairshare-gpu-scheduler/pkg/fairshare"
	"github.com/abhiramkasireddi/fairshare-gpu-scheduler/pkg/topology"
)

func gpus(n float64) fairshare.ResourceVec { return fairshare.ResourceVec{GPUResourceName: n} }

func fourGPUQueues() []fairshare.QueueSpec {
	return []fairshare.QueueSpec{
		{Name: "root", Weight: 1, Guaranteed: gpus(4)},
		{Name: "tenant-a", Parent: "root", Weight: 2, Guaranteed: gpus(2), BorrowLimit: gpus(2), Preemptible: true},
		{Name: "tenant-b", Parent: "root", Weight: 1, Guaranteed: gpus(1), BorrowLimit: gpus(1), Preemptible: true},
	}
}

// livePlugin returns a plugin backed by a pod store that tests write directly.
func livePlugin(t *testing.T) (*FairShareGPU, cache.Indexer) {
	t.Helper()
	f := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
	p, err := New(context.TODO(), nil, &fakeHandle{
		lister:    &fakeSharedLister{nodeLister: &fakeNodeInfoLister{}},
		informers: f,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	pl := p.(*FairShareGPU)
	if err := pl.Registry().SetQueues(fourGPUQueues()); err != nil {
		t.Fatalf("SetQueues: %v", err)
	}
	pl.Registry().SetCapacity(gpus(4))
	return pl, f.Core().V1().Pods().Informer().GetIndexer()
}

func placed(name, queue string, n int, node string, phase v1.PodPhase) *v1.Pod {
	p := makePod(name, queue, n, 0, time.Now())
	p.UID = types.UID(name)
	p.Spec.NodeName = node
	p.Status.Phase = phase
	return p
}

func TestBorrowCapSurvivesQueueRefresh(t *testing.T) {
	pl, store := livePlugin(t)
	_ = store.Add(placed("b1", "tenant-b", 1, "n", v1.PodRunning))
	_ = store.Add(placed("b2", "tenant-b", 1, "n", v1.PodRunning))
	for _, when := range []string{"before", "after"} {
		if _, st := pl.PreFilter(context.TODO(), nil, placed("b3", "tenant-b", 1, "", v1.PodPending)); st.IsSuccess() {
			t.Fatalf("%s refresh: a third GPU was admitted over a cap of 2", when)
		}
		if err := pl.Registry().SetQueues(fourGPUQueues()); err != nil {
			t.Fatal(err)
		}
		if got := pl.Registry().Allocated("tenant-b"); got != 2 {
			t.Fatalf("refresh reset usage to %v, want 2", got)
		}
	}
	_ = store.Delete(placed("b1", "tenant-b", 1, "n", v1.PodRunning))
	if _, st := pl.PreFilter(context.TODO(), nil, placed("b3", "tenant-b", 1, "", v1.PodPending)); !st.IsSuccess() {
		t.Fatalf("a finished pod should free quota: %v", st.Message())
	}
}

func TestUsageCountsReservedPodOnce(t *testing.T) {
	pl, store := livePlugin(t)
	waiting := placed("a1", "tenant-a", 2, "", v1.PodPending)
	_ = store.Add(waiting)
	pl.Reserve(context.TODO(), framework.NewCycleState(), waiting, "n")
	if got := pl.usage.now().queue["tenant-a"]; got != 2 {
		t.Fatalf("reserved pod: got %v GPUs, want 2", got)
	}
	_ = store.Update(placed("a1", "tenant-a", 2, "n", v1.PodRunning))
	if got := pl.usage.now().queue["tenant-a"]; got != 2 {
		t.Fatalf("bound pod: got %v GPUs, want 2", got)
	}
	_ = store.Update(placed("a1", "tenant-a", 2, "n", v1.PodSucceeded))
	if got := pl.usage.now().queue["tenant-a"]; got != 0 {
		t.Fatalf("finished pod: got %v GPUs, want 0", got)
	}
	pl.Reserve(context.TODO(), framework.NewCycleState(), waiting, "n")
	pl.Unreserve(context.TODO(), nil, waiting, "n")
	if got := pl.usage.now().queue["tenant-a"]; got != 0 {
		t.Fatalf("unreserved pod: got %v GPUs, want 0", got)
	}
}

func TestLessPutsLowestWeightedShareFirst(t *testing.T) {
	pl, store := livePlugin(t)
	now := time.Now()
	info := func(name, queue string, prio int32, at time.Time) *framework.QueuedPodInfo {
		p := makePod(name, queue, 1, prio, now)
		p.CreationTimestamp = metav1.NewTime(at)
		pi, _ := framework.NewPodInfo(p)
		return &framework.QueuedPodInfo{PodInfo: pi}
	}
	a, b := info("a", "tenant-a", 0, now), info("b", "tenant-b", 1000, now.Add(-time.Minute))
	// tenant-a holds 1 of weight 2, tenant-b holds 1 of weight 1.
	_ = store.Add(placed("ra", "tenant-a", 1, "n", v1.PodRunning))
	_ = store.Add(placed("rb", "tenant-b", 1, "n", v1.PodRunning))
	if !pl.Less(a, b) || pl.Less(b, a) {
		t.Fatal("tenant-a has the lower weighted share and must go first, whatever the priority or age")
	}
	// Equal weighted shares fall back to priority, then age.
	_ = store.Add(placed("ra2", "tenant-a", 1, "n", v1.PodRunning))
	if !pl.Less(b, a) {
		t.Fatal("equal shares: higher priority must go first")
	}
	if !pl.Less(info("old", "tenant-a", 0, now.Add(-time.Second)), a) {
		t.Fatal("same queue and priority: the older pod must go first")
	}
}

func TestPostFilterRefusesBorrower(t *testing.T) {
	pl, store := livePlugin(t)
	_ = store.Add(placed("b1", "tenant-b", 1, "n", v1.PodRunning))
	pl.refreshUsage()
	res, st := pl.PostFilter(context.TODO(), nil, placed("b2", "tenant-b", 1, "", v1.PodPending), nil)
	if st.IsSuccess() || res == nil || res.NominatedNodeName != "" {
		t.Fatalf("a pod beyond its guarantee must not hold a node, got %+v %v", res, st)
	}
}

func TestPodYieldsToLowerShareThatFits(t *testing.T) {
	pl, store := livePlugin(t)
	pl.Registry().SetNodeStates(map[string]topology.NodeGPUState{"n": {NodeName: "n", TotalGPUs: 4}})
	_ = store.Add(placed("ra", "tenant-a", 2, "n", v1.PodRunning)) // weighted share 1/4
	a := placed("a-wait", "tenant-a", 1, "", v1.PodPending)
	b := placed("b-wait", "tenant-b", 1, "", v1.PodPending) // weighted share 0
	_ = store.Add(a)
	_ = store.Add(b)

	admitted := func(p *v1.Pod) bool {
		_, st := pl.PreFilter(context.TODO(), nil, p)
		return st.IsSuccess()
	}
	if admitted(a) {
		t.Fatal("tenant-a must step aside while tenant-b has a lower share and fits")
	}
	if !admitted(b) {
		t.Fatal("tenant-b is next in line and must be admitted")
	}

	// Placing b leaves one GPU free, so the next pod is woken.
	state := framework.NewCycleState()
	wake := &framework.PodsToActivate{Map: map[string]*v1.Pod{}}
	state.Write(framework.PodsToActivateKey, wake)
	pl.Reserve(context.TODO(), state, b, "n")
	if len(wake.Map) != 1 || wake.Map["default/a-wait"] == nil {
		t.Fatalf("expected a-wait to be woken, got %v", wake.Map)
	}
	if !admitted(a) {
		t.Fatal("nobody is ahead of tenant-a any more")
	}
	pl.Unreserve(context.TODO(), state, b, "n")

	// A pod that looks placeable but never gets placed cannot block the rest.
	pl.usage.yieldedTo[b.UID] = time.Now().Add(-2 * maxYield)
	if !admitted(a) {
		t.Fatal("tenant-a must stop yielding to a pod that is not being placed")
	}
}

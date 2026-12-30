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
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
)

// holderIndex indexes the pods that hold GPUs on a node.
const holderIndex = "fairshare-gpu-holder"

// maxYield is how long pods step aside for one that looks placeable but does not
// get placed, for example because its CPU request fits nowhere.
const maxYield = 3 * time.Second

// usage is the number of GPUs held per queue and per node.
type usage struct {
	queue map[string]float64
	node  map[string]int
}

// usageTracker counts the GPUs each queue holds from the scheduler's own pod
// informer. The informer updates its store before it notifies the scheduler, so
// a pod that finished is already gone from the count when its GPUs are offered
// to the next one.
type usageTracker struct {
	pods    cache.Indexer
	queueOf func(*v1.Pod) string

	mu        sync.Mutex
	assumed   map[types.UID]assumedPod // reserved, but not yet bound in the store
	yieldedTo map[types.UID]time.Time  // when others first stepped aside for a pod
}

type assumedPod struct {
	pod  *v1.Pod
	node string
}

func newUsageTracker(inf cache.SharedIndexInformer, queueOf func(*v1.Pod) string) (*usageTracker, error) {
	err := inf.AddIndexers(cache.Indexers{holderIndex: func(obj interface{}) ([]string, error) {
		if p, ok := obj.(*v1.Pod); ok && holdsGPUs(p) {
			return []string{"yes"}, nil
		}
		return nil, nil
	}})
	if err != nil {
		return nil, err
	}
	return &usageTracker{
		pods: inf.GetIndexer(), queueOf: queueOf,
		assumed: map[types.UID]assumedPod{}, yieldedTo: map[types.UID]time.Time{},
	}, nil
}

func holdsGPUs(p *v1.Pod) bool {
	return p.Spec.NodeName != "" && p.Status.Phase != v1.PodSucceeded &&
		p.Status.Phase != v1.PodFailed && podGPURequest(p) > 0
}

func (u *usageTracker) assume(p *v1.Pod, node string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.assumed[p.UID] = assumedPod{pod: p, node: node}
	delete(u.yieldedTo, p.UID)
}

func (u *usageTracker) forget(p *v1.Pod) {
	u.mu.Lock()
	defer u.mu.Unlock()
	delete(u.assumed, p.UID)
}

// now returns the GPUs held at this moment, including pods reserved but not yet
// bound.
func (u *usageTracker) now() usage {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := usage{queue: map[string]float64{}, node: map[string]int{}}
	add := func(p *v1.Pod, node string) {
		g := podGPURequest(p)
		out.queue[u.queueOf(p)] += float64(g)
		out.node[node] += g
	}
	// Settle assumed pods first: one that binds while this runs is then still
	// counted once, from the assumed set.
	counted := map[types.UID]bool{}
	for uid, a := range u.assumed {
		obj, exists, err := u.pods.GetByKey(a.pod.Namespace + "/" + a.pod.Name)
		if err == nil {
			stored, ok := obj.(*v1.Pod)
			if !exists || !ok || stored.UID != uid || stored.Spec.NodeName != "" {
				delete(u.assumed, uid)
				continue
			}
		}
		counted[uid] = true
		add(a.pod, a.node)
	}
	objs, err := u.pods.ByIndex(holderIndex, "yes")
	if err != nil {
		return out
	}
	for _, o := range objs {
		if p, ok := o.(*v1.Pod); ok && !counted[p.UID] {
			add(p, p.Spec.NodeName)
		}
	}
	return out
}

// waiting returns the GPU pods of one scheduler that have no node yet.
func (u *usageTracker) waiting(schedulerName string) []*v1.Pod {
	u.mu.Lock()
	defer u.mu.Unlock()
	var out []*v1.Pod
	for _, o := range u.pods.List() {
		p, ok := o.(*v1.Pod)
		if !ok || p.Spec.NodeName != "" || p.DeletionTimestamp != nil ||
			p.Spec.SchedulerName != schedulerName || podGPURequest(p) == 0 {
			continue
		}
		if _, reserved := u.assumed[p.UID]; !reserved {
			out = append(out, p)
		}
	}
	return out
}

// mayYieldTo reports whether to keep stepping aside for a placeable pod.
func (u *usageTracker) mayYieldTo(p *v1.Pod, t time.Time) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	since, seen := u.yieldedTo[p.UID]
	if !seen {
		u.yieldedTo[p.UID] = t
		return true
	}
	return t.Sub(since) <= maxYield
}

// notPlaceable restarts that clock for a pod that cannot be placed right now.
func (u *usageTracker) notPlaceable(p *v1.Pod) {
	u.mu.Lock()
	defer u.mu.Unlock()
	delete(u.yieldedTo, p.UID)
}

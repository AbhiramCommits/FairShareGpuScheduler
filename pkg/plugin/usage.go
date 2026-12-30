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

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
)

// holderIndex indexes the pods that hold GPUs on a node.
const holderIndex = "fairshare-gpu-holder"

// usageTracker counts the GPUs each queue holds from the scheduler's own pod
// informer. The informer updates its store before it notifies the scheduler, so
// a pod that finished is already gone from the count when its GPUs are offered
// to the next one.
type usageTracker struct {
	pods    cache.Indexer
	queueOf func(*v1.Pod) string

	mu      sync.Mutex
	assumed map[types.UID]*v1.Pod // reserved, but not yet bound in the store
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
	return &usageTracker{pods: inf.GetIndexer(), queueOf: queueOf, assumed: map[types.UID]*v1.Pod{}}, nil
}

func holdsGPUs(p *v1.Pod) bool {
	return p.Spec.NodeName != "" && p.Status.Phase != v1.PodSucceeded &&
		p.Status.Phase != v1.PodFailed && podGPURequest(p) > 0
}

func (u *usageTracker) assume(p *v1.Pod) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.assumed[p.UID] = p
}

func (u *usageTracker) forget(p *v1.Pod) {
	u.mu.Lock()
	defer u.mu.Unlock()
	delete(u.assumed, p.UID)
}

// byQueue returns the GPUs held per queue, including pods reserved but not yet
// bound.
func (u *usageTracker) byQueue() map[string]float64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := map[string]float64{}
	// Settle assumed pods first: one that binds while this runs is then still
	// counted once, from the assumed set.
	counted := map[types.UID]bool{}
	for uid, p := range u.assumed {
		obj, exists, err := u.pods.GetByKey(p.Namespace + "/" + p.Name)
		if err == nil {
			stored, ok := obj.(*v1.Pod)
			if !exists || !ok || stored.UID != uid || stored.Spec.NodeName != "" {
				delete(u.assumed, uid)
				continue
			}
		}
		counted[uid] = true
		out[u.queueOf(p)] += float64(podGPURequest(p))
	}
	objs, err := u.pods.ByIndex(holderIndex, "yes")
	if err != nil {
		return out
	}
	for _, o := range objs {
		if p, ok := o.(*v1.Pod); ok && !counted[p.UID] {
			out[u.queueOf(p)] += float64(podGPURequest(p))
		}
	}
	return out
}

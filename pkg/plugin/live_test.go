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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/events"
	"k8s.io/kubernetes/pkg/scheduler"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/profile"

	kubeconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
)

// TestSchedulingLoopHonoursBorrowCap runs the real scheduling loop on an idle
// 4-GPU node: tenant-b gets its guarantee plus its borrow limit and no more.
func TestSchedulingLoopHonoursBorrowCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cs := fake.NewSimpleClientset(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n"}, Status: v1.NodeStatus{
		Allocatable: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("4"), "cpu": resource.MustParse("8"), "memory": resource.MustParse("8Gi"), "pods": resource.MustParse("100")}}})
	_ = defaultRegistry.SetQueues(fourGPUQueues())
	defaultRegistry.SetCapacity(gpus(4))
	cfg, err := latest.Default()
	if err != nil {
		t.Fatal(err)
	}
	prof := cfg.Profiles[0]
	prof.SchedulerName = "fairshare-scheduler"
	on := kubeconfig.PluginSet{Enabled: []kubeconfig.Plugin{{Name: Name}}}
	p := prof.Plugins
	p.QueueSort = kubeconfig.PluginSet{Enabled: on.Enabled, Disabled: []kubeconfig.Plugin{{Name: "PrioritySort"}}}
	p.PreFilter, p.Filter, p.Score, p.Reserve = on, on, on, on
	p.PostFilter = kubeconfig.PluginSet{Enabled: on.Enabled, Disabled: []kubeconfig.Plugin{{Name: "DefaultPreemption"}}}
	inf := scheduler.NewInformerFactory(cs, 0)
	b := events.NewBroadcaster(&events.EventSinkImpl{Interface: cs.EventsV1()})
	s, err := scheduler.New(ctx, cs, inf, nil, profile.NewRecorderFactory(b), scheduler.WithProfiles(prof),
		scheduler.WithFrameworkOutOfTreeRegistry(frameworkruntime.Registry{Name: New}))
	if err != nil {
		t.Fatal(err)
	}
	inf.Start(ctx.Done())
	inf.WaitForCacheSync(ctx.Done())
	go s.Run(ctx)
	for _, n := range []string{"b1", "b2", "b3"} {
		pod := makePod(n, "tenant-b", 1, 0, time.Now())
		pod.UID = types.UID(n)
		pod.Spec.SchedulerName = "fairshare-scheduler"
		pod.Status = v1.PodStatus{Phase: v1.PodPending}
		if _, err := cs.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	bound := func() int {
		n := 0
		for _, a := range cs.Actions() {
			if a.GetVerb() == "create" && a.GetSubresource() == "binding" {
				n++
			}
		}
		return n
	}
	for i := 0; i < 50 && bound() < 2; i++ {
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(time.Second)
	if n := bound(); n != 2 {
		t.Fatalf("placed %d of 3 pods, want 2 (guarantee 1 + borrow 1)", n)
	}
}

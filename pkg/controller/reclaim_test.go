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

package controller

import (
	"context"
	"math"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	fairsharev1alpha1 "github.com/abhiramkasireddi/fairshare-gpu-scheduler/api/v1alpha1"
)

func testQueue(name, guaranteed, borrow string) *fairsharev1alpha1.Queue {
	gpu := v1.ResourceName("nvidia.com/gpu")
	return &fairsharev1alpha1.Queue{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: fairsharev1alpha1.QueueSpec{
			Weight:      1,
			Guaranteed:  v1.ResourceList{gpu: resource.MustParse(guaranteed)},
			BorrowLimit: v1.ResourceList{gpu: resource.MustParse(borrow)},
			Reclaimable: true,
			Preemptible: true,
		},
	}
}

// podsAfterReconcile reconciles one queue on a node with nodeGPUs GPUs and
// returns the pods that are left.
func podsAfterReconcile(t *testing.T, queue, nodeGPUs string, objs ...runtime.Object) map[string]bool {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = fairsharev1alpha1.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)
	_ = policyv1.AddToScheme(scheme)
	a, b := testQueue("tenant-a", "2", "2"), testQueue("tenant-b", "1", "3")
	objs = append(objs, a, b, &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n"},
		Status:     v1.NodeStatus{Allocatable: v1.ResourceList{"nvidia.com/gpu": resource.MustParse(nodeGPUs)}},
	})
	c := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).WithStatusSubresource(a, b).Build()
	r := &QueueReconciler{Client: c, Scheme: scheme}
	if _, err := r.Reconcile(context.TODO(), ctrl.Request{NamespacedName: types.NamespacedName{Name: queue}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var pods v1.PodList
	if err := c.List(context.TODO(), &pods, &client.ListOptions{}); err != nil {
		t.Fatal(err)
	}
	left := map[string]bool{}
	for _, p := range pods.Items {
		left[p.Name] = true
	}
	return left
}

func TestBorrowerDoesNotEvictBorrower(t *testing.T) {
	now := time.Now()
	left := podsAfterReconcile(t, "tenant-b", "4",
		gpuPod("a1", "tenant-a", 1, v1.PodRunning, now), gpuPod("a2", "tenant-a", 1, v1.PodRunning, now),
		gpuPod("a3", "tenant-a", 1, v1.PodRunning, now), gpuPod("b1", "tenant-b", 1, v1.PodRunning, now),
		gpuPod("b2", "tenant-b", 1, v1.PodPending, now))
	if !left["a1"] || !left["a2"] || !left["a3"] {
		t.Fatalf("tenant-b already has its guarantee and must not evict anyone, left %v", left)
	}
}

func TestReclaimUsesFreeGPUsFirst(t *testing.T) {
	now := time.Now()
	pods := []runtime.Object{
		gpuPod("a1", "tenant-a", 1, v1.PodRunning, now.Add(-time.Minute)), gpuPod("a2", "tenant-a", 1, v1.PodRunning, now.Add(-time.Minute)),
		gpuPod("a3", "tenant-a", 1, v1.PodRunning, now), gpuPod("b1", "tenant-b", 1, v1.PodPending, now),
	}
	if left := podsAfterReconcile(t, "tenant-b", "4", pods...); !left["a3"] {
		t.Fatal("one GPU is free, so nothing should be evicted")
	}
	left := podsAfterReconcile(t, "tenant-b", "3", pods...)
	if left["a3"] || !left["a1"] || !left["a2"] {
		t.Fatalf("no GPU is free, so only the borrowed pod a3 should go, left %v", left)
	}
}

func TestAccrualChargesElapsedTimeOnly(t *testing.T) {
	r := &QueueReconciler{}
	t0 := time.Now()
	total := r.hoursSinceLastAccrual("q", t0)
	for _, s := range []int{1, 2, 3, 60} { // extra reconciles inside one minute
		total += r.hoursSinceLastAccrual("q", t0.Add(time.Duration(s)*time.Second))
	}
	if math.Abs(total-1.0/60) > 1e-9 {
		t.Fatalf("charged %v hours for one minute", total)
	}
}

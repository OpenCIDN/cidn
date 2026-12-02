/*
Copyright 2025 The OpenCIDN Authors.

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
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"
)

func TestChunkFromBearerRequeuesARetryableFailedChunk(t *testing.T) {
	bearer := newTestSucceededBearer("b", time.Second, 300)
	chunk := newTestBearerChunk("c", "b", v1alpha1.ChunkPhaseFailed, true)
	client, factory := newTestInformers(t, bearer, chunk)
	c := NewChunkFromBearerController(testHandlerName, client, factory)
	t.Cleanup(c.workqueue.ShutDown)

	c.handler(context.Background(), "b")

	got, err := client.TaskV1alpha1().Chunks().Get(context.Background(), "c", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.ChunkPhasePending || got.Status.HandlerName != "" {
		t.Fatalf("chunk = %s/%q, want Pending with no handler", got.Status.Phase, got.Status.HandlerName)
	}
}

// A chunk the informer still shows as failed may already have been requeued
// and acquired by a runner. Resetting it then would run it twice.
func TestChunkFromBearerDoesNotResetAChunkThatChangedMeanwhile(t *testing.T) {
	bearer := newTestSucceededBearer("b", time.Second, 300)
	stale := newTestBearerChunk("c", "b", v1alpha1.ChunkPhaseFailed, true)
	running := stale.DeepCopy()
	running.Status = v1alpha1.ChunkStatus{Phase: v1alpha1.ChunkPhaseRunning, HandlerName: "runner"}

	client := fake.NewSimpleClientset(bearer, running)
	// The write based on the informer's stale version conflicts; later writes
	// based on a refetched version would go through.
	conflicted := false
	client.PrependReactor("update", "chunks", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" || conflicted {
			return false, nil, nil
		}
		conflicted = true
		return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "task.opencidn.daocloud.io", Resource: "chunks"}, "c", nil)
	})
	factory := externalversions.NewSharedInformerFactory(client, 0)
	informers := factory.Task().V1alpha1()
	if err := informers.Bearers().Informer().GetIndexer().Add(bearer); err != nil {
		t.Fatal(err)
	}
	if err := informers.Chunks().Informer().GetIndexer().Add(stale); err != nil {
		t.Fatal(err)
	}

	c := NewChunkFromBearerController(testHandlerName, client, factory)
	t.Cleanup(c.workqueue.ShutDown)

	c.handler(context.Background(), "b")

	got, err := client.TaskV1alpha1().Chunks().Get(context.Background(), "c", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.ChunkPhaseRunning || got.Status.HandlerName != "runner" {
		t.Fatalf("chunk = %s/%q, want it left Running by runner", got.Status.Phase, got.Status.HandlerName)
	}
}

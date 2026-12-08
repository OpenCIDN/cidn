/*
Copyright 2026 The OpenCIDN Authors.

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
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// A runner that shuts down releases its chunks, then deletes its Runner. An
// assignment written in between is left to a runner that no longer exists.
func TestSchedulerTakesBackAssignmentsOfARunnerThatIsGone(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		withHandler(newTestPendingChunk("orphan", 0, false), "gone", v1alpha1.ChunkPhasePending),
	)
	syncReconcile(c)
	if got := getChunk(t, client, "orphan").Status.HandlerName; got != "gone" {
		t.Fatalf("taken back too early: handler %q", got)
	}
	reconcileAfter(c, assignTimeout+schedulerResync)
	if got := getChunk(t, client, "orphan"); got.Status.HandlerName != "" || got.Status.Phase != v1alpha1.ChunkPhasePending {
		t.Errorf("got handler %q phase %q, want taken back to the queue", got.Status.HandlerName, got.Status.Phase)
	}
}

// overdueChunk returns a pending chunk queued age ago.
func overdueChunk(name string, priority int64, age time.Duration) *v1alpha1.Chunk {
	chunk := newTestPendingChunk(name, priority, false)
	chunk.CreationTimestamp = metav1.NewTime(schedulerTestNow.Add(-age))
	return chunk
}

// In steady state a pass fills the one slot a finished chunk freed. The share
// of the chunks waiting longest holds over passes, not within each.
func TestSchedulerKeepsTheStarvationShareAcrossPasses(t *testing.T) {
	objects := []runtime.Object{newTestRunnerObject("r1", 1, 0, 0)}
	for i := 0; i < 20; i++ {
		objects = append(objects, newTestPendingChunk("high-"+strconv.Itoa(i), 10, false))
		objects = append(objects, overdueChunk("low-"+strconv.Itoa(i), 0, starvationAge+time.Duration(i+1)*time.Minute))
	}
	c, client := newTestScheduler(t, objects...)
	indexer := c.chunkInformer.Informer().GetIndexer()

	var order []string
	for pass := 0; pass < 12; pass++ {
		syncReconcile(c)
		var assigned *v1alpha1.Chunk
		for _, obj := range indexer.List() {
			chunk := obj.(*v1alpha1.Chunk)
			if got := getChunk(t, client, chunk.Name); got.Status.HandlerName == "r1" && chunk.Status.HandlerName == "" {
				assigned = got
			}
		}
		if assigned == nil {
			t.Fatalf("pass %d assigned nothing", pass)
		}
		order = append(order, assigned.Name)
		// The chunk runs and finishes; the cache catches up and the slot is free.
		done := withHandler(assigned.DeepCopy(), "r1", v1alpha1.ChunkPhaseSucceeded)
		done.ResourceVersion = fmt.Sprint(pass + 100)
		if err := indexer.Update(done); err != nil {
			t.Fatal(err)
		}
	}
	low := 0
	for _, name := range order {
		if name[:3] == "low" {
			low++
		}
	}
	if low != 12/starvationShare {
		t.Errorf("order %v: %d of 12 to chunks waiting long, want %d", order, low, 12/starvationShare)
	}
}

// A backlog older than starvationAge is the common case under load: priority
// still orders it, the oldest chunks only take their share.
func TestSchedulerKeepsPriorityWhenEveryChunkWaitedLong(t *testing.T) {
	objects := []runtime.Object{newTestRunnerObject("r1", 4, 0, 0)}
	for i := 0; i < 10; i++ {
		objects = append(objects, overdueChunk("high-"+strconv.Itoa(i), 10, starvationAge+5*time.Minute))
		objects = append(objects, overdueChunk("low-"+strconv.Itoa(i), 0, starvationAge+10*time.Minute))
	}
	c, client := newTestScheduler(t, objects...)
	syncReconcile(c)

	high, low := 0, 0
	for i := 0; i < 10; i++ {
		if getChunk(t, client, "high-"+strconv.Itoa(i)).Status.HandlerName != "" {
			high++
		}
		if getChunk(t, client, "low-"+strconv.Itoa(i)).Status.HandlerName != "" {
			low++
		}
	}
	if high != 3 || low != 1 {
		t.Errorf("assigned %d high and %d low, want 3 and 1", high, low)
	}
}

// A chunk done keeps its handler until it is deleted: the scheduler does not go
// through it with the runner's chunks on every pass.
func TestSchedulerLeavesChunksDoneOutOfTheRunnersChunks(t *testing.T) {
	c, _ := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		withHandler(newTestPendingChunk("done", 0, false), "r1", v1alpha1.ChunkPhaseSucceeded),
		withHandler(newTestPendingChunk("failed", 0, false), "r1", v1alpha1.ChunkPhaseFailed),
		withHandler(newTestPendingChunk("running", 0, false), "r1", v1alpha1.ChunkPhaseRunning),
	)
	chunks, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkByHandlerIndex, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 1 || chunks[0].Name != "running" {
		names := []string{}
		for _, chunk := range chunks {
			names = append(names, chunk.Name)
		}
		t.Errorf("runner's chunks = %v, want only running", names)
	}
}

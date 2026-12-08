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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

func TestChunkSchedulingChangedIgnoresProgress(t *testing.T) {
	running := withHandler(newTestPendingChunk("a", 0, false), "r1", v1alpha1.ChunkPhaseRunning)
	running.Spec.Total = 100
	running.Spec.Sha256PartialPreviousName = "prev"

	progressed := running.DeepCopy()
	progressed.Status.Progress = 50
	progressed.Status.SourceProgress = 60
	progressed.ResourceVersion = "2"
	if chunkSchedulingChanged(running, progressed) {
		t.Error("progress alone starts a pass")
	}

	// Done transferring, waiting for its predecessor: its slot is free.
	waiting := progressed.DeepCopy()
	waiting.Status.Progress = 100
	if !chunkSchedulingChanged(progressed, waiting) {
		t.Error("a chunk freeing its slot starts no pass")
	}

	done := progressed.DeepCopy()
	done.Status.Phase = v1alpha1.ChunkPhaseSucceeded
	if !chunkSchedulingChanged(progressed, done) {
		t.Error("a finished chunk starts no pass")
	}

	handedBack := running.DeepCopy()
	handedBack.Status.HandlerName = ""
	handedBack.Status.Phase = v1alpha1.ChunkPhasePending
	if !chunkSchedulingChanged(running, handedBack) {
		t.Error("a chunk back in the queue starts no pass")
	}
}

func TestRunnerSchedulingChangedIgnoresHeartbeats(t *testing.T) {
	runner := newTestRunnerObject("r1", 2, 0, 0)
	beat := runner.DeepCopy()
	beat.Status.HeartbeatTime = metav1.NewTime(schedulerTestNow.Add(10 * time.Second))
	beat.Status.Throughput.Ingress = 1000
	beat.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "src", Direction: v1alpha1.RunnerHostSource, Throughput: 1000}}
	if runnerSchedulingChanged(runner, beat) {
		t.Error("a heartbeat starts a pass")
	}

	for name, change := range map[string]func(*v1alpha1.Runner){
		"phase":         func(r *v1alpha1.Runner) { r.Status.Phase = v1alpha1.RunnerPhaseDraining },
		"capacity":      func(r *v1alpha1.Runner) { r.Status.Capacity[v1alpha1.RunnerCapacityChunks] = 4 },
		"unschedulable": func(r *v1alpha1.Runner) { r.Spec.Unschedulable = true },
	} {
		changed := runner.DeepCopy()
		change(changed)
		if !runnerSchedulingChanged(runner, changed) {
			t.Errorf("a change of %s starts no pass", name)
		}
	}
}

func TestBearerSchedulingChangedOnToken(t *testing.T) {
	bearer := &v1alpha1.Bearer{Status: v1alpha1.BearerStatus{Phase: v1alpha1.BearerPhaseRunning}}
	same := bearer.DeepCopy()
	same.ResourceVersion = "2"
	if bearerSchedulingChanged(bearer, same) {
		t.Error("an unchanged bearer starts a pass")
	}
	issued := bearer.DeepCopy()
	issued.Status.TokenInfo = &v1alpha1.BearerTokenInfo{Token: "token"}
	if !bearerSchedulingChanged(bearer, issued) {
		t.Error("a token issued starts no pass")
	}
}

// part returns a chunk continuing the sha256 of prev, queued age ago.
func part(name, prev string, age time.Duration) *v1alpha1.Chunk {
	chunk := newTestPendingChunk(name, 0, false)
	chunk.Spec.Sha256PartialPreviousName = prev
	chunk.CreationTimestamp = metav1.NewTime(schedulerTestNow.Add(-age))
	return chunk
}

// A blob's parts are assigned in one pass, not one pass after another, even
// when the queue holds a part before the one it continues.
func TestSchedulerAssignsAChainOfPartsInOnePass(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 3, 0, 0),
		part("p3", "p2", 3*time.Minute),
		part("p2", "p1", 2*time.Minute),
		part("p1", "-", time.Minute),
	)
	syncReconcile(c)
	for _, name := range []string{"p1", "p2", "p3"} {
		if got := getChunk(t, client, name).Status.HandlerName; got != "r1" {
			t.Errorf("%s: handler %q, want assigned in the same pass", name, got)
		}
	}
}

func TestSchedulerAssignsAPartWhosePredecessorIsAssigned(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 2, 0, 0),
		withHandler(part("p1", "-", time.Minute), "r1", v1alpha1.ChunkPhasePending),
		part("p2", "p1", time.Minute),
	)
	syncReconcile(c)
	if got := getChunk(t, client, "p2").Status.HandlerName; got != "r1" {
		t.Errorf("handler %q, want assigned next to its assigned predecessor", got)
	}
}

func TestSchedulerHoldsAPartWhosePredecessorWaits(t *testing.T) {
	bearer := &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "pending"},
		Status:     v1alpha1.BearerStatus{Phase: v1alpha1.BearerPhaseRunning},
	}
	p1 := part("p1", "-", time.Minute)
	p1.Spec.BearerName = "pending"
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 2, 0, 0),
		bearer,
		p1,
		part("p2", "p1", time.Minute),
	)
	syncReconcile(c)
	for _, name := range []string{"p1", "p2"} {
		if got := getChunk(t, client, name).Status.HandlerName; got != "" {
			t.Errorf("%s: assigned to %q while the first part waits for its bearer", name, got)
		}
	}
}

// A slow apiserver does not hold the pass up, and the next pass does not fill
// the slot of an assignment still being written.
func TestSchedulerDoesNotWaitForAssignmentWrites(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestPendingChunk("a", 1, false),
		newTestPendingChunk("b", 0, false),
	)
	release := make(chan struct{})
	client.PrependReactor("update", "chunks", func(action clienttesting.Action) (bool, runtime.Object, error) {
		<-release
		return false, nil, nil
	})

	passed := make(chan struct{})
	go func() {
		c.reconcile(context.Background())
		c.reconcile(context.Background())
		close(passed)
	}()
	select {
	case <-passed:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("the pass waited for the assignment write")
	}
	close(release)
	c.writes.Wait()

	if got := getChunk(t, client, "a").Status.HandlerName; got != "r1" {
		t.Errorf("a: handler %q, want r1", got)
	}
	if got := getChunk(t, client, "b").Status.HandlerName; got != "" {
		t.Errorf("b: assigned to %q while the runner's one slot was being written", got)
	}
}

// An assignment whose write failed frees its slot for the next pass.
func TestSchedulerForgetsAFailedAssignment(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestPendingChunk("a", 0, false),
	)
	fail := true
	client.PrependReactor("update", "chunks", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if fail {
			return true, nil, apierrors.NewInternalError(errors.New("down"))
		}
		return false, nil, nil
	})
	syncReconcile(c)
	if len(c.assumed) != 0 {
		t.Fatalf("assumed = %v after the write failed", c.assumed)
	}
	fail = false
	syncReconcile(c)
	if got := getChunk(t, client, "a").Status.HandlerName; got != "r1" {
		t.Errorf("handler %q, want assigned on the next pass", got)
	}
}

// Chunks no runner can take, as those of a host throttling every runner, do not
// keep the chunks behind them from their slots.
func TestSchedulerSkipsBlockedChunksToTheOnesThatFit(t *testing.T) {
	objects := []runtime.Object{newTestRunnerObject("r1", 1, 0, 0)}
	for i := 0; i < 50; i++ {
		objects = append(objects, withSource(newTestPendingChunk("blocked-"+string(rune('a'+i%26))+string(rune('a'+i/26)), 10, false), "http://limited.example/blob"))
	}
	objects = append(objects, withSource(newTestPendingChunk("free", 0, false), "http://open.example/blob"))
	c, client := newTestScheduler(t, objects...)
	c.stats.throttle(hostKey{runner: "r1", host: "limited.example"}, schedulerTestNow.Add(time.Minute), schedulerTestNow)
	syncReconcile(c)
	if got := getChunk(t, client, "free").Status.HandlerName; got != "r1" {
		t.Errorf("handler %q, want the chunk behind the blocked ones assigned", got)
	}
}

// Chunks of a lower priority waiting longer than starvationAge take one in
// starvationShare assignments, however many chunks of higher priority wait.
func TestSchedulerDoesNotStarveLowerPriorities(t *testing.T) {
	for _, tc := range []struct {
		slots    int64
		wantLow  int
		wantHigh int
	}{
		{slots: 4, wantLow: 1, wantHigh: 3},
		{slots: 8, wantLow: 2, wantHigh: 6},
	} {
		objects := []runtime.Object{newTestRunnerObject("r1", tc.slots, 0, 0)}
		for i := 0; i < 10; i++ {
			objects = append(objects, newTestPendingChunk(fmt.Sprintf("high-%d", i), 10, false))
		}
		for i := 0; i < 3; i++ {
			low := newTestPendingChunk(fmt.Sprintf("low-%d", i), 0, false)
			low.CreationTimestamp = metav1.NewTime(schedulerTestNow.Add(-starvationAge - time.Duration(i+1)*time.Minute))
			objects = append(objects, low)
		}
		// Waiting long, but not past starvationAge: still behind the higher priority.
		recent := newTestPendingChunk("low-recent", 0, false)
		recent.CreationTimestamp = metav1.NewTime(schedulerTestNow.Add(-starvationAge + time.Minute))
		objects = append(objects, recent)
		c, client := newTestScheduler(t, objects...)
		syncReconcile(c)

		var low, high int
		for _, obj := range objects {
			chunk, ok := obj.(*v1alpha1.Chunk)
			if !ok || getChunk(t, client, chunk.Name).Status.HandlerName == "" {
				continue
			}
			if chunk.Spec.Priority == 0 {
				low++
				if chunk.Name == "low-recent" {
					t.Errorf("%d slots: a chunk not waiting past starvationAge went before higher priorities", tc.slots)
				}
			} else {
				high++
			}
		}
		if low != tc.wantLow || high != tc.wantHigh {
			t.Errorf("%d slots: assigned %d low and %d high, want %d and %d", tc.slots, low, high, tc.wantLow, tc.wantHigh)
		}
		// The ones waiting longest go first.
		if got := getChunk(t, client, "low-2").Status.HandlerName; got != "r1" {
			t.Errorf("%d slots: the chunk waiting longest not assigned", tc.slots)
		}
	}
}

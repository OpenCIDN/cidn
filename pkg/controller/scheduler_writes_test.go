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
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// An assignment still being written past assumeTTL keeps its slot and its chunk:
// were they freed, the next pass would assign them again while the write may
// still land.
func TestSchedulerKeepsCountingAnAssignmentStillBeingWritten(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestPendingChunk("a", 1, false),
		newTestPendingChunk("b", 0, false),
	)
	release := make(chan struct{})
	var writes atomic.Int32
	client.PrependReactor("update", "chunks", func(action clienttesting.Action) (bool, runtime.Object, error) {
		writes.Add(1)
		<-release
		return false, nil, nil
	})
	ctx := context.Background()
	c.reconcile(ctx)
	waitFor(t, "the assignment write", func() bool { return writes.Load() == 1 })
	c.assumedMu.Lock()
	first := c.assumed["a"]
	c.assumedMu.Unlock()
	later := schedulerTestNow.Add(assumeTTL + schedulerResync)
	c.now = func() time.Time { return later }
	// The fake client holds its lock while the write blocks: no probe.
	c.lastContact = later
	c.reconcile(ctx)
	c.tasks.drain(ctx)
	c.assumedMu.Lock()
	kept := c.assumed["a"] == first && len(c.assumed) == 1
	c.assumedMu.Unlock()
	close(release)
	c.writes.Wait()
	if !kept {
		t.Error("the assignment in flight was dropped or made again")
	}
	if got := getChunk(t, client, "b").Status.HandlerName; got != "" {
		t.Errorf("b: assigned to %q into the slot of a write in flight", got)
	}
}

// A failed write drops its own assumption, not a later one for the same chunk.
func TestUnassumeDropsOnlyItsOwnAssignment(t *testing.T) {
	c, _ := newTestScheduler(t)
	first := &assumedAssignment{runner: "r1"}
	second := &assumedAssignment{runner: "r2"}
	c.assume("a", first)
	c.assume("a", second)
	c.unassume("a", first)
	if c.assumed["a"] != second {
		t.Errorf("assumed = %v, want the later assignment kept", c.assumed["a"])
	}
}

// The queue keeps the tasks a context that ended would only fail, for Shutdown.
func TestTaskQueueKeepsTasksPastItsContext(t *testing.T) {
	q := newTaskQueue()
	ran := 0
	q.add("t", func(ctx context.Context) {
		if ctx.Err() == nil {
			ran++
		}
	})
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	q.drain(ended)
	q.drain(context.Background())
	if ran != 1 {
		t.Errorf("task ran %d times with a live context, want 1", ran)
	}
}

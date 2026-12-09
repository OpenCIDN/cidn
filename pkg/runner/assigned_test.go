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

package runner

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

// newTestAssignedRunner returns a runner whose assigned informer holds the chunks.
func newTestAssignedRunner(t *testing.T, concurrency int, chunks ...*v1alpha1.Chunk) (*ChunkRunner, *fake.Clientset) {
	t.Helper()
	runner, client := newTestRunner(t, concurrency, chunks, nil)
	for _, chunk := range chunks {
		if err := runner.assignedInformer.Informer().GetIndexer().Add(chunk); err != nil {
			t.Fatal(err)
		}
	}
	return runner, client
}

func newAssignedChunk(name string, phase v1alpha1.ChunkPhase) *v1alpha1.Chunk {
	chunk := newTestChunk(name, 0, 0)
	chunk.Status.HandlerName = "runner-test"
	chunk.Status.Phase = phase
	return chunk
}

func TestHandleAssignedStartsAssignedChunksWithinSlots(t *testing.T) {
	chunks := []*v1alpha1.Chunk{
		newAssignedChunk("a", v1alpha1.ChunkPhasePending),
		newAssignedChunk("b", v1alpha1.ChunkPhasePending),
		newAssignedChunk("running", v1alpha1.ChunkPhaseRunning),
	}
	runner, client := newTestAssignedRunner(t, 1, chunks...)

	release := make(chan struct{})
	var mut sync.Mutex
	var started []string
	cb := func(chunk *v1alpha1.Chunk) <-chan struct{} {
		mut.Lock()
		started = append(started, chunk.Name)
		mut.Unlock()
		<-release
		return nil
	}
	if got := runner.handleAssigned(context.Background(), cb); got != 1 {
		t.Fatalf("started %d chunks, want 1 for the one slot", got)
	}
	// The chunk already started is not started again while it runs.
	if got := runner.handleAssigned(context.Background(), cb); got != 0 {
		t.Fatalf("started %d more chunks with no slot free", got)
	}
	close(release)

	running := 0
	for _, name := range []string{"a", "b"} {
		chunk, err := client.TaskV1alpha1().Chunks().Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if chunk.Status.Phase == v1alpha1.ChunkPhaseRunning {
			running++
		}
		if chunk.Status.HandlerName != "runner-test" {
			t.Errorf("%s: handler %q, want the assignment kept", name, chunk.Status.HandlerName)
		}
	}
	if running != 1 {
		t.Errorf("%d chunks running, want 1", running)
	}
}

func TestReleaseOrphansReturnsChunksFromBeforeARestart(t *testing.T) {
	runner, client := newTestAssignedRunner(t, 1,
		newAssignedChunk("orphan", v1alpha1.ChunkPhaseRunning),
		newAssignedChunk("unknown", v1alpha1.ChunkPhaseUnknown),
		newAssignedChunk("active", v1alpha1.ChunkPhaseRunning),
		newAssignedChunk("assigned", v1alpha1.ChunkPhasePending),
	)
	runner.markActive("active")
	runner.releaseOrphans(context.Background())

	want := map[string]string{"orphan": "", "unknown": "", "active": "runner-test", "assigned": "runner-test"}
	for name, handler := range want {
		chunk, err := client.TaskV1alpha1().Chunks().Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if chunk.Status.HandlerName != handler {
			t.Errorf("%s: handler %q, want %q", name, chunk.Status.HandlerName, handler)
		}
	}
}

func TestHandleAssignedKeepsLightChunksOutOfDataSlots(t *testing.T) {
	light := newAssignedChunk("light", v1alpha1.ChunkPhasePending)
	data := newAssignedChunk("data", v1alpha1.ChunkPhasePending)
	data.Spec.Destination = []v1alpha1.ChunkHTTP{{Request: v1alpha1.ChunkHTTPRequest{Method: "PUT", URL: "http://dest/data"}}}
	runner, _ := newTestRunnerWithLight(t, 1, 1, []*v1alpha1.Chunk{light, data}, nil)
	// Every data slot is taken by a long transfer.
	runner.concurrencySem <- struct{}{}
	callback, names := heldCallbacks(t)

	if got := runner.handleAssigned(context.Background(), callback); got != 1 {
		t.Fatalf("started %d chunks, want only the one without a destination", got)
	}
	if name := <-names; name != "light" {
		t.Errorf("started %s, want light", name)
	}
}

func TestHandleAssignedSlotReleaseSignalsWorker(t *testing.T) {
	runner, _ := newTestAssignedRunner(t, 1, newAssignedChunk("a", v1alpha1.ChunkPhasePending))
	done := make(chan struct{})
	if got := runner.handleAssigned(context.Background(), func(*v1alpha1.Chunk) <-chan struct{} { close(done); return nil }); got != 1 {
		t.Fatalf("started %d chunks, want 1", got)
	}
	<-done
	deadline := time.Now().Add(2 * time.Second)
	for len(runner.concurrencySem) != 0 || len(runner.signal) != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("slot release did not wake the worker: slots=%d signals=%d", len(runner.concurrencySem), len(runner.signal))
		}
		time.Sleep(time.Millisecond)
	}
}

// A chunk waiting for its predecessor gives its slot back while it still runs.
// Handed back and assigned to this runner again meanwhile, it must not start twice.
func TestHandleAssignedKeepsAChunkActiveUntilItIsDone(t *testing.T) {
	runner, _ := newTestAssignedRunner(t, 1, newAssignedChunk("a", v1alpha1.ChunkPhasePending))
	done := make(chan struct{})
	var starts atomic.Int32
	cb := func(*v1alpha1.Chunk) <-chan struct{} {
		starts.Add(1)
		return done
	}
	if got := runner.handleAssigned(context.Background(), cb); got != 1 {
		t.Fatalf("started %d chunks, want 1", got)
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitFor("the slot to free", func() bool { return len(runner.concurrencySem) == 0 })

	// The cache still shows the chunk assigned and pending, as after a reassignment.
	if got := runner.handleAssigned(context.Background(), cb); got != 0 {
		t.Fatalf("started the chunk again while it still runs")
	}
	if !runner.isActive("a") {
		t.Fatal("chunk no longer active before it is done")
	}

	close(done)
	waitFor("the chunk to end", func() bool { return !runner.isActive("a") })
	if got := runner.handleAssigned(context.Background(), cb); got != 1 {
		t.Fatalf("started %d chunks, want the chunk started again once it is done", got)
	}
	waitFor("the second start", func() bool { return starts.Load() == 2 })
}

func TestRunnerWarnsOnceWhenNeverAssignedAChunk(t *testing.T) {
	start := time.Now()
	idle, _ := newTestAssignedRunner(t, 1)
	idle.idleSince = start
	if idle.warnIfNeverAssigned(start.Add(idleWarnAfter / 2)) {
		t.Error("warned too early")
	}
	if !idle.warnIfNeverAssigned(start.Add(2 * idleWarnAfter)) {
		t.Error("did not warn after getting no chunk")
	}
	if idle.warnIfNeverAssigned(start.Add(3 * idleWarnAfter)) {
		t.Error("warned twice")
	}

	busy, _ := newTestAssignedRunner(t, 1, newAssignedChunk("a", v1alpha1.ChunkPhasePending))
	busy.idleSince = start
	if busy.warnIfNeverAssigned(start.Add(2 * idleWarnAfter)) {
		t.Error("warned though a chunk was assigned")
	}
	// Later quiet times are ordinary.
	if err := busy.assignedInformer.Informer().GetIndexer().Delete(newAssignedChunk("a", v1alpha1.ChunkPhasePending)); err != nil {
		t.Fatal(err)
	}
	if busy.warnIfNeverAssigned(start.Add(4 * idleWarnAfter)) {
		t.Error("warned after having been assigned a chunk")
	}
}

func TestHandleAssignedHandsBackAChunkWithoutASlot(t *testing.T) {
	runner, client := newTestAssignedRunner(t, 1, newAssignedChunk("extra", v1alpha1.ChunkPhasePending))
	runner.concurrencySem <- struct{}{}
	noop := func(*v1alpha1.Chunk) <-chan struct{} { return nil }

	runner.handleAssigned(context.Background(), noop)
	if got := getTestChunk(t, client, "extra"); got.Status.HandlerName != "runner-test" {
		t.Fatalf("handed back at once: handler %q; a short wait should ride out a lagging count", got.Status.HandlerName)
	}

	runner.waitingMut.Lock()
	runner.waiting["extra"] = time.Now().Add(-2 * rejectAssignedAfter)
	runner.waitingMut.Unlock()
	runner.handleAssigned(context.Background(), noop)
	if got := getTestChunk(t, client, "extra"); got.Status.HandlerName != "" || got.Status.Phase != v1alpha1.ChunkPhasePending {
		t.Errorf("got handler %q phase %q, want handed back to the queue", got.Status.HandlerName, got.Status.Phase)
	}
}

func getTestChunk(t *testing.T, client *fake.Clientset, name string) *v1alpha1.Chunk {
	t.Helper()
	chunk, err := client.TaskV1alpha1().Chunks().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return chunk
}

func TestRegistryReportsCapacityAndHeartbeat(t *testing.T) {
	client := fake.NewSimpleClientset()
	g := newRegistry("runner-test", client, time.Second, 3, 8)

	g.beat(context.Background())
	got, err := client.TaskV1alpha1().Runners().Get(context.Background(), "runner-test", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("runner not registered: %v", err)
	}
	want := map[string]int64{v1alpha1.RunnerCapacityChunks: 3, v1alpha1.RunnerCapacityLightChunks: 8}
	if !reflect.DeepEqual(got.Status.Capacity, want) || got.Status.Phase != v1alpha1.RunnerPhaseReady || got.Status.HeartbeatTime.IsZero() {
		t.Errorf("got status %+v, want capacity %v, Ready and a heartbeat", got.Status, want)
	}

	// An administrator cordons the runner; the next heartbeat keeps it.
	got.Spec.Unschedulable = true
	if _, err := client.TaskV1alpha1().Runners().Update(context.Background(), got, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	g.current = nil
	g.beat(context.Background())
	got, err = client.TaskV1alpha1().Runners().Get(context.Background(), "runner-test", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Spec.Unschedulable {
		t.Error("heartbeat undid the cordon")
	}
}

// A Runner without a heartbeat would look like one that stopped reporting.
func TestRegistryCreatesTheRunnerWithItsStatus(t *testing.T) {
	client := fake.NewSimpleClientset()
	g := newRegistry("runner-test", client, time.Second, 3, 0)
	g.beat(context.Background())

	var created *v1alpha1.Runner
	for _, action := range client.Actions() {
		if create, ok := action.(clienttesting.CreateAction); ok {
			created, _ = create.GetObject().(*v1alpha1.Runner)
		}
	}
	if created == nil {
		t.Fatal("runner not created")
	}
	if created.Status.HeartbeatTime.IsZero() || created.Status.Phase != v1alpha1.RunnerPhaseReady ||
		created.Status.Capacity[v1alpha1.RunnerCapacityChunks] != 3 {
		t.Errorf("created with status %+v, want a heartbeat, Ready and its capacity", created.Status)
	}
	if g.current == nil {
		t.Error("created runner not kept for the next heartbeat")
	}
}

func TestRegistryHeartbeatBringsAnUnknownRunnerBack(t *testing.T) {
	client := fake.NewSimpleClientset()
	g := newRegistry("runner-test", client, time.Second, 1, 0)
	g.beat(context.Background())

	// The controller marked the runner Unknown while it was cut off.
	got, err := client.TaskV1alpha1().Runners().Get(context.Background(), "runner-test", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got.Status.Phase = v1alpha1.RunnerPhaseUnknown
	got.Status.Conditions = []v1alpha1.Condition{
		{Type: v1alpha1.RunnerConditionNotResponding, Message: "silent"},
		{Type: "Other", Message: "kept"},
	}
	if _, err := client.TaskV1alpha1().Runners().UpdateStatus(context.Background(), got, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	g.current = nil
	g.beat(context.Background())
	got, err = client.TaskV1alpha1().Runners().Get(context.Background(), "runner-test", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.RunnerPhaseReady {
		t.Errorf("phase = %q, want Ready", got.Status.Phase)
	}
	if len(got.Status.Conditions) != 1 || got.Status.Conditions[0].Type != "Other" {
		t.Errorf("conditions = %v, want only Other", got.Status.Conditions)
	}
}

func TestRegistryLeavesLightChunksSharedWithoutLightConcurrency(t *testing.T) {
	g := newRegistry("runner-test", fake.NewSimpleClientset(), time.Second, 2, 0)
	if _, ok := g.capacity[v1alpha1.RunnerCapacityLightChunks]; ok || g.capacity[v1alpha1.RunnerCapacityChunks] != 2 {
		t.Errorf("got capacity %v, want only chunks=2", g.capacity)
	}
}

func TestRegistryToleratesAMissingRunnerResource(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("*", "runners", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errNoRunners
	})
	g := newRegistry("runner-test", client, time.Second, 1, 0)
	g.beat(context.Background())
	if g.current != nil {
		t.Error("registered against an apiserver without the Runner resource")
	}
}

var errNoRunners = apierrors.NewNotFound(v1alpha1.Resource("runners"), "runner-test")

func TestStopLostStopsAChunkTakenFromTheRunner(t *testing.T) {
	kept := newAssignedChunk("kept", v1alpha1.ChunkPhaseRunning)
	runner, _ := newTestAssignedRunner(t, 2, kept)

	ctxs := map[string]context.Context{}
	for _, name := range []string{"kept", "taken"} {
		ctx, cancel := context.WithCancel(context.Background())
		runner.setCancel(name, cancel)
		ctxs[name] = ctx
	}
	// "taken" left the informer: its handler changed. "kept" is assigned to this
	// runner again by the time its delete event is handled.
	runner.stopLost("taken")
	runner.stopLost("kept")
	runner.stopLost("never-started")
	if ctxs["taken"].Err() == nil {
		t.Error("chunk taken from the runner goes on")
	}
	if ctxs["kept"].Err() != nil {
		t.Error("chunk assigned to the runner again was stopped")
	}
}

func TestSetCancelIsForgottenWhenCleared(t *testing.T) {
	runner, _ := newTestAssignedRunner(t, 1)
	_, cancel := context.WithCancel(context.Background())
	clear := runner.setCancel("c", cancel)
	clear()
	runner.activeMut.Lock()
	defer runner.activeMut.Unlock()
	if len(runner.cancels) != 0 {
		t.Errorf("cancels = %v, want none", runner.cancels)
	}
}

// A runner stopping at the end of --duration releases its chunks while the
// context it started with is still live: a chunk assigned after that must not start.
func TestReleaseStopsStartingChunks(t *testing.T) {
	runner, client := newTestAssignedRunner(t, 1)
	if err := runner.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := runner.Release(context.Background()); err != nil {
		t.Fatal(err)
	}

	late := newAssignedChunk("late", v1alpha1.ChunkPhasePending)
	if _, err := client.TaskV1alpha1().Chunks().Create(context.Background(), late, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	runner.enqueueChunk()
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if got := getTestChunk(t, client, "late"); got.Status.Phase != v1alpha1.ChunkPhasePending {
			t.Fatalf("chunk assigned after the release went %s", got.Status.Phase)
		}
	}
}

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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

var schedulerTestNow = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func newTestRunnerObject(name string, chunks, light int64, heartbeatAge time.Duration) *v1alpha1.Runner {
	capacity := map[string]int64{v1alpha1.RunnerCapacityChunks: chunks}
	if light > 0 {
		capacity[v1alpha1.RunnerCapacityLightChunks] = light
	}
	return &v1alpha1.Runner{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: v1alpha1.RunnerStatus{
			Phase:         v1alpha1.RunnerPhaseReady,
			Capacity:      capacity,
			HeartbeatTime: metav1.NewTime(schedulerTestNow.Add(-heartbeatAge)),
		},
	}
}

func newTestPendingChunk(name string, priority int64, light bool) *v1alpha1.Chunk {
	chunk := &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(schedulerTestNow.Add(-time.Minute))},
		Spec:       v1alpha1.ChunkSpec{Priority: priority},
		Status:     v1alpha1.ChunkStatus{Phase: v1alpha1.ChunkPhasePending},
	}
	if !light {
		chunk.Spec.Destination = []v1alpha1.ChunkHTTP{{Request: v1alpha1.ChunkHTTPRequest{Method: "PUT", URL: "http://dst/" + name}}}
	}
	return chunk
}

func withHandler(chunk *v1alpha1.Chunk, handler string, phase v1alpha1.ChunkPhase) *v1alpha1.Chunk {
	chunk.Status.HandlerName = handler
	chunk.Status.Phase = phase
	return chunk
}

func newTestScheduler(t *testing.T, objects ...runtime.Object) (*ChunkSchedulerController, *fake.Clientset) {
	t.Helper()
	client, factory := newTestInformers(t, objects...)
	c := NewChunkSchedulerController(testHandlerName, client, factory)
	c.now = func() time.Time { return schedulerTestNow }
	return c, client
}

// reconcileAfter runs a scheduling pass with the scheduler's clock d past schedulerTestNow.
func reconcileAfter(c *ChunkSchedulerController, d time.Duration) {
	c.now = func() time.Time { return schedulerTestNow.Add(d) }
	c.reconcile(context.Background())
}

func getRunner(t *testing.T, client *fake.Clientset, name string) *v1alpha1.Runner {
	t.Helper()
	runner, err := client.TaskV1alpha1().Runners().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestSchedulerAssignsByPriorityWithinFreeSlots(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 2, 0, 0),
		withHandler(newTestPendingChunk("busy", 0, false), "r1", v1alpha1.ChunkPhaseRunning),
		newTestPendingChunk("high", 10, false),
		newTestPendingChunk("mid", 5, false),
		newTestPendingChunk("low", 1, false),
	)
	c.reconcile(context.Background())

	if got := getChunk(t, client, "high"); got.Status.HandlerName != "r1" || got.Status.Phase != v1alpha1.ChunkPhasePending {
		t.Errorf("high: got handler %q phase %q, want assigned to r1 and Pending", got.Status.HandlerName, got.Status.Phase)
	}
	for _, name := range []string{"mid", "low"} {
		if got := getChunk(t, client, name); got.Status.HandlerName != "" {
			t.Errorf("%s: assigned to %q beyond the runner's free slots", name, got.Status.HandlerName)
		}
	}
}

func TestSchedulerKeepsLightAndHeavySlotsApart(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 1, 0),
		newTestPendingChunk("heavy-1", 10, false),
		newTestPendingChunk("heavy-2", 9, false),
		newTestPendingChunk("light-1", 1, true),
		newTestPendingChunk("light-2", 0, true),
	)
	c.reconcile(context.Background())

	want := map[string]string{"heavy-1": "r1", "heavy-2": "", "light-1": "r1", "light-2": ""}
	for name, handler := range want {
		if got := getChunk(t, client, name).Status.HandlerName; got != handler {
			t.Errorf("%s: got handler %q, want %q", name, got, handler)
		}
	}
}

func TestSchedulerDoesNotCountChunksWaitingForTheirPredecessor(t *testing.T) {
	waiting := withHandler(newTestPendingChunk("waiting", 0, false), "r1", v1alpha1.ChunkPhaseRunning)
	waiting.Spec.Sha256PartialPreviousName = "previous"
	waiting.Spec.Total = 10
	waiting.Status.Progress = 10
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		withHandler(newTestPendingChunk("previous", 0, false), "other", v1alpha1.ChunkPhaseRunning),
		waiting,
		newTestPendingChunk("next", 0, false),
	)
	c.reconcile(context.Background())

	if got := getChunk(t, client, "next").Status.HandlerName; got != "r1" {
		t.Errorf("got handler %q, want the slot of the waiting chunk used", got)
	}
}

func TestSchedulerSpreadsChunksOverRunners(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestRunnerObject("r2", 1, 0, 0),
		newTestPendingChunk("a", 3, false),
		newTestPendingChunk("b", 2, false),
		newTestPendingChunk("c", 1, false),
	)
	c.reconcile(context.Background())

	assigned := map[string]int{}
	for _, name := range []string{"a", "b", "c"} {
		assigned[getChunk(t, client, name).Status.HandlerName]++
	}
	if assigned["r1"] != 1 || assigned["r2"] != 1 || assigned[""] != 1 {
		t.Errorf("got assignments %v, want one each to r1 and r2", assigned)
	}
	if got := getChunk(t, client, "c").Status.HandlerName; got != "" {
		t.Errorf("the lowest priority chunk went to %q, want it left in the queue", got)
	}
}

func TestSchedulerLeavesRunnersWithoutCapacity(t *testing.T) {
	runner := newTestRunnerObject("r1", 0, 0, 0)
	runner.Status.Capacity = nil
	c, client := newTestScheduler(t, runner, newTestPendingChunk("a", 0, false))
	c.reconcile(context.Background())

	if got := getChunk(t, client, "a").Status.HandlerName; got != "" {
		t.Errorf("assigned to %q, a runner that reported no capacity", got)
	}
}

func TestSchedulerSkipsUnschedulableAndDrainingRunners(t *testing.T) {
	cordoned := newTestRunnerObject("cordoned", 1, 0, 0)
	cordoned.Spec.Unschedulable = true
	draining := newTestRunnerObject("draining", 1, 0, 0)
	draining.Status.Phase = v1alpha1.RunnerPhaseDraining
	c, client := newTestScheduler(t, cordoned, draining, newTestPendingChunk("a", 0, false))
	c.reconcile(context.Background())

	if got := getChunk(t, client, "a").Status.HandlerName; got != "" {
		t.Errorf("assigned to %q", got)
	}
}

func TestSchedulerReleasesChunksOfARunnerThatStoppedReporting(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("dead", 2, 0, 0),
		withHandler(newTestPendingChunk("running", 0, false), "dead", v1alpha1.ChunkPhaseRunning),
		withHandler(newTestPendingChunk("assigned", 0, false), "dead", v1alpha1.ChunkPhasePending),
		withHandler(newTestPendingChunk("done", 0, false), "dead", v1alpha1.ChunkPhaseSucceeded),
	)
	c.reconcile(context.Background())
	if got := getChunk(t, client, "running").Status.HandlerName; got != "dead" {
		t.Fatalf("released too early: handler %q", got)
	}
	// The heartbeat has not changed for longer than the timeout.
	reconcileAfter(c, time.Minute)

	for _, name := range []string{"running", "assigned"} {
		got := getChunk(t, client, name)
		if got.Status.HandlerName != "" || got.Status.Phase != v1alpha1.ChunkPhasePending {
			t.Errorf("%s: got handler %q phase %q, want released", name, got.Status.HandlerName, got.Status.Phase)
		}
	}
	if got := getChunk(t, client, "done"); got.Status.HandlerName != "dead" || got.Status.Phase != v1alpha1.ChunkPhaseSucceeded {
		t.Errorf("done: got handler %q phase %q, want untouched", got.Status.HandlerName, got.Status.Phase)
	}
	// Still within runnerGCAfter: the Runner object stays, marked Unknown.
	runner := getRunner(t, client, "dead")
	if runner.Status.Phase != v1alpha1.RunnerPhaseUnknown {
		t.Errorf("phase = %q, want Unknown", runner.Status.Phase)
	}
	if len(runner.Status.Conditions) != 1 || runner.Status.Conditions[0].Type != v1alpha1.RunnerConditionNotResponding {
		t.Errorf("conditions = %v, want NotResponding", runner.Status.Conditions)
	}
}

func TestSchedulerLeavesAliveRunnersReady(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("alive", 1, 0, 10*time.Second),
	)
	c.reconcile(context.Background())
	// Each heartbeat the scheduler sees gives the runner another timeout.
	for i := 1; i <= 6; i++ {
		elapsed := time.Duration(i) * 30 * time.Second
		runner := getRunner(t, client, "alive")
		runner.Status.HeartbeatTime = metav1.NewTime(schedulerTestNow.Add(elapsed))
		if err := c.runnerInformer.Informer().GetIndexer().Update(runner); err != nil {
			t.Fatal(err)
		}
		reconcileAfter(c, elapsed)
	}
	if got := getRunner(t, client, "alive").Status.Phase; got != v1alpha1.RunnerPhaseReady {
		t.Errorf("phase = %q, want Ready", got)
	}
}

// The heartbeat time is the runner's clock; the scheduler must not compare it with its own.
func TestSchedulerToleratesRunnerClockSkew(t *testing.T) {
	for _, skew := range []time.Duration{-time.Hour, time.Hour} {
		c, client := newTestScheduler(t,
			newTestRunnerObject("skewed", 2, 0, skew),
			withHandler(newTestPendingChunk("running", 0, false), "skewed", v1alpha1.ChunkPhaseRunning),
			newTestPendingChunk("pending", 0, false),
		)
		c.reconcile(context.Background())
		if got := getRunner(t, client, "skewed").Status.Phase; got != v1alpha1.RunnerPhaseReady {
			t.Errorf("skew %s: phase = %q, want Ready", skew, got)
		}
		if got := getChunk(t, client, "running").Status.HandlerName; got != "skewed" {
			t.Errorf("skew %s: running chunk released", skew)
		}
		if got := getChunk(t, client, "pending").Status.HandlerName; got != "skewed" {
			t.Errorf("skew %s: pending chunk assigned to %q, want skewed", skew, got)
		}

		// A skewed runner that stops reporting is still noticed.
		reconcileAfter(c, time.Minute)
		if got := getRunner(t, client, "skewed").Status.Phase; got != v1alpha1.RunnerPhaseUnknown {
			t.Errorf("skew %s: phase = %q after a minute of silence, want Unknown", skew, got)
		}
	}
}

// A Runner created without a status has no heartbeat time yet.
func TestSchedulerKeepsARunnerBeforeItsFirstHeartbeat(t *testing.T) {
	c, client := newTestScheduler(t,
		&v1alpha1.Runner{ObjectMeta: metav1.ObjectMeta{Name: "fresh"}},
	)
	c.reconcile(context.Background())
	reconcileAfter(c, 30*time.Second)
	if got := getRunner(t, client, "fresh").Status.Phase; got == v1alpha1.RunnerPhaseUnknown {
		t.Errorf("phase = %q before the timeout", got)
	}
}

func TestSchedulerDoesNotAssignToUnknownRunners(t *testing.T) {
	unknown := newTestRunnerObject("back", 1, 0, 0)
	unknown.Status.Phase = v1alpha1.RunnerPhaseUnknown
	c, client := newTestScheduler(t, unknown, newTestPendingChunk("c", 0, false))
	c.reconcile(context.Background())
	if got := getChunk(t, client, "c"); got.Status.HandlerName != "" {
		t.Errorf("chunk assigned to %q, want none until the runner reports Ready", got.Status.HandlerName)
	}
}

func TestSchedulerDeletesRunnersGoneForTwoHours(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("gone", 1, 0, 0),
	)
	c.reconcile(context.Background())
	reconcileAfter(c, time.Hour)
	getRunner(t, client, "gone")

	reconcileAfter(c, 3*time.Hour)
	if _, err := client.TaskV1alpha1().Runners().Get(context.Background(), "gone", metav1.GetOptions{}); err == nil {
		t.Error("runner offline for 3h was not deleted")
	}
}

func TestSchedulerTakesBackAssignmentsNotStarted(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		withHandler(newTestPendingChunk("stuck", 0, false), "r1", v1alpha1.ChunkPhasePending),
	)
	c.reconcile(context.Background())
	if got := getChunk(t, client, "stuck").Status.HandlerName; got != "r1" {
		t.Fatalf("taken back too early: handler %q", got)
	}

	c.assignedAt["stuck"] = assignment{runner: "r1", since: schedulerTestNow.Add(-2 * assignTimeout)}
	c.reconcile(context.Background())
	if got := getChunk(t, client, "stuck"); got.Status.HandlerName != "" || got.Status.Phase != v1alpha1.ChunkPhasePending {
		t.Errorf("got handler %q phase %q, want taken back", got.Status.HandlerName, got.Status.Phase)
	}
}

func TestSchedulerWaitsForBearerToken(t *testing.T) {
	noToken := &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "pending"},
		Status:     v1alpha1.BearerStatus{Phase: v1alpha1.BearerPhaseRunning},
	}
	expired := &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "expired"},
		Status: v1alpha1.BearerStatus{
			Phase:       v1alpha1.BearerPhaseSucceeded,
			HandlerName: "someone",
			TokenInfo: &v1alpha1.BearerTokenInfo{
				Token:     "token",
				ExpiresIn: 60,
				IssuedAt:  metav1.NewTime(schedulerTestNow.Add(-time.Hour)),
			},
		},
	}
	a := newTestPendingChunk("a", 0, false)
	a.Spec.BearerName = "pending"
	b := newTestPendingChunk("b", 0, false)
	b.Spec.BearerName = "expired"
	c, client := newTestScheduler(t, newTestRunnerObject("r1", 2, 0, 0), noToken, expired, a, b)
	c.reconcile(context.Background())

	for _, name := range []string{"a", "b"} {
		if got := getChunk(t, client, name).Status.HandlerName; got != "" {
			t.Errorf("%s: assigned to %q before its bearer is ready", name, got)
		}
	}
	got, err := client.TaskV1alpha1().Bearers().Get(context.Background(), "expired", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.BearerPhasePending || got.Status.HandlerName != "" {
		t.Errorf("expired bearer: got phase %q handler %q, want reset to Pending", got.Status.Phase, got.Status.HandlerName)
	}
}

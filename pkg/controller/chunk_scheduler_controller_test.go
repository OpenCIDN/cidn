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
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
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

// syncReconcile runs a scheduling pass and waits for the writes it started.
func syncReconcile(c *ChunkSchedulerController) {
	ctx := context.Background()
	c.reconcile(ctx)
	c.writes.Wait()
	c.tasks.drain(ctx)
}

// reconcileAfter runs the scheduler until its clock is d past schedulerTestNow,
// with a pass every schedulerResync as when no event comes, and a last one at d.
func reconcileAfter(c *ChunkSchedulerController, d time.Duration) {
	end := schedulerTestNow.Add(d)
	for at := c.now().Add(schedulerResync); at.Before(end); at = at.Add(schedulerResync) {
		c.now = func() time.Time { return at }
		syncReconcile(c)
	}
	c.now = func() time.Time { return end }
	syncReconcile(c)
}

// reconcileAt runs one scheduling pass with the scheduler's clock d past
// schedulerTestNow, as after the scheduler did not run in between.
func reconcileAt(c *ChunkSchedulerController, d time.Duration) {
	c.now = func() time.Time { return schedulerTestNow.Add(d) }
	syncReconcile(c)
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
	syncReconcile(c)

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
	syncReconcile(c)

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
	syncReconcile(c)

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
	syncReconcile(c)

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
	syncReconcile(c)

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
	syncReconcile(c)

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
	syncReconcile(c)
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
	// Still within schedule.RunnerGCAfter: the Runner object stays, marked Unknown.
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
	syncReconcile(c)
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
		syncReconcile(c)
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
	syncReconcile(c)
	reconcileAfter(c, 30*time.Second)
	if got := getRunner(t, client, "fresh").Status.Phase; got == v1alpha1.RunnerPhaseUnknown {
		t.Errorf("phase = %q before the timeout", got)
	}
}

func TestSchedulerDoesNotAssignToUnknownRunners(t *testing.T) {
	unknown := newTestRunnerObject("back", 1, 0, 0)
	unknown.Status.Phase = v1alpha1.RunnerPhaseUnknown
	c, client := newTestScheduler(t, unknown, newTestPendingChunk("c", 0, false))
	syncReconcile(c)
	if got := getChunk(t, client, "c"); got.Status.HandlerName != "" {
		t.Errorf("chunk assigned to %q, want none until the runner reports Ready", got.Status.HandlerName)
	}
}

func TestSchedulerDeletesRunnersGoneForTwoHours(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("gone", 1, 0, 0),
	)
	syncReconcile(c)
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
	syncReconcile(c)
	if got := getChunk(t, client, "stuck").Status.HandlerName; got != "r1" {
		t.Fatalf("taken back too early: handler %q", got)
	}

	c.assignedAt["stuck"] = assignment{runner: "r1", since: schedulerTestNow.Add(-2 * assignTimeout)}
	syncReconcile(c)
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
	syncReconcile(c)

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

// While the apiserver is down no heartbeat gets through, and the scheduler's cache
// stands still: every runner looks silent, though none may be.
func TestSchedulerKeepsRunnersAfterAnApiserverOutage(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("alive", 2, 0, 0),
		withHandler(newTestPendingChunk("running", 0, false), "alive", v1alpha1.ChunkPhaseRunning),
	)
	syncReconcile(c)

	down := true
	client.PrependReactor("list", "runners", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if down {
			return true, nil, errors.New("connection refused")
		}
		return false, nil, nil
	})
	reconcileAfter(c, 2*time.Minute)
	down = false

	// The apiserver is back, the runner's next heartbeat is not there yet.
	reconcileAfter(c, 2*time.Minute+schedulerResync)
	if got := getChunk(t, client, "running").Status.HandlerName; got != "alive" {
		t.Fatalf("chunk released after the outage: handler %q", got)
	}
	if got := getRunner(t, client, "alive").Status.Phase; got != v1alpha1.RunnerPhaseReady {
		t.Fatalf("phase = %q after the outage, want Ready", got)
	}

	// A runner that stays silent for a timeout after the outage is gone.
	reconcileAfter(c, 3*time.Minute+schedulerResync)
	if got := getChunk(t, client, "running").Status.HandlerName; got != "" {
		t.Errorf("chunk of a runner silent since the outage not released: handler %q", got)
	}
	if got := getRunner(t, client, "alive").Status.Phase; got != v1alpha1.RunnerPhaseUnknown {
		t.Errorf("phase = %q, want Unknown", got)
	}
}

// A scheduler that did not run for a while, as a paused process, knows nothing of
// the runners in between.
func TestSchedulerKeepsRunnersAfterNotRunning(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("alive", 2, 0, 0),
		withHandler(newTestPendingChunk("running", 0, false), "alive", v1alpha1.ChunkPhaseRunning),
	)
	syncReconcile(c)
	reconcileAt(c, 5*time.Minute)
	if got := getChunk(t, client, "running").Status.HandlerName; got != "alive" {
		t.Errorf("chunk released: handler %q", got)
	}
	if got := getRunner(t, client, "alive").Status.Phase; got != v1alpha1.RunnerPhaseReady {
		t.Errorf("phase = %q, want Ready", got)
	}
}

// The scheduler's cache follows its writes with a delay, and passes can come faster.
func TestSchedulerDoesNotFillASlotTwiceBeforeItsCacheCatchesUp(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestPendingChunk("a", 0, false),
		newTestPendingChunk("b", 0, false),
		newTestPendingChunk("c", 0, false),
	)
	assignedTo := func() (names []string) {
		for _, name := range []string{"a", "b", "c"} {
			if getChunk(t, client, name).Status.HandlerName == "r1" {
				names = append(names, name)
			}
		}
		return names
	}
	// The test's cache never shows what the scheduler wrote.
	for i := 0; i < 5; i++ {
		syncReconcile(c)
	}
	first := assignedTo()
	if len(first) != 1 {
		t.Fatalf("assigned %v to a runner with one slot", first)
	}

	// The cache catches up: the chunk runs, and the slot stays taken.
	started := withHandler(getChunk(t, client, first[0]), "r1", v1alpha1.ChunkPhaseRunning)
	started.ResourceVersion = "2"
	if err := c.chunkInformer.Informer().GetIndexer().Update(started); err != nil {
		t.Fatal(err)
	}
	syncReconcile(c)
	if got := assignedTo(); len(got) != 1 {
		t.Fatalf("assigned %v while the runner's one slot is taken", got)
	}
	if len(c.assumed) != 0 {
		t.Errorf("assumed = %v, want none once the cache shows the assignment", c.assumed)
	}

	// The chunk is done: the slot is free for another one.
	done := withHandler(started.DeepCopy(), "r1", v1alpha1.ChunkPhaseSucceeded)
	if err := c.chunkInformer.Informer().GetIndexer().Update(done); err != nil {
		t.Fatal(err)
	}
	syncReconcile(c)
	if got := assignedTo(); len(got) != 2 {
		t.Errorf("assigned %v, want a second chunk in the freed slot", got)
	}
}

// A write the cache never shows, as one overtaken by a hand-back, is not counted forever.
func TestSchedulerForgetsAnAssumedAssignmentAfterAWhile(t *testing.T) {
	c, _ := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestPendingChunk("a", 0, false),
	)
	syncReconcile(c)
	if len(c.assumed) != 1 {
		t.Fatalf("assumed = %v, want the assignment", c.assumed)
	}
	reconcileAfter(c, assumeTTL-time.Second)
	if len(c.assumed) != 1 {
		t.Fatalf("assumed = %v before the TTL", c.assumed)
	}
	c.forgetAssumed(schedulerTestNow.Add(assumeTTL + time.Second))
	if len(c.assumed) != 0 {
		t.Errorf("assumed = %v after the TTL", c.assumed)
	}
}

// A reported throttle is in the runner's clock, which may be ahead.
func TestSchedulerBoundsAReportedThrottle(t *testing.T) {
	runner := newTestRunnerObject("r1", 1, 0, 0)
	until := metav1.NewTime(schedulerTestNow.Add(24 * time.Hour))
	runner.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "src", Direction: v1alpha1.RunnerHostSource, ThrottledUntil: &until}}
	c, _ := newTestScheduler(t, runner)
	syncReconcile(c)

	hosts := []string{"src"}
	if !c.stats.throttled("r1", hosts, schedulerTestNow.Add(schedule.ThrottleMax-time.Second)) {
		t.Error("runner not kept off the host it reports throttled")
	}
	if c.stats.throttled("r1", hosts, schedulerTestNow.Add(schedule.ThrottleMax+time.Second)) {
		t.Error("runner kept off the host for longer than ThrottleMax")
	}
}

// After a rollback an older runner may start under the name of a runner that was
// killed and left its Runner object. It claims chunks itself and reports nothing.
func TestSchedulerLeavesChunksClaimedUnderAnUnknownRunnersName(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 2, 0, 0),
		withHandler(newTestPendingChunk("held", 0, false), "r1", v1alpha1.ChunkPhaseRunning),
	)
	syncReconcile(c)
	reconcileAfter(c, time.Minute)
	if got := getChunk(t, client, "held").Status.HandlerName; got != "" {
		t.Fatalf("chunk of the silent runner not released: handler %q", got)
	}
	unknown := getRunner(t, client, "r1")
	if unknown.Status.Phase != v1alpha1.RunnerPhaseUnknown {
		t.Fatalf("phase = %q, want Unknown", unknown.Status.Phase)
	}

	// The cache catches up, and a runner claims chunks under the same name.
	indexer := c.chunkInformer.Informer().GetIndexer()
	if err := c.runnerInformer.Informer().GetIndexer().Update(unknown); err != nil {
		t.Fatal(err)
	}
	if err := indexer.Update(getChunk(t, client, "held")); err != nil {
		t.Fatal(err)
	}
	claimed := withHandler(newTestPendingChunk("claimed", 0, false), "r1", v1alpha1.ChunkPhaseRunning)
	assigned := withHandler(newTestPendingChunk("assigned", 0, false), "r1", v1alpha1.ChunkPhasePending)
	for _, chunk := range []*v1alpha1.Chunk{claimed, assigned} {
		if _, err := client.TaskV1alpha1().Chunks().Create(context.Background(), chunk, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := indexer.Add(chunk); err != nil {
			t.Fatal(err)
		}
	}
	reconcileAfter(c, 2*time.Minute)
	if got := getChunk(t, client, "claimed"); got.Status.HandlerName != "r1" || got.Status.Phase != v1alpha1.ChunkPhaseRunning {
		t.Errorf("chunk claimed under the name: handler %q phase %q, want left alone", got.Status.HandlerName, got.Status.Phase)
	}
	// Only the scheduler leaves a chunk assigned and not started.
	if got := getChunk(t, client, "assigned").Status.HandlerName; got != "" {
		t.Errorf("chunk assigned to the unknown runner not released: handler %q", got)
	}
}

// A runner is not marked Unknown before its chunks are released.
func TestSchedulerRetriesReleasingBeforeMarkingUnknown(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 2, 0, 0),
		withHandler(newTestPendingChunk("held", 0, false), "r1", v1alpha1.ChunkPhaseRunning),
	)
	syncReconcile(c)
	conflict := true
	client.PrependReactor("update", "chunks", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if conflict {
			return true, nil, apierrors.NewConflict(v1alpha1.Resource("chunks"), "held", errors.New("changed"))
		}
		return false, nil, nil
	})
	reconcileAfter(c, time.Minute)
	if got := getRunner(t, client, "r1").Status.Phase; got == v1alpha1.RunnerPhaseUnknown {
		t.Fatal("runner marked Unknown with a chunk still held")
	}
	conflict = false
	reconcileAfter(c, time.Minute+schedulerResync)
	if got := getChunk(t, client, "held").Status.HandlerName; got != "" {
		t.Errorf("chunk not released: handler %q", got)
	}
	if got := getRunner(t, client, "r1").Status.Phase; got != v1alpha1.RunnerPhaseUnknown {
		t.Errorf("phase = %q, want Unknown", got)
	}
}

// A controller manager rolled back to a version without a scheduler leaves nobody
// to take back a chunk assigned to a runner that is gone.
func TestSchedulerHandsBackAssignmentsNotStartedWhenItStops(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 4, 0, 0),
		withHandler(newTestPendingChunk("assigned", 0, false), "r1", v1alpha1.ChunkPhasePending),
		withHandler(newTestPendingChunk("running", 0, false), "r1", v1alpha1.ChunkPhaseRunning),
		// Claimed by a runner that reports no Runner: not the scheduler's.
		withHandler(newTestPendingChunk("other", 0, false), "old", v1alpha1.ChunkPhaseRunning),
		newTestPendingChunk("queued", 0, false),
	)
	// The cache does not show this assignment yet.
	syncReconcile(c)
	if got := getChunk(t, client, "queued").Status.HandlerName; got != "r1" {
		t.Fatalf("queued chunk assigned to %q, want r1", got)
	}

	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"assigned", "queued"} {
		if got := getChunk(t, client, name); got.Status.HandlerName != "" || got.Status.Phase != v1alpha1.ChunkPhasePending {
			t.Errorf("%s: handler %q phase %q, want handed back", name, got.Status.HandlerName, got.Status.Phase)
		}
	}
	if got := getChunk(t, client, "running"); got.Status.HandlerName != "r1" || got.Status.Phase != v1alpha1.ChunkPhaseRunning {
		t.Errorf("running: handler %q phase %q, want left to its runner", got.Status.HandlerName, got.Status.Phase)
	}
	if got := getChunk(t, client, "other").Status.HandlerName; got != "old" {
		t.Errorf("other: handler %q, want left alone", got)
	}
}

// The cache may show a runner silent that is not, as when the watch of the runners
// is stuck: the scheduler reads the runner before releasing its chunks, and a
// runner it finds reporting itself counts as heard from.
func TestSchedulerLeavesARunnerItsCacheShowsSilentButIsNot(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("alive", 2, 0, 0),
		withHandler(newTestPendingChunk("running", 0, false), "alive", v1alpha1.ChunkPhaseRunning),
	)
	syncReconcile(c)
	// The runner reports itself; the cache does not show it.
	runner := getRunner(t, client, "alive")
	runner.Status.HeartbeatTime = metav1.NewTime(schedulerTestNow.Add(50 * time.Second))
	if _, err := client.TaskV1alpha1().Runners().UpdateStatus(context.Background(), runner, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	gets := func() int {
		n := 0
		for _, a := range client.Actions() {
			if a.GetVerb() == "get" && a.GetResource().Resource == "runners" {
				n++
			}
		}
		return n
	}

	reconcileAfter(c, time.Minute)
	if got := getChunk(t, client, "running").Status.HandlerName; got != "alive" {
		t.Errorf("chunk released from a runner that reports itself: handler %q", got)
	}
	if got := getRunner(t, client, "alive").Status.Phase; got != v1alpha1.RunnerPhaseReady {
		t.Errorf("phase = %q, want Ready", got)
	}
	if got := gets(); got != 1+2 {
		// The two getRunner calls of the test included.
		t.Fatalf("runner read %d times, want once", got-2)
	}
	// Heard from at the last pass: not read again before another timeout.
	reconcileAfter(c, time.Minute+10*time.Second)
	reconcileAfter(c, time.Minute+20*time.Second)
	if got := gets(); got != 3 {
		t.Errorf("runner read %d times in the timeout after it was heard from, want none", got-3)
	}
}

// The time the scheduler saw a runner starts again when the controller manager
// restarts; a runner already Unknown is also timed by its own heartbeat.
func TestSchedulerDeletesAnUnknownRunnerGoneForTwoHoursAfterARestart(t *testing.T) {
	gone := newTestRunnerObject("gone", 1, 0, 3*time.Hour)
	gone.Status.Phase = v1alpha1.RunnerPhaseUnknown
	c, client := newTestScheduler(t, gone)
	syncReconcile(c)
	reconcileAfter(c, time.Minute)
	if _, err := client.TaskV1alpha1().Runners().Get(context.Background(), "gone", metav1.GetOptions{}); err == nil {
		t.Error("runner Unknown with a heartbeat 3h old was not deleted")
	}
}

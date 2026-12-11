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
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

// An event that finds the scheduler idle starts a pass at once; events that keep
// coming share one pass an interval, a longer one when passes take longer.
func TestPassDelay(t *testing.T) {
	for _, tc := range []struct {
		name         string
		sinceLast    time.Duration
		lastDuration time.Duration
		want         time.Duration
	}{
		{name: "idle for long", sinceLast: time.Second, lastDuration: time.Millisecond, want: 0},
		{name: "idle for the interval", sinceLast: schedulerMinInterval, lastDuration: time.Millisecond, want: 0},
		{name: "right after a pass", sinceLast: 0, lastDuration: time.Millisecond, want: schedulerMinInterval},
		{name: "soon after a pass", sinceLast: schedulerMinInterval / 5, lastDuration: time.Millisecond, want: schedulerMinInterval * 4 / 5},
		{name: "right after a long pass", sinceLast: 0, lastDuration: 4 * schedulerMinInterval, want: 4 * schedulerMinInterval},
		{name: "a while after a long pass", sinceLast: 3 * schedulerMinInterval, lastDuration: 4 * schedulerMinInterval, want: schedulerMinInterval},
		{name: "long after a long pass", sinceLast: 5 * schedulerMinInterval, lastDuration: 4 * schedulerMinInterval, want: 0},
	} {
		if got := passDelay(tc.sinceLast, tc.lastDuration); got != tc.want {
			t.Errorf("%s: passDelay(%v, %v) = %v, want %v", tc.name, tc.sinceLast, tc.lastDuration, got, tc.want)
		}
	}
}

// A write that failed changed nothing, so no event asks for the pass that tries
// the chunk again: the scheduler asks for it itself, instead of leaving the chunk
// and its slot until the next resync.
func TestSchedulerPassesAgainAfterAFailedAssignment(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "error", err: apierrors.NewInternalError(errors.New("down"))},
		{name: "conflict", err: apierrors.NewConflict(v1alpha1.Resource("chunks"), "a", errors.New("changed"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previous := assignRetryDelay
			assignRetryDelay = 10 * time.Millisecond
			t.Cleanup(func() { assignRetryDelay = previous })

			c, client := newTestScheduler(t,
				newTestRunnerObject("r1", 1, 0, 0),
				newTestPendingChunk("a", 0, false),
			)
			client.PrependReactor("update", "chunks", func(action clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.err
			})
			syncReconcile(c)
			select {
			case <-c.signal:
			case <-time.After(5 * time.Second):
				t.Fatal("no pass asked for after the assignment failed")
			}
		})
	}
}

func TestSchedulerDoesNotPassAgainAfterAnAssignment(t *testing.T) {
	previous := assignRetryDelay
	assignRetryDelay = 10 * time.Millisecond
	t.Cleanup(func() { assignRetryDelay = previous })

	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestPendingChunk("a", 0, false),
	)
	syncReconcile(c)
	if got := getChunk(t, client, "a").Status.HandlerName; got != "r1" {
		t.Fatalf("handler %q, want assigned", got)
	}
	select {
	case <-c.signal:
		t.Error("a pass asked for after an assignment that was written")
	case <-time.After(100 * time.Millisecond):
	}
}

// The scheduler tells what keeps the chunks it leaves in the queue while slots
// are free, and does not count the ones that only find no slot.
func TestSchedulerTellsWhatKeepsChunksFromFreeSlots(t *testing.T) {
	noToken := &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "pending"},
		Status:     v1alpha1.BearerStatus{Phase: v1alpha1.BearerPhaseRunning},
	}
	first := part("first", "-", 3*time.Minute)
	first.Spec.BearerName = "pending"
	second := part("second", "first", 2*time.Minute)
	third := part("third", "second", time.Minute)

	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 8, 0, 0),
		noToken,
		first, second, third,
		withSource(newTestPendingChunk("limited-1", 0, false), "http://limited.example/blob"),
		withSource(newTestPendingChunk("limited-2", 0, false), "http://limited.example/blob"),
		// A chain assigned in one pass leaves nothing behind.
		part("p2", "p1", 2*time.Minute),
		part("p1", "-", time.Minute),
		withSource(newTestPendingChunk("free", 0, false), "http://open.example/blob"),
	)
	c.stats.throttle(hostKey{runner: "r1", host: "limited.example"}, schedulerTestNow.Add(time.Minute), schedulerTestNow)
	syncReconcile(c)

	for _, name := range []string{"p1", "p2", "free"} {
		if got := getChunk(t, client, name).Status.HandlerName; got != "r1" {
			t.Errorf("%s: handler %q, want assigned", name, got)
		}
	}
	want := leftPending{bearer: 1, predecessor: 2, throttled: 2, hosts: []string{"limited.example dst"}}
	if got := c.left; got.bearer != want.bearer || got.predecessor != want.predecessor || got.throttled != want.throttled ||
		got.limited != want.limited || !slices.Equal(got.hosts, want.hosts) {
		t.Errorf("left %+v, want %+v", got, want)
	}
	if c.leftLoggedAt != schedulerTestNow {
		t.Errorf("said so at %v, want at the pass", c.leftLoggedAt)
	}

	// Said again only after a while.
	reconcileAt(c, leftLogInterval/2)
	if c.leftLoggedAt != schedulerTestNow {
		t.Errorf("said so again at %v, within the interval", c.leftLoggedAt)
	}
	reconcileAt(c, leftLogInterval)
	if want := schedulerTestNow.Add(leftLogInterval); c.leftLoggedAt != want {
		t.Errorf("said so at %v, want again at %v", c.leftLoggedAt, want)
	}
}

func TestSchedulerLeavesNothingToTellOfAQueueLongerThanTheSlots(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 1, 0, 0),
		newTestPendingChunk("a", 1, false),
		newTestPendingChunk("b", 0, false),
		newTestPendingChunk("c", 0, false),
	)
	syncReconcile(c)
	if got := getChunk(t, client, "a").Status.HandlerName; got != "r1" {
		t.Fatalf("handler %q, want assigned", got)
	}
	if c.left.any() {
		t.Errorf("left %+v, want nothing: the chunks only wait for a slot", c.left)
	}
	// The next pass finds the runner full.
	syncReconcile(c)
	if c.left.any() || !c.leftLoggedAt.IsZero() {
		t.Errorf("left %+v, said at %v, want nothing", c.left, c.leftLoggedAt)
	}
}

// Chunks kept by something else while the slots fill up anyway are not told of:
// with every slot taken, nothing more could run.
func TestSchedulerTellsNothingOnceTheSlotsAreFull(t *testing.T) {
	noToken := &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "pending"},
		Status:     v1alpha1.BearerStatus{Phase: v1alpha1.BearerPhaseRunning},
	}
	first := part("first", "-", 3*time.Minute)
	first.Spec.BearerName = "pending"
	first.Spec.Priority = 10
	second := part("second", "first", 2*time.Minute)
	second.Spec.Priority = 10
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 2, 0, 0),
		noToken,
		first, second,
		newTestPendingChunk("a", 0, false),
		newTestPendingChunk("b", 0, false),
	)
	syncReconcile(c)
	for _, name := range []string{"a", "b"} {
		if got := getChunk(t, client, name).Status.HandlerName; got != "r1" {
			t.Fatalf("%s: handler %q, want assigned", name, got)
		}
	}
	if c.left.any() {
		t.Errorf("left %+v, want nothing: no slot is free", c.left)
	}
}

// Free slots of a runner at its bandwidth take no transfer: the scheduler says
// so while transfers wait, and not once none does.
func TestSchedulerTellsOfRunnersAtTheirBandwidth(t *testing.T) {
	busy := newTestRunnerObject("busy", 4, 0, 0)
	busy.Status.Capacity[v1alpha1.RunnerCapacityBandwidth] = 1000
	busy.Status.Throughput.Ingress = 950
	c, client := newTestScheduler(t, busy, newTestPendingChunk("data", 0, false))
	syncReconcile(c)
	if got := getChunk(t, client, "data").Status.HandlerName; got != "" {
		t.Fatalf("data assigned to %q, want it kept off a runner at its bandwidth", got)
	}
	if c.left.limited != 1 {
		t.Errorf("left %+v, want one runner at its bandwidth", c.left)
	}

	empty, _ := newTestScheduler(t, busy)
	syncReconcile(empty)
	if empty.left.any() {
		t.Errorf("left %+v with nothing queued, want nothing", empty.left)
	}
}

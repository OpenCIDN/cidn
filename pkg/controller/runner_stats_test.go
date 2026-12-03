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
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func withSource(chunk *v1alpha1.Chunk, url string) *v1alpha1.Chunk {
	chunk.Spec.Source.Request.URL = url
	return chunk
}

func progressed(chunk *v1alpha1.Chunk, sourceProgress int64) *v1alpha1.Chunk {
	chunk = chunk.DeepCopy()
	chunk.Status.SourceProgress = sourceProgress
	return chunk
}

func TestRunnerStatsMeasuresSpeedPerHost(t *testing.T) {
	now := schedulerTestNow
	s := newRunnerStats(now)
	a := withHandler(withSource(newTestPendingChunk("a", 0, false), "https://registry.example/a"), "r1", v1alpha1.ChunkPhaseRunning)
	b := withHandler(withSource(newTestPendingChunk("b", 0, false), "https://registry.example/b"), "r1", v1alpha1.ChunkPhaseRunning)
	c := withHandler(withSource(newTestPendingChunk("c", 0, false), "https://other.example/c"), "r1", v1alpha1.ChunkPhaseRunning)

	s.observe(a, progressed(a, 3000), now)
	s.observe(b, progressed(b, 2000), now)
	s.observe(c, progressed(c, 500), now)
	// A chunk changing hands carries no bytes of the new runner.
	s.observe(withHandler(c.DeepCopy(), "r2", v1alpha1.ChunkPhaseRunning), progressed(c, 9000), now)

	now = now.Add(5 * time.Second)
	s.tick(now, map[hostKey]int{{"r1", "registry.example"}: 2, {"r1", "other.example"}: 1})

	if got := s.ingress("r1"); got != 1100 {
		t.Errorf("ingress = %v, want 1100", got)
	}
	if got, ok := s.perChunk("r1", "registry.example", now); !ok || got != 500 {
		t.Errorf("per chunk = %v %v, want 500", got, ok)
	}
	if _, ok := s.perChunk("r2", "registry.example", now); ok {
		t.Error("r2 measured without bytes")
	}
	// Measurements fade out and are forgotten.
	later := now.Add(estimateTTL + time.Minute)
	if _, ok := s.perChunk("r1", "registry.example", later); ok {
		t.Error("stale estimate still trusted")
	}
}

func TestRunnerStatsThrottlesOn429(t *testing.T) {
	now := schedulerTestNow
	s := newRunnerStats(now)
	running := withHandler(withSource(newTestPendingChunk("a", 0, false), "https://registry.example/a"), "r1", v1alpha1.ChunkPhaseRunning)
	failed := running.DeepCopy()
	failed.Status.Phase = v1alpha1.ChunkPhaseFailed
	failed.Status.SourceResponse = &v1alpha1.ChunkHTTPResponse{StatusCode: 429, Headers: map[string]string{"retry-after": "120"}}
	s.observe(running, failed, now)

	hosts := []string{"registry.example"}
	if !s.throttled("r1", hosts, now.Add(time.Minute)) {
		t.Error("runner not throttled after a 429")
	}
	if s.throttled("r2", hosts, now.Add(time.Minute)) {
		t.Error("another runner throttled")
	}
	if s.throttled("r1", hosts, now.Add(3*time.Minute)) {
		t.Error("throttle outlived Retry-After")
	}

	// An older runner leaves the 429 only in the failure condition.
	s3 := newRunnerStats(now)
	legacy := running.DeepCopy()
	legacy.Status.Phase = v1alpha1.ChunkPhaseFailed
	legacy.Status.Conditions = []v1alpha1.Condition{{Type: "SourceRequestNetworkError", Message: utils.RateLimitedMessage}}
	s3.observe(running, legacy, now)
	if !s3.throttled("r1", hosts, now.Add(30*time.Second)) {
		t.Error("runner not throttled after a 429 seen in the condition")
	}

	// A chunk handed back with its old 429 and assigned again is not a new 429.
	s2 := newRunnerStats(now)
	pending := failed.DeepCopy()
	pending.Status.Phase = v1alpha1.ChunkPhasePending
	s2.observe(pending, withHandler(pending.DeepCopy(), "r1", v1alpha1.ChunkPhaseRunning), now)
	if s2.throttled("r1", hosts, now) {
		t.Error("stale 429 throttled the runner")
	}
}

func TestSchedulerKeepsThrottledRunnersOffTheHost(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("limited", 4, 0, 0),
		newTestRunnerObject("free", 1, 0, 0),
		withSource(newTestPendingChunk("hub-1", 2, false), "https://hub.example/1"),
		withSource(newTestPendingChunk("hub-2", 1, false), "https://hub.example/2"),
		withSource(newTestPendingChunk("other", 0, false), "https://other.example/1"),
	)
	c.stats.throttleLocked(hostKey{runner: "limited", host: "hub.example"}, schedulerTestNow.Add(time.Minute), schedulerTestNow)
	c.reconcile(context.Background())

	if got := getChunk(t, client, "hub-1").Status.HandlerName; got != "free" {
		t.Errorf("hub-1 assigned to %q, want free", got)
	}
	if got := getChunk(t, client, "hub-2").Status.HandlerName; got != "" {
		t.Errorf("hub-2 assigned to %q, want it to wait for a runner not throttled", got)
	}
	if got := getChunk(t, client, "other").Status.HandlerName; got != "limited" {
		t.Errorf("other assigned to %q, want limited", got)
	}
}

func TestSchedulerStopsTransfersToARunnerAtItsBandwidth(t *testing.T) {
	busy := newTestRunnerObject("busy", 4, 4, 0)
	busy.Status.Capacity[v1alpha1.RunnerCapacityBandwidth] = 1000
	busy.Status.Throughput.Ingress = 950
	c, client := newTestScheduler(t,
		busy,
		newTestPendingChunk("data", 1, false),
		newTestPendingChunk("probe", 0, true),
	)
	c.reconcile(context.Background())

	if got := getChunk(t, client, "data").Status.HandlerName; got != "" {
		t.Errorf("data assigned to %q, want it kept off a runner at its bandwidth", got)
	}
	if got := getChunk(t, client, "probe").Status.HandlerName; got != "busy" {
		t.Errorf("probe assigned to %q, want busy: light chunks need no bandwidth", got)
	}
}

func TestSchedulerHonorsThrottlesTheRunnerReports(t *testing.T) {
	until := metav1.NewTime(schedulerTestNow.Add(time.Minute))
	limited := newTestRunnerObject("limited", 4, 0, 0)
	limited.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "hub.example", Direction: v1alpha1.RunnerHostSource, ThrottledUntil: &until}}
	c, client := newTestScheduler(t,
		limited,
		withSource(newTestPendingChunk("hub", 0, false), "https://hub.example/1"),
	)
	c.reconcile(context.Background())
	if got := getChunk(t, client, "hub").Status.HandlerName; got != "" {
		t.Errorf("hub assigned to %q, want it kept off the throttled runner", got)
	}
}

// measure records that one chunk of the runner got speed from the host.
func measure(c *ChunkSchedulerController, runner, host string, speed float64) {
	c.stats.mu.Lock()
	defer c.stats.mu.Unlock()
	st := c.stats.stat(hostKey{runner: runner, host: host})
	st.perChunk = speed
	st.perChunkAt = schedulerTestNow
}

func TestSchedulerGivesTransfersToTheRunnerFastestWithTheirHost(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("slow", 4, 0, 0),
		newTestRunnerObject("fast", 2, 0, 0),
		withSource(newTestPendingChunk("hub", 0, false), "https://hub.example/1"),
	)
	measure(c, "slow", "hub.example", 100)
	measure(c, "fast", "hub.example", 1000)
	c.reconcile(context.Background())
	if got := getChunk(t, client, "hub").Status.HandlerName; got != "fast" {
		t.Errorf("hub assigned to %q, want fast", got)
	}
}

func TestSchedulerPrefersTheSpeedTheRunnerReports(t *testing.T) {
	reporting := newTestRunnerObject("reporting", 2, 0, 0)
	reporting.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "hub.example", Direction: v1alpha1.RunnerHostSource, Throughput: 4000, Running: 2}}
	c, client := newTestScheduler(t,
		reporting,
		newTestRunnerObject("other", 4, 0, 0),
		withSource(newTestPendingChunk("hub", 0, false), "https://hub.example/1"),
	)
	measure(c, "reporting", "hub.example", 10) // outdated measurement from chunk progress
	measure(c, "other", "hub.example", 1000)
	c.reconcile(context.Background())
	if got := getChunk(t, client, "hub").Status.HandlerName; got != "reporting" {
		t.Errorf("hub assigned to %q, want reporting: 2000/s per chunk beats 1000/s", got)
	}
}

func TestSchedulerSpreadsTheChunksOfAHostOverRunners(t *testing.T) {
	objects := []runtime.Object{
		newTestRunnerObject("big", 8, 0, 0),
		newTestRunnerObject("small", 2, 0, 0),
	}
	for i := 0; i < 4; i++ {
		objects = append(objects, withSource(newTestPendingChunk(fmt.Sprintf("hub-%d", i), 0, false), "https://hub.example/"+strconv.Itoa(i)))
	}
	c, client := newTestScheduler(t, objects...)
	c.reconcile(context.Background())

	counts := map[string]int{}
	for i := 0; i < 4; i++ {
		counts[getChunk(t, client, fmt.Sprintf("hub-%d", i)).Status.HandlerName]++
	}
	if counts["big"] != 2 || counts["small"] != 2 {
		t.Errorf("assignments = %v, want the host's chunks split 2/2", counts)
	}
}

func TestSchedulerTriesRunnersNotMeasuredWithTheHost(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("known", 4, 0, 0),
		newTestRunnerObject("new", 4, 0, 0),
		withHandler(withSource(newTestPendingChunk("held", 0, false), "https://hub.example/0"), "known", v1alpha1.ChunkPhaseRunning),
		withSource(newTestPendingChunk("hub", 0, false), "https://hub.example/1"),
	)
	measure(c, "known", "hub.example", 1000)
	c.reconcile(context.Background())
	if got := getChunk(t, client, "hub").Status.HandlerName; got != "new" {
		t.Errorf("hub assigned to %q, want new: expected as fast as the average, and idle with the host", got)
	}
}

func TestSchedulerStopsFillingARunnerOnceItsBandwidthIsTaken(t *testing.T) {
	runner := newTestRunnerObject("capped", 4, 0, 0)
	runner.Status.Capacity[v1alpha1.RunnerCapacityBandwidth] = 1000
	objects := []runtime.Object{runner}
	for i := 0; i < 3; i++ {
		objects = append(objects, withSource(newTestPendingChunk(fmt.Sprintf("hub-%d", i), 0, false), "https://hub.example/"+strconv.Itoa(i)))
	}
	c, client := newTestScheduler(t, objects...)
	measure(c, "capped", "hub.example", 600)
	c.reconcile(context.Background())

	assigned := 0
	for i := 0; i < 3; i++ {
		if getChunk(t, client, fmt.Sprintf("hub-%d", i)).Status.HandlerName != "" {
			assigned++
		}
	}
	if assigned != 2 {
		t.Errorf("assigned %d chunks, want 2: the second one already fills the 1000/s bandwidth", assigned)
	}
}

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
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func withSource(chunk *v1alpha1.Chunk, url string) *v1alpha1.Chunk {
	chunk.Spec.Source.Request.URL = url
	return chunk
}

func TestRunnerStatsKeepsWhatRunnersReport(t *testing.T) {
	now := schedulerTestNow
	s := newRunnerStats()
	ahead := metav1.NewTime(now.Add(24 * time.Hour))
	runner := newTestRunnerObject("r1", 4, 0, 0)
	runner.Status.Hosts = []v1alpha1.RunnerHostStatus{
		{Host: "registry.example", Direction: v1alpha1.RunnerHostSource, Throughput: 1000},
		{Host: "idle.example", Direction: v1alpha1.RunnerHostSource, Throughput: 300},
		{Host: "limited.example", Direction: v1alpha1.RunnerHostSource, ThrottledUntil: &ahead},
	}
	s.report(runner, map[string]int{"registry.example": 2}, now)

	// The host's speed is shared by the chunks downloading from it.
	if got, _, ok := s.perChunk("r1", "registry.example", now); !ok || got != 500 {
		t.Errorf("per chunk = %v %v, want 500", got, ok)
	}
	if _, _, ok := s.perChunk("r1", "idle.example", now); ok {
		t.Error("speed taken from a host the runner downloads no chunk from")
	}
	// A throttle in the runner's clock, far ahead, is bounded.
	hosts := []string{"limited.example"}
	if !s.throttled("r1", hosts, now.Add(schedule.ThrottleMax-time.Second)) {
		t.Error("runner not kept off the host it reports throttled")
	}
	if s.throttled("r1", hosts, now.Add(schedule.ThrottleMax+time.Second)) {
		t.Error("runner kept off the host for longer than ThrottleMax")
	}
	if s.throttled("r2", hosts, now) {
		t.Error("another runner throttled")
	}

	// The speed outlives the heartbeat that reported it, until it is stale.
	runner.Status.Hosts = nil
	s.report(runner, nil, now.Add(time.Minute))
	if _, _, ok := s.perChunk("r1", "registry.example", now.Add(time.Minute)); !ok {
		t.Error("speed forgotten once the runner stopped reporting the host")
	}
	later := now.Add(estimateTTL + time.Minute)
	if _, _, ok := s.perChunk("r1", "registry.example", later); ok {
		t.Error("stale speed still trusted")
	}
	s.expire(later)
	if len(s.hosts) != 0 {
		t.Errorf("hosts = %v, want all expired", s.hosts)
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
	c.stats.throttle(hostKey{runner: "limited", host: "hub.example"}, schedulerTestNow.Add(time.Minute), schedulerTestNow)
	syncReconcile(c)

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
	syncReconcile(c)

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
	syncReconcile(c)
	if got := getChunk(t, client, "hub").Status.HandlerName; got != "" {
		t.Errorf("hub assigned to %q, want it kept off the throttled runner", got)
	}
}

// measure records that one chunk of the runner got speed from the host.
func measure(c *ChunkSchedulerController, runner, host string, speed float64) {
	measureOver(c, runner, host, speed, 1)
}

// measureOver records the speed each of n chunks of the runner got from the host.
func measureOver(c *ChunkSchedulerController, runner, host string, speed float64, n int) {
	st := c.stats.stat(hostKey{runner: runner, host: host})
	st.perChunk = speed
	st.perChunkAt = schedulerTestNow
	st.sharedBy = n
}

func TestSchedulerGivesTransfersToTheRunnerFastestWithTheirHost(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("slow", 4, 0, 0),
		newTestRunnerObject("fast", 2, 0, 0),
		withSource(newTestPendingChunk("hub", 0, false), "https://hub.example/1"),
	)
	measure(c, "slow", "hub.example", 100)
	measure(c, "fast", "hub.example", 1000)
	syncReconcile(c)
	if got := getChunk(t, client, "hub").Status.HandlerName; got != "fast" {
		t.Errorf("hub assigned to %q, want fast", got)
	}
}

func TestSchedulerPrefersTheSpeedTheRunnerReports(t *testing.T) {
	reporting := newTestRunnerObject("reporting", 4, 0, 0)
	// Of its chunks with the host only one downloads: the others are a light
	// chunk and a chunk done downloading, which do not share the speed.
	reporting.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "hub.example", Direction: v1alpha1.RunnerHostSource, Throughput: 4000}}
	uploading := withHandler(withSource(newTestPendingChunk("uploading", 0, false), "https://hub.example/u"), "reporting", v1alpha1.ChunkPhaseRunning)
	uploading.Spec.Total = 100
	uploading.Status.SourceProgress = 100
	c, client := newTestScheduler(t,
		reporting,
		newTestRunnerObject("other", 4, 0, 0),
		withHandler(withSource(newTestPendingChunk("downloading", 0, false), "https://hub.example/d"), "reporting", v1alpha1.ChunkPhaseRunning),
		uploading,
		withHandler(withSource(newTestPendingChunk("probe", 0, true), "https://hub.example/p"), "reporting", v1alpha1.ChunkPhaseRunning),
		// The runners are as loaded as each other, so the speed decides.
		withHandler(withSource(newTestPendingChunk("elsewhere-0", 0, false), "https://elsewhere.example/0"), "other", v1alpha1.ChunkPhaseRunning),
		withHandler(withSource(newTestPendingChunk("elsewhere-1", 0, false), "https://elsewhere.example/1"), "other", v1alpha1.ChunkPhaseRunning),
		withHandler(withSource(newTestPendingChunk("elsewhere-2", 0, false), "https://elsewhere.example/2"), "other", v1alpha1.ChunkPhaseRunning),
		withSource(newTestPendingChunk("hub", 0, false), "https://hub.example/1"),
	)
	measure(c, "reporting", "hub.example", 10) // from an earlier heartbeat
	measure(c, "other", "hub.example", 1000)
	syncReconcile(c)
	if got := getChunk(t, client, "hub").Status.HandlerName; got != "reporting" {
		t.Errorf("hub assigned to %q, want reporting: 4000/s for its one download, shared by the two chunks it holds, beats 1000/s", got)
	}
}

// Transfers spread over the runners in proportion to their capacity.
func TestSchedulerSpreadsChunksInProportionToCapacity(t *testing.T) {
	objects := []runtime.Object{
		newTestRunnerObject("big", 8, 0, 0),
		newTestRunnerObject("small", 2, 0, 0),
	}
	for i := 0; i < 5; i++ {
		objects = append(objects, withSource(newTestPendingChunk(fmt.Sprintf("hub-%d", i), 0, false), "https://hub.example/"+strconv.Itoa(i)))
	}
	c, client := newTestScheduler(t, objects...)
	syncReconcile(c)

	counts := map[string]int{}
	for i := 0; i < 5; i++ {
		counts[getChunk(t, client, fmt.Sprintf("hub-%d", i)).Status.HandlerName]++
	}
	if counts["big"] != 4 || counts["small"] != 1 {
		t.Errorf("assignments = %v, want 4 to big and 1 to small: half of each", counts)
	}
}

func TestSchedulerTriesRunnersWithoutASpeedForTheHost(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("known", 4, 0, 0),
		newTestRunnerObject("new", 4, 0, 0),
		withHandler(withSource(newTestPendingChunk("held", 0, false), "https://hub.example/0"), "known", v1alpha1.ChunkPhaseRunning),
		withSource(newTestPendingChunk("hub", 0, false), "https://hub.example/1"),
	)
	measure(c, "known", "hub.example", 1000)
	syncReconcile(c)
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
	syncReconcile(c)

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

// A runner's speed per chunk already counts the chunks it is shared by: of two
// runners as loaded as each other, the fast one with many chunks beats the slow
// one with few. A new chunk gets about 10*10/11 on fast, and 2*1/2 on slow.
func TestSchedulerDoesNotHoldARunnersLoadAgainstItTwice(t *testing.T) {
	objects := []runtime.Object{
		newTestRunnerObject("fast", 40, 0, 0),
		newTestRunnerObject("slow", 4, 0, 0),
		withHandler(withSource(newTestPendingChunk("slow-0", 0, false), "https://hub.example/s"), "slow", v1alpha1.ChunkPhaseRunning),
		withSource(newTestPendingChunk("new", 0, false), "https://hub.example/new"),
	}
	for i := 0; i < 10; i++ {
		objects = append(objects, withHandler(withSource(newTestPendingChunk(fmt.Sprintf("fast-%d", i), 0, false), "https://hub.example/f"), "fast", v1alpha1.ChunkPhaseRunning))
	}
	c, client := newTestScheduler(t, objects...)
	measureOver(c, "fast", "hub.example", 10<<20, 10)
	measureOver(c, "slow", "hub.example", 2<<20, 1)
	syncReconcile(c)
	if got := getChunk(t, client, "new").Status.HandlerName; got != "fast" {
		t.Errorf("new assigned to %q, want fast", got)
	}
}

// The chunks a pass gives a runner share what it was measured at: they make it
// less attractive to the next chunk of the same host, not more.
func TestSchedulerSpreadsAPassOverMeasuredRunners(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("a", 8, 0, 0),
		newTestRunnerObject("b", 8, 0, 0),
		withHandler(withSource(newTestPendingChunk("a-0", 0, false), "https://hub.example/a"), "a", v1alpha1.ChunkPhaseRunning),
		withHandler(withSource(newTestPendingChunk("b-0", 0, false), "https://hub.example/b"), "b", v1alpha1.ChunkPhaseRunning),
		withSource(newTestPendingChunk("new-0", 0, false), "https://hub.example/0"),
		withSource(newTestPendingChunk("new-1", 0, false), "https://hub.example/1"),
		withSource(newTestPendingChunk("new-2", 0, false), "https://hub.example/2"),
		withSource(newTestPendingChunk("new-3", 0, false), "https://hub.example/3"),
	)
	measureOver(c, "a", "hub.example", 10<<20, 1)
	measureOver(c, "b", "hub.example", 8<<20, 1)
	syncReconcile(c)
	got := map[string]int{}
	for i := 0; i < 4; i++ {
		got[getChunk(t, client, fmt.Sprintf("new-%d", i)).Status.HandlerName]++
	}
	if got["a"] != 2 || got["b"] != 2 {
		t.Errorf("assigned %v, want 2 to each runner", got)
	}
}

// A transfer goes to a runner with nothing to do before it joins the transfers of
// a faster one: what a runner was measured at grows with what it was given to do,
// and would keep every transfer on the runner that got the first ones.
func TestSchedulerGivesTransfersToIdleRunnersFirst(t *testing.T) {
	c, client := newTestScheduler(t,
		newTestRunnerObject("fast", 4, 0, 0),
		newTestRunnerObject("slow", 4, 0, 0),
		newTestRunnerObject("new", 4, 0, 0),
		withHandler(withSource(newTestPendingChunk("held", 0, false), "https://hub.example/held"), "fast", v1alpha1.ChunkPhaseRunning),
		withSource(newTestPendingChunk("hub-0", 0, false), "https://hub.example/0"),
		withSource(newTestPendingChunk("hub-1", 0, false), "https://hub.example/1"),
	)
	// Measured over four chunks: fast is expected to give three more as much.
	measureOver(c, "fast", "hub.example", 1000, 4)
	measure(c, "slow", "hub.example", 10)
	syncReconcile(c)

	got := map[string]int{}
	for _, name := range []string{"hub-0", "hub-1"} {
		got[getChunk(t, client, name).Status.HandlerName]++
	}
	if got["slow"] != 1 || got["new"] != 1 {
		t.Errorf("assigned %v, want one to each idle runner", got)
	}
}

// A transfer goes to the runner with the least share of its slots taken, until
// the runners are as loaded as each other: only then does the speed decide.
func TestSchedulerGivesTransfersToTheLeastLoadedRunner(t *testing.T) {
	objects := []runtime.Object{
		newTestRunnerObject("busy", 8, 0, 0),
		newTestRunnerObject("quiet", 8, 0, 0),
	}
	for i := 0; i < 6; i++ {
		objects = append(objects, withHandler(withSource(newTestPendingChunk(fmt.Sprintf("busy-%d", i), 0, false), "https://hub.example/b"), "busy", v1alpha1.ChunkPhaseRunning))
	}
	for i := 0; i < 2; i++ {
		objects = append(objects, withHandler(withSource(newTestPendingChunk(fmt.Sprintf("quiet-%d", i), 0, false), "https://hub.example/q"), "quiet", v1alpha1.ChunkPhaseRunning))
	}
	// By priority: hub-0 first, hub-4 last.
	for i := 0; i < 5; i++ {
		objects = append(objects, withSource(newTestPendingChunk(fmt.Sprintf("hub-%d", i), int64(5-i), false), "https://hub.example/"+strconv.Itoa(i)))
	}
	c, client := newTestScheduler(t, objects...)
	measureOver(c, "busy", "hub.example", 1000, 8)
	measureOver(c, "quiet", "hub.example", 10, 2)
	syncReconcile(c)

	for i := 0; i < 4; i++ {
		name := fmt.Sprintf("hub-%d", i)
		if got := getChunk(t, client, name).Status.HandlerName; got != "quiet" {
			t.Errorf("%s assigned to %q, want quiet: it holds less than busy", name, got)
		}
	}
	if got := getChunk(t, client, "hub-4").Status.HandlerName; got != "busy" {
		t.Errorf("hub-4 assigned to %q, want busy: both hold 6 of 8 by then, and busy is faster", got)
	}
}

// cappedRunnerWithQueue makes a scheduler with a runner of 8 slots and a bandwidth
// of 1000/s, measured at 600/s for one chunk from hub.example, and 8 chunks from
// hub.example queued: 600 and then 300, as the second shares the runner's 600 with
// the first, fill 0.9 of the bandwidth with the second chunk.
func cappedRunnerWithQueue(t *testing.T, runner *v1alpha1.Runner, objects ...runtime.Object) (*ChunkSchedulerController, *fake.Clientset) {
	t.Helper()
	runner.Status.Capacity[v1alpha1.RunnerCapacityBandwidth] = 1000
	objects = append(objects, runner)
	for i := 0; i < 8; i++ {
		objects = append(objects, withSource(newTestPendingChunk(fmt.Sprintf("hub-%d", i), 0, false), "https://hub.example/"+strconv.Itoa(i)))
	}
	return newTestScheduler(t, objects...)
}

// showInCache puts the chunks as the apiserver holds them into the scheduler's
// cache, as its informer would, changed by update if not nil.
func showInCache(t *testing.T, c *ChunkSchedulerController, client *fake.Clientset, update func(*v1alpha1.Chunk), names ...string) {
	t.Helper()
	for _, name := range names {
		chunk := getChunk(t, client, name)
		if update != nil {
			update(chunk)
		}
		if err := c.chunkInformer.Informer().GetIndexer().Update(chunk); err != nil {
			t.Fatal(err)
		}
	}
}

// assignedHub returns the names of the chunks from hub.example assigned to the runner.
func assignedHub(t *testing.T, client *fake.Clientset, runner string) []string {
	t.Helper()
	var names []string
	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("hub-%d", i)
		if getChunk(t, client, name).Status.HandlerName == runner {
			names = append(names, name)
		}
	}
	return names
}

func hubChunks() []string {
	names := make([]string, 8)
	for i := range names {
		names[i] = fmt.Sprintf("hub-%d", i)
	}
	return names
}

// The chunks a pass gave a runner count against its bandwidth in the passes that
// follow, before its heartbeat shows them: passes come every few milliseconds,
// heartbeats every few seconds.
func TestSchedulerKeepsARunnerAtItsBandwidthAcrossPasses(t *testing.T) {
	c, client := cappedRunnerWithQueue(t, newTestRunnerObject("capped", 8, 0, 0))
	measure(c, "capped", "hub.example", 600)
	for pass := 1; pass <= 4; pass++ {
		syncReconcile(c)
		showInCache(t, c, client, nil, hubChunks()...)
		if got := assignedHub(t, client, "capped"); len(got) != 2 {
			t.Fatalf("pass %d: assigned %v, want 2 chunks: they fill the 1000/s bandwidth", pass, got)
		}
	}
}

func TestSchedulerCountsAssumedTransfersAgainstABandwidth(t *testing.T) {
	c, client := cappedRunnerWithQueue(t, newTestRunnerObject("capped", 8, 0, 0))
	measure(c, "capped", "hub.example", 600)
	for pass := 1; pass <= 4; pass++ {
		// The cache does not show the assignments: they are only assumed.
		syncReconcile(c)
		if got := assignedHub(t, client, "capped"); len(got) != 2 {
			t.Fatalf("pass %d: assigned %v, want 2 chunks: they fill the 1000/s bandwidth", pass, got)
		}
	}
}

// Chunks that started count against the bandwidth until the heartbeat shows what
// they get, and the speed the last heartbeat reported is not shared by them.
func TestSchedulerCountsStartedTransfersAgainstABandwidthBeforeTheHeartbeatShowsThem(t *testing.T) {
	runner := newTestRunnerObject("capped", 8, 0, 0)
	// The last heartbeat, while one chunk downloaded.
	runner.Status.Throughput.Ingress = 600
	runner.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "hub.example", Direction: v1alpha1.RunnerHostSource, Throughput: 600}}
	c, client := cappedRunnerWithQueue(t, runner,
		withHandler(withSource(newTestPendingChunk("held", 0, false), "https://hub.example/held"), "capped", v1alpha1.ChunkPhaseRunning),
	)
	for pass := 1; pass <= 4; pass++ {
		syncReconcile(c)
		showInCache(t, c, client, func(chunk *v1alpha1.Chunk) {
			if chunk.Status.HandlerName != "" {
				chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
			}
		}, hubChunks()...)
		if got := assignedHub(t, client, "capped"); len(got) != 1 {
			t.Fatalf("pass %d: assigned %v, want 1 chunk: 600/s and 300/s fill the 1000/s bandwidth", pass, got)
		}
	}

	// The next heartbeat says what the two chunks get together. Still full.
	runner = getRunner(t, client, "capped")
	runner.Status.HeartbeatTime = metav1.NewTime(schedulerTestNow.Add(10 * time.Second))
	runner.Status.Throughput.Ingress = 900
	runner.Status.Hosts[0].Throughput = 900
	if err := c.runnerInformer.Informer().GetIndexer().Update(runner); err != nil {
		t.Fatal(err)
	}
	syncReconcile(c)
	if got := assignedHub(t, client, "capped"); len(got) != 1 {
		t.Fatalf("after the heartbeat: assigned %v, want 1 chunk: the two get 900/s", got)
	}
}

// A runner that reported no speed with the host is expected to get what the
// others get on average, in the passes that follow too.
func TestSchedulerCountsTransfersOfAHostNewToARunnerAgainstItsBandwidth(t *testing.T) {
	c, client := cappedRunnerWithQueue(t, newTestRunnerObject("capped", 8, 0, 0),
		// Measured with the host, and with no slot to take more.
		newTestRunnerObject("full", 1, 0, 0),
		withHandler(withSource(newTestPendingChunk("held", 0, false), "https://hub.example/held"), "full", v1alpha1.ChunkPhaseRunning),
	)
	measure(c, "full", "hub.example", 600)
	for pass := 1; pass <= 4; pass++ {
		syncReconcile(c)
		showInCache(t, c, client, nil, hubChunks()...)
		if got := assignedHub(t, client, "capped"); len(got) != 2 {
			t.Fatalf("pass %d: assigned %v, want 2 chunks: they are expected to fill the 1000/s bandwidth", pass, got)
		}
	}
}

// The chunks count against the bandwidth by what the runner reports they get: a
// heartbeat saying they get less than expected lets more in, and a chunk done
// downloading takes no bandwidth.
func TestSchedulerFillsTheBandwidthTheTransfersLeave(t *testing.T) {
	c, client := cappedRunnerWithQueue(t, newTestRunnerObject("capped", 8, 0, 0))
	measure(c, "capped", "hub.example", 600)
	syncReconcile(c)
	assigned := assignedHub(t, client, "capped")
	if len(assigned) != 2 {
		t.Fatalf("assigned %v, want 2 chunks", assigned)
	}
	showInCache(t, c, client, func(chunk *v1alpha1.Chunk) {
		if chunk.Status.HandlerName != "" {
			chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
			chunk.Spec.Total = 100
		}
	}, hubChunks()...)

	// The two get 100/s each, which leaves most of the bandwidth free.
	runner := getRunner(t, client, "capped")
	runner.Status.HeartbeatTime = metav1.NewTime(schedulerTestNow.Add(10 * time.Second))
	runner.Status.Throughput.Ingress = 200
	runner.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "hub.example", Direction: v1alpha1.RunnerHostSource, Throughput: 200}}
	if err := c.runnerInformer.Informer().GetIndexer().Update(runner); err != nil {
		t.Fatal(err)
	}
	syncReconcile(c)
	if got := assignedHub(t, client, "capped"); len(got) <= 2 {
		t.Fatalf("assigned %v, want more than 2 chunks: the two leave most of the bandwidth free", got)
	}

	// Both done downloading, their uploads take no download bandwidth.
	c2, client2 := cappedRunnerWithQueue(t, newTestRunnerObject("capped", 8, 0, 0))
	measure(c2, "capped", "hub.example", 600)
	syncReconcile(c2)
	showInCache(t, c2, client2, func(chunk *v1alpha1.Chunk) {
		if chunk.Status.HandlerName != "" {
			chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
			chunk.Spec.Total = 100
			chunk.Status.SourceProgress = 100
		}
	}, hubChunks()...)
	syncReconcile(c2)
	if got := assignedHub(t, client2, "capped"); len(got) != 4 {
		t.Fatalf("assigned %v, want 4 chunks: two more in place of those done downloading", got)
	}
}

// A heartbeat gives one speed per host: the chunks that start before the next do
// not share it.
func TestRunnerStatsTakesOneSpeedPerHeartbeat(t *testing.T) {
	s := newRunnerStats()
	runner := newTestRunnerObject("r1", 4, 0, 0)
	runner.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "hub.example", Direction: v1alpha1.RunnerHostSource, Throughput: 600}}
	s.report(runner, map[string]int{"hub.example": 1}, schedulerTestNow)
	s.report(runner, map[string]int{"hub.example": 3}, schedulerTestNow.Add(time.Second))
	if got, m, _ := s.perChunk("r1", "hub.example", schedulerTestNow); got != 600 || m != 1 {
		t.Errorf("per chunk = %v over %d, want 600 over 1, as the heartbeat measured it", got, m)
	}

	runner.Status.HeartbeatTime = metav1.NewTime(schedulerTestNow.Add(10 * time.Second))
	runner.Status.Hosts[0].Throughput = 900
	s.report(runner, map[string]int{"hub.example": 3}, schedulerTestNow.Add(10*time.Second))
	if got, m, _ := s.perChunk("r1", "hub.example", schedulerTestNow); got != 300 || m != 3 {
		t.Errorf("per chunk = %v over %d, want 300 over 3, from the next heartbeat", got, m)
	}

	// What the chunks were expected to get when assigned one after the other.
	if got := s.expected("r1", "hub.example", 4, 0, schedulerTestNow); got != 300+300+300+225 {
		t.Errorf("expected = %v, want 1125", got)
	}
	if got := s.expected("r1", "other.example", 2, 100, schedulerTestNow); got != 100+50 {
		t.Errorf("expected = %v, want 150 from the prior", got)
	}
	if got := s.expected("r1", "other.example", 2, 0, schedulerTestNow); got != 0 {
		t.Errorf("expected = %v, want 0 with nothing known of the host", got)
	}
}

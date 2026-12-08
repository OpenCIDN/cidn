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

package webui

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// referenceAggregate is the former full-scan group aggregation, kept to check the incremental one.
func referenceAggregate(name string, members []*Entry) *Entry {
	agg := &Entry{ID: groupID(name), Kind: KindGroup, Name: name}
	var idle int64
	all, shown := &MemberStats{}, &MemberStats{}
	for _, e := range members {
		all.add(e.Phase, 1)
		if e.groupIgnoreSize {
			continue
		}
		shown.add(e.Phase, 1)
		agg.Progress += e.Progress
		agg.Total += e.Total
		agg.ChunksNumber += e.ChunksNumber
		agg.PendingChunks += e.PendingChunks
		agg.RunningChunks += e.RunningChunks
		agg.SucceededChunks += e.SucceededChunks
		agg.FailedChunks += e.FailedChunks
		idle += e.ChunksNumber - (e.PendingChunks + e.RunningChunks + e.SucceededChunks + e.FailedChunks)
	}
	m := all
	agg.Members = shown
	if shown.Total == 0 {
		agg.Members = all
	}
	completed := agg.PendingChunks == 0 && agg.RunningChunks == 0 && idle == 0 && m.Running == 0 && m.Pending == 0
	switch {
	case completed && agg.Members.Failed > 0 && agg.Members.Succeeded > 0:
		agg.Phase = PhasePartial
	case completed && (m.Failed > 0 || agg.FailedChunks > 0):
		agg.Phase = PhaseFailed
	case completed:
		agg.Phase = PhaseSucceeded
	case m.Running == 0 && m.Pending > 0:
		agg.Phase = PhasePending
	default:
		agg.Phase = PhaseRunning
	}
	return agg
}

func randomEntry(r *rand.Rand, i int) *Entry {
	phasesAll := []string{"", "Unknown", PhasePending, PhaseRunning, PhaseFailed, PhaseSucceeded}
	e := &Entry{
		ID:    fmt.Sprintf("%s:%d", []string{KindBlob, KindChunk}[i%2], i),
		Kind:  []string{KindBlob, KindChunk}[i%2],
		Name:  fmt.Sprintf("item-%d", i),
		Phase: phasesAll[r.Intn(len(phasesAll))],
	}
	if g := r.Intn(4); g > 0 {
		e.Group = fmt.Sprintf("g%d", g)
	}
	if r.Intn(2) == 0 {
		e.Tags = []string{fmt.Sprintf("t%d", r.Intn(3))}
	}
	e.Total = int64(r.Intn(1000))
	e.Progress = int64(r.Intn(int(e.Total) + 1))
	e.ChunksNumber = int64(r.Intn(5))
	e.SucceededChunks = int64(r.Intn(int(e.ChunksNumber) + 1))
	e.RunningChunks = e.ChunksNumber - e.SucceededChunks
	e.groupIgnoreSize = e.Kind == KindChunk && r.Intn(2) == 0
	return e
}

func TestStoreIncrementalGroupsMatchReference(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	s := NewStore()
	live := map[string]*Entry{}
	for step := 0; step < 5000; step++ {
		i := r.Intn(200)
		if r.Intn(5) == 0 {
			id := []string{KindBlob, KindChunk}[i%2] + ":" + fmt.Sprint(i)
			s.Delete(id)
			delete(live, id)
		} else {
			e := randomEntry(r, i)
			s.Upsert(e)
			live[e.ID] = e
		}
	}

	byGroup := map[string][]*Entry{}
	for _, e := range live {
		if e.Group != "" {
			byGroup[e.Group] = append(byGroup[e.Group], e)
		}
	}
	if got, want := len(s.groups), len(byGroup); got != want {
		t.Fatalf("groups = %d, want %d", got, want)
	}
	for name, members := range byGroup {
		want := referenceAggregate(name, members)
		got := s.Get(groupID(name))
		if got == nil {
			t.Fatalf("group %q missing", name)
		}
		want.Created, want.Updated, want.search = got.Created, got.Updated, got.search
		if !sameContent(got, want) {
			gj, _ := json.Marshal(got)
			wj, _ := json.Marshal(want)
			t.Fatalf("group %q:\n got %s\nwant %s", name, gj, wj)
		}
	}
	if got, want := s.Len(), len(live)+len(byGroup); got != want {
		t.Fatalf("entries = %d, want %d", got, want)
	}

	// Facets must equal a recount.
	kinds := map[string]int{}
	tags := map[string]int{}
	groupSizes := map[string]int{}
	for _, e := range s.entries {
		if e.Group != "" {
			groupSizes[e.Group]++
		}
		kinds[e.Kind]++
		for _, tag := range e.Tags {
			tags[tag]++
		}
	}
	for k, n := range kinds {
		if s.kindCount[k] != n {
			t.Errorf("kindCount[%s] = %d, want %d", k, s.kindCount[k], n)
		}
	}
	for k, n := range tags {
		if s.tags.counts[k] != n {
			t.Errorf("tags[%s] = %d, want %d", k, s.tags.counts[k], n)
		}
	}
	if len(s.tags.counts) != len(tags) {
		t.Errorf("tags = %v, want %v", s.tags.counts, tags)
	}
	for k, n := range groupSizes {
		if s.groupSizes.counts[k] != n {
			t.Errorf("groupSizes[%s] = %d, want %d", k, s.groupSizes.counts[k], n)
		}
	}
	if len(s.groupSizes.counts) != len(groupSizes) {
		t.Errorf("groupSizes = %v, want %v", s.groupSizes.counts, groupSizes)
	}
}

func TestStoreSkipsNoopUpdates(t *testing.T) {
	s := NewStore()
	sub, _, _ := s.Subscribe(Filter{AnyPhase: true})
	s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhaseRunning, Progress: 1})
	s.Flush()
	<-sub.ch
	s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhaseRunning, Progress: 1})
	s.Flush()
	select {
	case b := <-sub.ch:
		t.Fatalf("unexpected batch with %d items", len(b.items))
	default:
	}
}

func TestSubscriberBatches(t *testing.T) {
	s := NewStore()
	s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhaseRunning})
	s.Upsert(&Entry{ID: "blob:b", Kind: KindBlob, Name: "b", Phase: PhaseRunning})

	f := ParseFilter(map[string][]string{"phase": {"Running"}})
	sub, snap, _ := s.Subscribe(f)
	if len(snap) != 2 || sub.matched() != 2 {
		t.Fatalf("snapshot = %d, matched = %d", len(snap), sub.matched())
	}

	// a leaves the filter, b progresses, c is created outside the filter, d inside.
	s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhaseSucceeded})
	s.Upsert(&Entry{ID: "blob:b", Kind: KindBlob, Name: "b", Phase: PhaseRunning, Progress: 5})
	s.Upsert(&Entry{ID: "blob:c", Kind: KindBlob, Name: "c", Phase: PhaseFailed})
	s.Upsert(&Entry{ID: "blob:d", Kind: KindBlob, Name: "d", Phase: PhaseRunning})
	s.Flush()

	ups, rems := sub.apply(<-sub.ch)
	if len(ups) != 2 || len(rems) != 1 || rems[0] != "blob:a" {
		t.Fatalf("upserts = %d, removes = %v", len(ups), rems)
	}
	if sub.matched() != 2 {
		t.Fatalf("matched = %d, want 2", sub.matched())
	}
	if sub.counts[phaseIndex(PhaseSucceeded)] != 1 || sub.counts[phaseIndex(PhaseFailed)] != 1 {
		t.Fatalf("counts = %v", sub.counts)
	}

	s.Delete("blob:d")
	s.Flush()
	_, rems = sub.apply(<-sub.ch)
	if len(rems) != 1 || rems[0] != "blob:d" || sub.matched() != 1 {
		t.Fatalf("removes = %v, matched = %d", rems, sub.matched())
	}
}

func TestSubscribeMidTickUsesBaseline(t *testing.T) {
	s := NewStore()
	other, _, _ := s.Subscribe(Filter{AnyPhase: true})
	defer s.Unsubscribe(other)
	s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhasePending})
	s.Flush()

	// a turns Running before the subscriber registers, then Succeeded in the same tick.
	s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhaseRunning})
	sub, snap, _ := s.Subscribe(ParseFilter(map[string][]string{"phase": {"Running"}}))
	if len(snap) != 1 {
		t.Fatalf("snapshot = %d", len(snap))
	}
	s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhaseSucceeded})
	s.Flush()
	_, rems := sub.apply(<-sub.ch)
	if len(rems) != 1 || sub.matched() != 0 {
		t.Fatalf("removes = %v, matched = %d", rems, sub.matched())
	}
}

func TestSlowSubscriberIsKicked(t *testing.T) {
	s := NewStore()
	sub, _, _ := s.Subscribe(Filter{AnyPhase: true})
	for i := 0; i <= clientQueue; i++ {
		s.Upsert(&Entry{ID: "blob:a", Kind: KindBlob, Name: "a", Phase: PhaseRunning, Progress: int64(i + 1)})
		s.Flush()
	}
	select {
	case <-sub.kick:
	default:
		t.Fatal("subscriber was not kicked")
	}
}

func TestRunnerThroughput(t *testing.T) {
	s := NewStore()
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	s.lastTick = now

	st := func(handler string, progress int64, running bool) *chunkState {
		return &chunkState{handler: handler, progress: progress, running: running}
	}
	s.ObserveChunk("c1", st("r1", 0, true))
	s.ObserveChunk("c2", st("r1", 0, true))
	s.ObserveChunk("c3", st("r2", 0, true))
	s.ObserveChunk("c1", st("r1", 1000, true))
	s.ObserveChunk("c2", st("r1", 1000, true))
	s.ObserveChunk("c3", st("r2", 500, true))
	s.ObserveChunk("c3", st("r2", 100, true)) // progress reset by a retry is not counted
	now = now.Add(time.Second)
	s.Flush()

	got := s.runnerFacets()
	want := []RunnerFacet{{Name: "r1", Running: 2, Speed: 2000}, {Name: "r2", Running: 1, Speed: 500}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("runners = %v, want %v", got, want)
	}

	// Finished chunks stop counting as running; idle runners fade out.
	s.ObserveChunk("c1", st("r1", 1000, false))
	s.ObserveChunk("c2", nil)
	s.ObserveChunk("c3", nil)
	for i := 0; i < 20; i++ {
		now = now.Add(time.Second)
		s.Flush()
	}
	if got := s.runnerFacets(); len(got) != 0 {
		t.Fatalf("runners = %v, want none", got)
	}
}

func TestBlobStatusCodeFromChunks(t *testing.T) {
	s := NewStore()
	// The chunk fails before the blob is known, then the blob appears.
	s.ObserveChunk("c1", &chunkState{blob: "b", code: 200})
	s.ObserveChunk("c1", &chunkState{blob: "b", code: 503})
	s.Upsert(&Entry{ID: blobID("b"), Kind: KindBlob, Name: "b", Phase: PhaseFailed})
	if got := s.Get(blobID("b")).StatusCode; got != 503 {
		t.Fatalf("status code = %d, want 503", got)
	}
	// A later code updates the existing blob entry.
	s.ObserveChunk("c2", &chunkState{blob: "b", code: 404})
	if got := s.Get(blobID("b")).StatusCode; got != 404 {
		t.Fatalf("status code = %d, want 404", got)
	}
	s.Delete(blobID("b"))
	if len(s.blobCodes) != 0 {
		t.Fatalf("blobCodes = %v", s.blobCodes)
	}
}

func BenchmarkStoreUpdateLargeGroup(b *testing.B) {
	s := NewStore()
	const n = 20000
	for i := 0; i < n; i++ {
		s.Upsert(&Entry{ID: fmt.Sprintf("chunk:%d", i), Kind: KindChunk, Name: fmt.Sprint(i), Group: "big", Phase: PhaseRunning, Total: 100})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Upsert(&Entry{ID: fmt.Sprintf("chunk:%d", i%n), Kind: KindChunk, Name: fmt.Sprint(i % n), Group: "big", Phase: PhaseRunning, Total: 100, Progress: int64(i%99 + 1)})
	}
}

func TestRunnerFacetsFromRunnerObjects(t *testing.T) {
	s := NewStore()
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	s.lastTick = now

	beat := time.UnixMilli(990_000)
	runner := func(name string, phase v1alpha1.RunnerPhase, capacity map[string]int64) *v1alpha1.Runner {
		return &v1alpha1.Runner{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status:     v1alpha1.RunnerStatus{Phase: phase, Capacity: capacity},
		}
	}
	idle := runner("idle", v1alpha1.RunnerPhaseReady, map[string]int64{v1alpha1.RunnerCapacityChunks: 4, v1alpha1.RunnerCapacityLightChunks: 8})
	idle.Status.Version = "v1"
	idle.Status.HeartbeatTime = metav1.NewTime(beat)
	fast := runner("fast", v1alpha1.RunnerPhaseReady, map[string]int64{v1alpha1.RunnerCapacityBandwidth: 5000})
	fast.Status.Throughput = v1alpha1.RunnerThroughput{Ingress: 3000, Egress: 2000}
	fast.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "src.example", Direction: v1alpha1.RunnerHostSource, Throughput: 3000}}
	lost := runner("lost", v1alpha1.RunnerPhaseUnknown, map[string]int64{v1alpha1.RunnerCapacityChunks: 2})
	lost.Spec.Unschedulable = true
	lost.Status.HeartbeatTime = metav1.NewTime(beat)
	for _, r := range []*v1alpha1.Runner{idle, fast, lost} {
		s.ObserveRunner(r.Name, r)
	}
	// A runner too old to report itself shows up from the chunks it holds.
	s.ObserveChunk("c1", &chunkState{handler: "legacy", running: true})
	s.ObserveChunk("c2", &chunkState{handler: "idle", running: true})
	now = now.Add(time.Second)
	s.Flush()

	want := []RunnerFacet{
		{Name: "fast", Phase: "Ready", Bandwidth: 5000, Upload: 2000, Hosts: []RunnerHostFacet{{Host: "src.example", Speed: 3000}}, Speed: 3000},
		{Name: "idle", Phase: "Ready", Capacity: 4, LightCapacity: 8, Version: "v1", Heartbeat: 990_000, Running: 1},
		{Name: "legacy", Running: 1},
		{Name: "lost", Phase: "Unknown", Unschedulable: true, Capacity: 2, Heartbeat: 990_000},
	}
	if got := s.runnerFacets(); !reflect.DeepEqual(got, want) {
		t.Fatalf("runners = %+v, want %+v", got, want)
	}

	// Idle runners with a Runner object stay listed; a deleted one goes.
	s.ObserveChunk("c1", nil)
	s.ObserveChunk("c2", nil)
	s.ObserveRunner("lost", nil)
	s.ObserveRunner("fast", nil)
	for i := 0; i < 20; i++ {
		now = now.Add(time.Second)
		s.Flush()
	}
	got := s.runnerFacets()
	if len(got) != 1 || got[0].Name != "idle" || got[0].Running != 0 {
		t.Fatalf("runners = %+v, want only idle", got)
	}
}

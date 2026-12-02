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

package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	"github.com/wzshiming/ioswmr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func newTestRunner(t *testing.T, concurrency int, chunks []*v1alpha1.Chunk, bearers []*v1alpha1.Bearer) (*ChunkRunner, *fake.Clientset) {
	t.Helper()
	return newTestRunnerWithLight(t, concurrency, 0, chunks, bearers)
}

func newTestRunnerWithLight(t *testing.T, concurrency, lightConcurrency int, chunks []*v1alpha1.Chunk, bearers []*v1alpha1.Bearer) (*ChunkRunner, *fake.Clientset) {
	t.Helper()
	objects := make([]runtime.Object, 0, len(chunks)+len(bearers))
	for _, chunk := range chunks {
		objects = append(objects, chunk)
	}
	for _, bearer := range bearers {
		objects = append(objects, bearer)
	}
	client := fake.NewSimpleClientset(objects...)
	factory := externalversions.NewSharedInformerFactory(client, 0)
	runner := NewChunkRunner("runner-test", client, factory, time.Second, concurrency, lightConcurrency)
	for _, chunk := range chunks {
		if err := runner.chunkInformer.Informer().GetIndexer().Add(chunk); err != nil {
			t.Fatal(err)
		}
	}
	for _, bearer := range bearers {
		if err := runner.bearerInformer.Informer().GetIndexer().Add(bearer); err != nil {
			t.Fatal(err)
		}
	}
	return runner, client
}

func newTestChunk(name string, priority, retry int64) *v1alpha1.Chunk {
	return &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.ChunkSpec{Priority: priority},
		Status:     v1alpha1.ChunkStatus{Phase: v1alpha1.ChunkPhasePending, Retry: retry},
	}
}

func TestReleaseReleasesOwnedActiveChunksOutsideInformer(t *testing.T) {
	var chunks []*v1alpha1.Chunk
	for _, phase := range []v1alpha1.ChunkPhase{v1alpha1.ChunkPhaseRunning, v1alpha1.ChunkPhasePending, v1alpha1.ChunkPhaseUnknown, v1alpha1.ChunkPhaseSucceeded} {
		chunk := newTestChunk(string(phase), 0, 0)
		chunk.Status.HandlerName = "runner-test"
		chunk.Status.Phase = phase
		chunk.Status.Conditions = []v1alpha1.Condition{{Type: "Existing", Message: "keep unless released"}}
		chunks = append(chunks, chunk)
	}
	other := newTestChunk("other", 0, 0)
	other.Status.HandlerName = "other"
	other.Status.Phase = v1alpha1.ChunkPhaseRunning
	chunks = append(chunks, other)
	runner, client := newTestRunner(t, 1, chunks, nil)
	if err := runner.chunkInformer.Informer().GetIndexer().Replace(nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := runner.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, chunk := range chunks {
		got, err := client.TaskV1alpha1().Chunks().Get(context.Background(), chunk.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		want := chunk.DeepCopy()
		if chunk.Status.HandlerName == runner.handlerName && chunk.Status.Phase != v1alpha1.ChunkPhaseSucceeded {
			want.Status.HandlerName = ""
			want.Status.Phase = v1alpha1.ChunkPhasePending
			want.Status.Conditions = nil
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("chunk %s: got status %+v, want %+v", chunk.Name, got.Status, want.Status)
		}
	}
}

func TestReleaseKeepsChunkThatFinishedDuringRelease(t *testing.T) {
	chunk := newTestChunk("finishing", 0, 0)
	chunk.Status.HandlerName = "runner-test"
	chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
	runner, client := newTestRunner(t, 1, []*v1alpha1.Chunk{chunk}, nil)
	succeeded := chunk.DeepCopy()
	succeeded.Status.Phase = v1alpha1.ChunkPhaseSucceeded
	succeeded.Status.Etags = []string{"e1"}
	gvr := v1alpha1.SchemeGroupVersion.WithResource("chunks")
	conflicted := false
	client.PrependReactor("update", "chunks", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if conflicted || action.(k8stesting.UpdateAction).GetSubresource() != "status" {
			return false, nil, nil
		}
		conflicted = true
		if err := client.Tracker().Update(gvr, succeeded, ""); err != nil {
			t.Error(err)
		}
		return true, nil, apierrors.NewConflict(v1alpha1.Resource("chunks"), chunk.Name, errors.New("finished meanwhile"))
	})
	if err := runner.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := client.TaskV1alpha1().Chunks().Get(context.Background(), chunk.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Status, succeeded.Status) {
		t.Errorf("release reverted a finished chunk: got %+v, want %+v", got.Status, succeeded.Status)
	}
}

func TestProgressUpdaterPreservesWaitingChunksButResetsStalledDownloads(t *testing.T) {
	previous := staleResetAfter
	staleResetAfter = 50 * time.Millisecond
	var states []*state
	t.Cleanup(func() {
		for _, current := range states {
			current.mut.Lock()
			defer current.mut.Unlock()
		}
		staleResetAfter = previous
	})
	for _, waiting := range []bool{true, false} {
		t.Run(fmt.Sprintf("waiting-%t", waiting), func(t *testing.T) {
			chunk := newTestChunk("running", 0, 0)
			chunk.Status.HandlerName = "runner-test"
			chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
			runner, client := newTestRunner(t, 1, []*v1alpha1.Chunk{chunk}, nil)
			runner.updateDuration = 10 * time.Millisecond
			updates := trackStatusUpdates(client, "chunks", nil)
			current := newState(chunk)
			if waiting {
				current.startWaiting()
			}
			states = append(states, current)
			ctx, cancel := context.WithCancel(context.Background())
			var source *readCount
			var destinations []*swmrCount
			stop := runner.startProgressUpdater(ctx, cancel, current, &source, &destinations)
			t.Cleanup(func() {
				stop()
				cancel()
			})
			if waiting {
				time.Sleep(300 * time.Millisecond)
				if ctx.Err() != nil {
					t.Error("waiting chunk was cancelled by stale reset")
				}
			} else {
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
					t.Error("stalled download was not cancelled within 1s")
				}
			}
			updates.mut.Lock()
			defer updates.mut.Unlock()
			reset := false
			for _, object := range updates.objects {
				status := object.(*v1alpha1.Chunk).Status
				if status.Phase == v1alpha1.ChunkPhasePending || status.HandlerName == "" {
					reset = true
					if status.Phase != v1alpha1.ChunkPhasePending || status.HandlerName != "" {
						t.Errorf("incomplete reset: phase=%s handler=%q", status.Phase, status.HandlerName)
					}
				}
			}
			if reset == waiting {
				t.Errorf("waiting=%t: reset update observed=%t", waiting, reset)
			}
		})
	}
}

func startIdleChunkUpdater(t *testing.T, window time.Duration) (*state, context.Context, *callRecorder) {
	t.Helper()
	chunk := newTestChunk("running", 0, 0)
	chunk.Status.HandlerName = "runner-test"
	chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
	runner, client := newTestRunner(t, 1, []*v1alpha1.Chunk{chunk}, nil)
	runner.updateDuration = 10 * time.Millisecond
	updates := trackStatusUpdates(client, "chunks", nil)
	current := newState(chunk)
	previous := staleResetAfter
	staleResetAfter = window
	ctx, cancel := context.WithCancel(context.Background())
	var source *readCount
	var destinations []*swmrCount
	stop := runner.startProgressUpdater(ctx, cancel, current, &source, &destinations)
	t.Cleanup(func() {
		stop()
		cancel()
		current.mut.Lock()
		defer current.mut.Unlock()
		staleResetAfter = previous
	})
	return current, ctx, updates
}

func TestProgressUpdaterKeepsChunkWhileOneOfTwoWaitsRemains(t *testing.T) {
	window := 50 * time.Millisecond
	current, ctx, updates := startIdleChunkUpdater(t, window)
	current.startWaiting()
	stopSecond := current.startWaiting()
	stopSecond()
	select {
	case <-ctx.Done():
		t.Error("chunk was cancelled by stale reset after one of its two waits ended")
	case <-time.After(8 * window):
	}
	updates.mut.Lock()
	defer updates.mut.Unlock()
	for _, object := range updates.objects {
		if status := object.(*v1alpha1.Chunk).Status; status.HandlerName == "" {
			t.Errorf("reset written while a wait remained: phase=%s", status.Phase)
		}
	}
}

func TestProgressUpdaterGivesAFullStaleWindowAfterTheLastWaitEnds(t *testing.T) {
	window := 500 * time.Millisecond
	current, ctx, updates := startIdleChunkUpdater(t, window)
	deadline := time.Now().Add(time.Second)
	for len(updates.snapshot()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no status update within 1s")
		}
		time.Sleep(time.Millisecond)
	}
	// An earlier wait ends at once, so the window must run from the last one's end.
	current.startWaiting()()
	stopWaiting := current.startWaiting()
	time.Sleep(2 * window)
	ended := time.Now()
	stopWaiting()
	select {
	case <-ctx.Done():
	case <-time.After(4 * window):
		t.Fatalf("chunk was not reset within %v after its last wait ended", 4*window)
	}
	if after := time.Since(ended); after < window/2 {
		t.Errorf("chunk was reset %v after its last wait ended, want a fresh stale window of %v", after, window)
	}
}

func TestProgressUpdaterGivesAFullStaleWindowAfterAStatusChangeFollowingAWait(t *testing.T) {
	window := time.Second
	current, ctx, _ := startIdleChunkUpdater(t, window)
	current.startWaiting()()
	var changed time.Time
	// Changes under half a window apart; the last lands just before a window since the wait.
	for range 2 {
		time.Sleep(window * 9 / 20)
		current.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
			ss.Status.Progress++
			return ss
		})
		changed = time.Now()
	}
	select {
	case <-ctx.Done():
	case <-time.After(4 * window):
		t.Fatalf("chunk was not reset within %v after its status last changed", 4*window)
	}
	if after := time.Since(changed); after < window/2 {
		t.Errorf("chunk was reset %v after its status changed, want a full stale window of %v", after, window)
	}
}

func TestProgressUpdaterKeepsLocalResultAfterConflict(t *testing.T) {
	chunk := newTestChunk("finished", 0, 0)
	chunk.Status.HandlerName = "runner-test"
	chunk.Status.Phase = v1alpha1.ChunkPhaseUnknown
	runner, client := newTestRunner(t, 1, []*v1alpha1.Chunk{chunk}, nil)
	runner.updateDuration = 10 * time.Millisecond
	updates := trackStatusUpdates(client, "chunks", nil)
	first := true
	client.PrependReactor("update", "chunks", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "status" && first {
			first = false
			return true, nil, apierrors.NewConflict(v1alpha1.Resource("chunks"), chunk.Name, errors.New("controller changed status"))
		}
		return false, nil, nil
	})
	local := chunk.DeepCopy()
	local.Status.Phase = v1alpha1.ChunkPhaseSucceeded
	local.Status.Etags = []string{"e1"}
	current := newState(local)
	ctx, cancel := context.WithCancel(context.Background())
	var source *readCount
	var destinations []*swmrCount
	stop := sync.OnceFunc(runner.startProgressUpdater(ctx, cancel, current, &source, &destinations))
	t.Cleanup(func() {
		stop()
		cancel()
	})
	stop()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got, err := client.TaskV1alpha1().Chunks().Get(context.Background(), chunk.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase == v1alpha1.ChunkPhaseSucceeded && reflect.DeepEqual(got.Status.Etags, []string{"e1"}) {
			if len(updates.snapshot()) == 0 {
				t.Fatal("no status retry recorded")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("conflict lost local result: phase=%s etags=%v", got.Status.Phase, got.Status.Etags)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestWaitForPartialChunkStopsWhenOwnershipIsLost(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing-%t", missing), func(t *testing.T) {
			previous := newTestChunk("A", 0, 0)
			previous.Status.Phase = v1alpha1.ChunkPhaseRunning
			chunk := newTestChunk("B", 0, 0)
			chunk.Status.HandlerName = "other"
			chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
			chunk.Spec.Sha256PartialPreviousName = previous.Name
			chunks := []*v1alpha1.Chunk{previous}
			if !missing {
				chunks = append(chunks, chunk)
			}
			runner, client := newTestRunner(t, 1, chunks, nil)
			runner.updateDuration = 10 * time.Millisecond
			local := chunk.DeepCopy()
			local.Status.HandlerName = runner.handlerName
			current := newState(local)
			file, err := os.CreateTemp(t.TempDir(), "chunk-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := file.Close(); err != nil {
					t.Error(err)
				}
			})
			swmr := ioswmr.NewSWMR(file)
			done := make(chan struct{})
			t.Cleanup(func() {
				if err := client.TaskV1alpha1().Chunks().Delete(context.Background(), previous.Name, metav1.DeleteOptions{}); err != nil {
					t.Error(err)
				}
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Error("waiter did not exit during cleanup")
				}
			})
			go func() {
				runner.waitForPartialChunk(current, swmr, nil)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("waiter did not stop within 3s after ownership was lost")
			}
			if phase := current.Get().Status.Phase; phase != v1alpha1.ChunkPhaseRunning {
				t.Errorf("waiter wrote a result after ownership was lost: phase=%s", phase)
			}
		})
	}
}

func TestGetPendingListTieredOldestFirst(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tiers := []struct {
		priority int64
		retry    int64
	}{{10, 0}, {10, 1}, {5, 0}}
	var chunks []*v1alpha1.Chunk
	var want []string
	for tierIndex, tier := range tiers {
		for index := 0; index < 10; index++ {
			// Created newest first, so the order comes from the sort, not the input.
			name := fmt.Sprintf("tier-%d-chunk-%02d", tierIndex, index)
			chunk := newTestChunk(name, tier.priority, tier.retry)
			chunk.CreationTimestamp = metav1.NewTime(base.Add(time.Duration(10-index) * time.Minute))
			chunks = append(chunks, chunk)
		}
	}
	for tierIndex := range tiers {
		for index := 9; index >= 0; index-- {
			want = append(want, fmt.Sprintf("tier-%d-chunk-%02d", tierIndex, index))
		}
	}

	// Same creation time: ties are broken by name.
	tieB := newTestChunk("tie-b", 1, 0)
	tieA := newTestChunk("tie-a", 1, 0)
	tieA.CreationTimestamp = metav1.NewTime(base)
	tieB.CreationTimestamp = metav1.NewTime(base)
	// A retried chunk sorts by its completion time, not its creation time.
	retried := newTestChunk("retried", 1, 0)
	retried.CreationTimestamp = metav1.NewTime(base.Add(-time.Hour))
	completed := metav1.NewTime(base.Add(time.Minute))
	retried.Status.CompletionTime = &completed
	chunks = append(chunks, tieB, retried, tieA)
	want = append(want, "tie-a", "tie-b", "retried")

	assigned := newTestChunk("assigned", 10, 0)
	assigned.Status.HandlerName = "other-runner"
	running := newTestChunk("running", 10, 0)
	running.Status.Phase = v1alpha1.ChunkPhaseRunning
	chunks = append(chunks, assigned, running)
	runner, _ := newTestRunner(t, 1, chunks, nil)

	defer func(window int) { pendingShuffleWindow = window }(pendingShuffleWindow)
	pendingShuffleWindow = 1
	pending, err := runner.getPendingList()
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(pending))
	for _, chunk := range pending {
		got = append(got, chunk.Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got order\n%v\nwant\n%v", got, want)
	}
}

func TestGetPendingListShufflesOnlyWithinWindows(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	defer func(window int) { pendingShuffleWindow = window }(pendingShuffleWindow)
	pendingShuffleWindow = 5
	var chunks []*v1alpha1.Chunk
	for index := 0; index < 20; index++ {
		chunk := newTestChunk(fmt.Sprintf("chunk-%02d", index), 0, 0)
		chunk.CreationTimestamp = metav1.NewTime(base.Add(time.Duration(index) * time.Second))
		chunks = append(chunks, chunk)
	}
	runner, _ := newTestRunner(t, 1, chunks, nil)
	sequences := make(map[string]bool)
	for attempt := 0; attempt < 20; attempt++ {
		pending, err := runner.getPendingList()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 20 {
			t.Fatalf("attempt %d: got %d chunks, want 20", attempt, len(pending))
		}
		var first []string
		for position, chunk := range pending {
			var index int
			if _, err := fmt.Sscanf(chunk.Name, "chunk-%02d", &index); err != nil {
				t.Fatal(err)
			}
			if index/5 != position/5 {
				t.Fatalf("attempt %d: %s at position %d left its window", attempt, chunk.Name, position)
			}
			if position < 5 {
				first = append(first, chunk.Name)
			}
		}
		sequences[strings.Join(first, ",")] = true
	}
	if len(sequences) < 2 {
		t.Fatal("first window order did not vary across 20 calls")
	}
}

func TestWaitForPartialChunkBacksOff(t *testing.T) {
	defer func(interval time.Duration) { partialWaitMaxInterval = interval }(partialWaitMaxInterval)
	partialWaitMaxInterval = 4 * time.Second

	previous := newTestChunk("A", 0, 0)
	previous.Status.Phase = v1alpha1.ChunkPhaseRunning
	chunk := newTestChunk("B", 0, 0)
	chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
	chunk.Spec.Sha256PartialPreviousName = previous.Name
	runner, client := newTestRunner(t, 1, []*v1alpha1.Chunk{previous, chunk}, nil)
	runner.updateDuration = time.Hour
	if _, err := client.TaskV1alpha1().Chunks().UpdateStatus(context.Background(), func() *v1alpha1.Chunk {
		owned := chunk.DeepCopy()
		owned.Status.HandlerName = runner.handlerName
		return owned
	}(), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	local := chunk.DeepCopy()
	local.Status.HandlerName = runner.handlerName
	current := newState(local)

	var mut sync.Mutex
	polls := 0
	client.PrependReactor("get", "chunks", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.(k8stesting.GetAction).GetName() == previous.Name {
			mut.Lock()
			polls++
			mut.Unlock()
		}
		return false, nil, nil
	})

	file, err := os.CreateTemp(t.TempDir(), "chunk-")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	done := make(chan struct{})
	go func() {
		runner.waitForPartialChunk(current, ioswmr.NewSWMR(file), nil)
		close(done)
	}()

	// Polls at 0s, 1s, 3s, 7s with the backoff, against 8 with a fixed 1s sleep.
	time.Sleep(7500 * time.Millisecond)
	mut.Lock()
	got := polls
	mut.Unlock()
	if got < 3 || got > 5 {
		t.Errorf("got %d polls of the previous chunk in 7.5s, want 3-5", got)
	}

	if err := client.TaskV1alpha1().Chunks().Delete(context.Background(), previous.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("waiter did not exit after the previous chunk was deleted")
	}
}

type callRecorder struct {
	mut     sync.Mutex
	names   []string
	objects []runtime.Object
}

func trackStatusUpdates(client *fake.Clientset, resource string, conflicts map[string]bool) *callRecorder {
	recorder := &callRecorder{}
	client.PrependReactor("update", resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
		update := action.(k8stesting.UpdateAction)
		if update.GetSubresource() != "status" {
			return false, nil, nil
		}
		name := update.GetObject().(metav1.Object).GetName()
		recorder.mut.Lock()
		recorder.names = append(recorder.names, name)
		recorder.objects = append(recorder.objects, update.GetObject().DeepCopyObject())
		recorder.mut.Unlock()
		if conflicts[name] {
			return true, nil, apierrors.NewConflict(v1alpha1.Resource(resource), name, errors.New("already claimed"))
		}
		return false, nil, nil
	})
	return recorder
}

func (recorder *callRecorder) snapshot() []string {
	recorder.mut.Lock()
	defer recorder.mut.Unlock()
	return append([]string(nil), recorder.names...)
}

func heldCallbacks(t *testing.T) (func(*v1alpha1.Chunk), <-chan string) {
	t.Helper()
	names := make(chan string, 20)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	return func(chunk *v1alpha1.Chunk) {
		names <- chunk.Name
		<-release
	}, names
}

func expectCallbacks(t *testing.T, names <-chan string, count int) {
	t.Helper()
	seen := make(map[string]bool)
	for index := 0; index < count; index++ {
		select {
		case name := <-names:
			if seen[name] {
				t.Errorf("duplicate callback for %s", name)
			}
			seen[name] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("got %d callbacks, want %d", index, count)
		}
	}
	select {
	case name := <-names:
		t.Errorf("unexpected extra callback for %s", name)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestHandlePendingUnmarksConflicts(t *testing.T) {
	for _, concurrency := range []int{10, 4} {
		t.Run(fmt.Sprintf("concurrency-%d", concurrency), func(t *testing.T) {
			var chunks []*v1alpha1.Chunk
			for index := 0; index < 10; index++ {
				chunks = append(chunks, newTestChunk(fmt.Sprintf("chunk-%d", index), 0, 0))
			}
			runner, client := newTestRunner(t, concurrency, chunks, nil)
			conflicts := map[string]bool{"chunk-0": true, "chunk-1": true, "chunk-2": true}
			updates := trackStatusUpdates(client, "chunks", conflicts)
			callback, names := heldCallbacks(t)
			stats, err := runner.handlePending(context.Background(), chunks, callback)
			if err != nil {
				t.Fatal(err)
			}
			want := min(concurrency, 7)
			if stats.conflicts != 3 || stats.acquired != want {
				t.Errorf("got stats %+v, want conflicts=3 acquired=%d", stats, want)
			}
			if got := len(updates.snapshot()); got != want+3 {
				t.Errorf("got %d chunk updates, want %d", got, want+3)
			}
			for name := range conflicts {
				if !runner.markRecord(name) {
					t.Errorf("conflicting chunk %s stayed marked", name)
				}
			}
			expectCallbacks(t, names, want)
		})
	}
}

func TestHandlePendingRejectsStaleSnapshot(t *testing.T) {
	chunks := []*v1alpha1.Chunk{
		newTestChunk("assigned", 0, 0),
		newTestChunk("deleted", 0, 0),
		newTestChunk("pending", 0, 0),
	}
	runner, client := newTestRunner(t, 3, chunks, nil)
	snapshot, err := runner.getPendingList()
	if err != nil {
		t.Fatal(err)
	}
	assigned := chunks[0].DeepCopy()
	assigned.Status.HandlerName = "other"
	indexer := runner.chunkInformer.Informer().GetIndexer()
	if err := indexer.Update(assigned); err != nil {
		t.Fatal(err)
	}
	if err := indexer.Delete(chunks[1]); err != nil {
		t.Fatal(err)
	}
	latest := chunks[2].DeepCopy()
	latest.ResourceVersion = "new-version"
	latest.Status.Retry = 2
	if err := indexer.Update(latest); err != nil {
		t.Fatal(err)
	}
	updates := trackStatusUpdates(client, "chunks", nil)
	callback, names := heldCallbacks(t)
	stats, err := runner.handlePending(context.Background(), snapshot, callback)
	if err != nil {
		t.Fatal(err)
	}
	if stats.stale != 2 || stats.acquired != 1 {
		t.Errorf("got stats %+v, want stale=2 acquired=1", stats)
	}
	for _, name := range updates.snapshot() {
		if name != "pending" {
			t.Errorf("stale chunk %s received a status update", name)
		}
	}
	updated, err := client.TaskV1alpha1().Chunks().Get(context.Background(), latest.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if updated.ResourceVersion != latest.ResourceVersion || updated.Status.Retry != latest.Status.Retry {
		t.Errorf("claim used old snapshot: version=%s retry=%d", updated.ResourceVersion, updated.Status.Retry)
	}
	if latest.Status.HandlerName != "" || latest.Status.Phase != v1alpha1.ChunkPhasePending {
		t.Error("claim mutated the informer cache object")
	}
	expectCallbacks(t, names, 1)
}

func TestHandlePendingDeduplicatesExpiredBearerReset(t *testing.T) {
	for _, phase := range []v1alpha1.BearerPhase{v1alpha1.BearerPhaseSucceeded, v1alpha1.BearerPhaseRunning} {
		t.Run(string(phase), func(t *testing.T) {
			bearer := &v1alpha1.Bearer{
				ObjectMeta: metav1.ObjectMeta{Name: "expired"},
				Status: v1alpha1.BearerStatus{
					Phase: phase,
					TokenInfo: &v1alpha1.BearerTokenInfo{
						IssuedAt:  metav1.NewTime(time.Now().Add(-2 * time.Hour)),
						ExpiresIn: 3600,
					},
				},
			}
			var chunks []*v1alpha1.Chunk
			for index := 0; index < 3; index++ {
				chunk := newTestChunk(fmt.Sprintf("chunk-%d", index), 0, 0)
				chunk.Spec.BearerName = bearer.Name
				chunks = append(chunks, chunk)
			}
			runner, client := newTestRunner(t, 3, chunks, []*v1alpha1.Bearer{bearer})
			chunkUpdates := trackStatusUpdates(client, "chunks", nil)
			bearerUpdates := trackStatusUpdates(client, "bearers", nil)
			callback, names := heldCallbacks(t)
			stats, err := runner.handlePending(context.Background(), chunks, callback)
			if !errors.Is(err, ErrNoPendingChunk) {
				t.Errorf("got error %v, want ErrNoPendingChunk", err)
			}
			if stats.skipped != 3 || stats.acquired != 0 {
				t.Errorf("got stats %+v, want skipped=3 acquired=0", stats)
			}
			want := 0
			if phase == v1alpha1.BearerPhaseSucceeded {
				want = 1
			}
			if got := len(bearerUpdates.snapshot()); got != want {
				t.Errorf("expired %s bearer reset %d times, want %d", phase, got, want)
			}
			if got := len(chunkUpdates.snapshot()); got != 0 {
				t.Errorf("got %d chunk updates with expired bearer, want 0", got)
			}
			expectCallbacks(t, names, 0)
		})
	}
}

func TestHandlePendingFillsOnlyFreeSlots(t *testing.T) {
	var chunks []*v1alpha1.Chunk
	for index := 0; index < 10; index++ {
		chunks = append(chunks, newTestChunk(fmt.Sprintf("chunk-%d", index), 0, 0))
	}
	runner, client := newTestRunner(t, 4, chunks, nil)
	updates := trackStatusUpdates(client, "chunks", nil)
	callback, names := heldCallbacks(t)
	stats, err := runner.handlePending(context.Background(), chunks, callback)
	if err != nil {
		t.Fatal(err)
	}
	if stats.acquired != 4 || stats.free != 4 || stats.pending != 10 {
		t.Errorf("got stats %+v, want acquired=4 free=4 pending=10", stats)
	}
	if got := len(runner.concurrencySem); got != 4 {
		t.Errorf("got %d held slots, want 4", got)
	}
	if got := len(updates.snapshot()); got != 4 {
		t.Errorf("got %d chunk updates, want 4", got)
	}
	expectCallbacks(t, names, 4)
}

func TestHandlePendingSkipsBearerWithoutToken(t *testing.T) {
	chunk := newTestChunk("pending", 0, 0)
	chunk.Spec.BearerName = "not-ready"
	bearer := &v1alpha1.Bearer{ObjectMeta: metav1.ObjectMeta{Name: chunk.Spec.BearerName}}
	runner, client := newTestRunner(t, 1, []*v1alpha1.Chunk{chunk}, []*v1alpha1.Bearer{bearer})
	updates := trackStatusUpdates(client, "chunks", nil)
	callback, names := heldCallbacks(t)
	stats, err := runner.handlePending(context.Background(), []*v1alpha1.Chunk{chunk}, callback)
	if !errors.Is(err, ErrNoPendingChunk) {
		t.Errorf("got error %v, want ErrNoPendingChunk", err)
	}
	if stats.skipped != 1 || stats.acquired != 0 {
		t.Errorf("got stats %+v, want skipped=1 acquired=0", stats)
	}
	if got := len(updates.snapshot()); got != 0 {
		t.Errorf("got %d chunk updates without bearer token, want 0", got)
	}
	expectCallbacks(t, names, 0)
}

func TestHandlePendingSkipsOnlyPendingPredecessor(t *testing.T) {
	for _, phase := range []v1alpha1.ChunkPhase{v1alpha1.ChunkPhasePending, "", v1alpha1.ChunkPhaseRunning} {
		t.Run(string(phase), func(t *testing.T) {
			chunk := newTestChunk("B", 0, 0)
			chunk.Spec.Sha256PartialPreviousName = "A"
			chunks := []*v1alpha1.Chunk{chunk}
			if phase != "" {
				previous := newTestChunk("A", 0, 0)
				previous.Status.Phase = phase
				chunks = append(chunks, previous)
			}
			runner, client := newTestRunner(t, 1, chunks, nil)
			updates := trackStatusUpdates(client, "chunks", nil)
			callback, names := heldCallbacks(t)
			stats, err := runner.handlePending(context.Background(), []*v1alpha1.Chunk{chunk}, callback)
			want := 1
			if phase == v1alpha1.ChunkPhasePending {
				want = 0
				if !errors.Is(err, ErrNoPendingChunk) {
					t.Errorf("got error %v, want ErrNoPendingChunk", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if stats.acquired != want || stats.skipped != 1-want {
				t.Errorf("got stats %+v, want acquired=%d skipped=%d", stats, want, 1-want)
			}
			if got := len(updates.snapshot()); got != want {
				t.Errorf("got %d chunk updates with predecessor phase %q, want %d", got, phase, want)
			}
			expectCallbacks(t, names, want)
		})
	}
}

func TestHandlePendingSlotReleaseSignalsWorker(t *testing.T) {
	chunk := newTestChunk("pending", 0, 0)
	runner, _ := newTestRunner(t, 1, []*v1alpha1.Chunk{chunk}, nil)
	names := make(chan string, 2)
	stats, err := runner.handlePending(context.Background(), []*v1alpha1.Chunk{chunk}, func(chunk *v1alpha1.Chunk) {
		names <- chunk.Name
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.acquired != 1 {
		t.Errorf("got stats %+v, want acquired=1", stats)
	}
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for len(runner.concurrencySem) != 0 || len(runner.signal) != 1 {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("slot release did not wake worker: slots=%d signals=%d", len(runner.concurrencySem), len(runner.signal))
		}
	}
	expectCallbacks(t, names, 1)
}

func newTestDataChunk(name string) *v1alpha1.Chunk {
	chunk := newTestChunk(name, 0, 0)
	chunk.Spec.Destination = []v1alpha1.ChunkHTTP{{Request: v1alpha1.ChunkHTTPRequest{Method: "PUT", URL: "http://dest/" + name}}}
	return chunk
}

func TestHandlePendingRunsLightChunksWhileDataSlotsAreFull(t *testing.T) {
	data := newTestDataChunk("data")
	token := newTestChunk("bearer:token", 0, 0)
	head := newTestChunk("blob:head:b", 0, 0)
	chunks := []*v1alpha1.Chunk{data, token, head}
	runner, client := newTestRunnerWithLight(t, 1, 1, chunks, nil)
	// Every data slot is taken by a long transfer.
	runner.concurrencySem <- struct{}{}
	updates := trackStatusUpdates(client, "chunks", nil)
	callback, names := heldCallbacks(t)

	if runner.slotsFull() {
		t.Fatal("slotsFull with a free light slot")
	}
	stats, err := runner.handlePending(context.Background(), chunks, callback)
	if err != nil {
		t.Fatal(err)
	}
	if stats.acquired != 1 || stats.free != 1 {
		t.Errorf("got stats %+v, want acquired=1 free=1", stats)
	}
	got := updates.snapshot()
	if len(got) != 1 || got[0] == data.Name {
		t.Errorf("acquired %v, want one chunk without a destination", got)
	}
	if len(runner.concurrencySem) != 1 || len(runner.lightSem) != 1 {
		t.Errorf("got data slots %d, light slots %d, want 1 and 1", len(runner.concurrencySem), len(runner.lightSem))
	}
	if !runner.slotsFull() {
		t.Error("slotsFull is false with both kinds of slot taken")
	}
	expectCallbacks(t, names, 1)
}

func TestHandlePendingKeepsLightChunksOutOfDataSlots(t *testing.T) {
	chunks := []*v1alpha1.Chunk{newTestChunk("light-0", 0, 0), newTestChunk("light-1", 0, 0), newTestDataChunk("data-0"), newTestDataChunk("data-1")}
	runner, _ := newTestRunnerWithLight(t, 1, 1, chunks, nil)
	release := make(chan struct{})
	acquired := make(chan string, 4)
	stats, err := runner.handlePending(context.Background(), chunks, func(chunk *v1alpha1.Chunk) {
		acquired <- chunk.Name
		<-release
	})
	if err != nil {
		t.Fatal(err)
	}
	if stats.acquired != 2 {
		t.Errorf("got stats %+v, want acquired=2", stats)
	}
	var light, data int
	for index := 0; index < 2; index++ {
		select {
		case name := <-acquired:
			if strings.HasPrefix(name, "light") {
				light++
			} else {
				data++
			}
		case <-time.After(2 * time.Second):
			t.Fatal("callbacks did not run")
		}
	}
	if light != 1 || data != 1 {
		t.Errorf("acquired %d light and %d data chunks, want one of each", light, data)
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for len(runner.concurrencySem) != 0 || len(runner.lightSem) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("slots not released: data=%d light=%d", len(runner.concurrencySem), len(runner.lightSem))
		}
		time.Sleep(time.Millisecond)
	}
}

func TestOnlyProgressChanged(t *testing.T) {
	base := v1alpha1.ChunkStatus{
		HandlerName:           "runner-test",
		Phase:                 v1alpha1.ChunkPhaseRunning,
		Progress:              10,
		SourceProgress:        10,
		DestinationProgresses: []int64{10},
	}
	tests := []struct {
		name   string
		change func(*v1alpha1.ChunkStatus)
		want   bool
	}{
		{name: "nothing", change: func(*v1alpha1.ChunkStatus) {}, want: true},
		{name: "progress", change: func(s *v1alpha1.ChunkStatus) {
			s.Progress, s.SourceProgress, s.DestinationProgresses = 20, 30, []int64{20}
		}, want: true},
		{name: "phase", change: func(s *v1alpha1.ChunkStatus) { s.Phase = v1alpha1.ChunkPhaseSucceeded }},
		{name: "etags", change: func(s *v1alpha1.ChunkStatus) { s.Etags = []string{"etag"} }},
		{name: "source response", change: func(s *v1alpha1.ChunkStatus) {
			s.SourceResponse = &v1alpha1.ChunkHTTPResponse{StatusCode: 200}
		}},
		{name: "handler", change: func(s *v1alpha1.ChunkStatus) { s.HandlerName = "" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prev := base.DeepCopy()
			cur := base.DeepCopy()
			tt.change(cur)
			if got := onlyProgressChanged(prev, cur); got != tt.want {
				t.Errorf("got %t, want %t", got, tt.want)
			}
			if !reflect.DeepEqual(prev, base.DeepCopy()) {
				t.Error("prev was modified")
			}
		})
	}
}

func TestProgressUpdaterHoldsBackProgressButNotOtherChanges(t *testing.T) {
	chunk := newTestChunk("running", 0, 0)
	chunk.Status.HandlerName = "runner-test"
	chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
	runner, client := newTestRunner(t, 1, []*v1alpha1.Chunk{chunk}, nil)
	runner.updateDuration = 10 * time.Millisecond
	runner.SetProgressUpdateDuration(400 * time.Millisecond)
	updates := trackStatusUpdates(client, "chunks", nil)
	current := newState(chunk)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	source := newReadCount(ctx, strings.NewReader(strings.Repeat("x", 1<<20)))
	var destinations []*swmrCount
	stop := sync.OnceFunc(runner.startProgressUpdater(ctx, cancel, current, &source, &destinations))
	defer stop()

	// Keep the progress moving on every tick.
	moving, stopMoving := context.WithCancel(ctx)
	defer stopMoving()
	go func() {
		buf := make([]byte, 16)
		for moving.Err() == nil {
			source.Read(buf)
			time.Sleep(2 * time.Millisecond)
		}
	}()

	time.Sleep(200 * time.Millisecond)
	if n := len(updates.snapshot()); n != 1 {
		t.Fatalf("got %d status writes in 200ms of moving progress, want only the first", n)
	}

	current.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
		ss.Status.Etags = []string{"etag"}
		return ss
	})
	time.Sleep(100 * time.Millisecond)
	if n := len(updates.snapshot()); n != 2 {
		t.Fatalf("got %d status writes after the etags changed, want 2", n)
	}

	// The progress goes out once the window has passed.
	time.Sleep(500 * time.Millisecond)
	if n := len(updates.snapshot()); n < 3 {
		t.Fatalf("got %d status writes after the progress window, want at least 3", n)
	}

	// The last write carries the latest progress, however recent the one before.
	stopMoving()
	before := len(updates.snapshot())
	stop()
	// The last write happens on the updater's goroutine.
	for deadline := time.Now().Add(time.Second); len(updates.snapshot()) == before && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	updates.mut.Lock()
	defer updates.mut.Unlock()
	if len(updates.objects) != before+1 {
		t.Fatalf("got %d writes on stop, want 1", len(updates.objects)-before)
	}
	last := updates.objects[len(updates.objects)-1].(*v1alpha1.Chunk)
	if last.Status.SourceProgress != source.Count() {
		t.Errorf("last write has progress %d, want %d", last.Status.SourceProgress, source.Count())
	}
}

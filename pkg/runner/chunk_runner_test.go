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
		if err := runner.assignedInformer.Informer().GetIndexer().Add(chunk); err != nil {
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
	if err := runner.assignedInformer.Informer().GetIndexer().Replace(nil, ""); err != nil {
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

func newTestDataChunk(name string) *v1alpha1.Chunk {
	chunk := newTestChunk(name, 0, 0)
	chunk.Spec.Destination = []v1alpha1.ChunkHTTP{{Request: v1alpha1.ChunkHTTPRequest{Method: "PUT", URL: "http://dest/" + name}}}
	return chunk
}

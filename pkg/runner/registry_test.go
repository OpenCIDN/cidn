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
	"errors"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
)

// A heartbeat the apiserver does not answer drops the client's connections: the
// next one would wait on the same dead connection. One it answers does not.
func TestRegistryReconnectsAfterAHeartbeatGetsNoAnswer(t *testing.T) {
	client := fake.NewSimpleClientset()
	g := newRegistry("runner-test", client, time.Second, 1, 0)
	closed := 0
	g.closeConnections = func() { closed++ }
	var fail error
	client.PrependReactor("*", "runners", func(clienttesting.Action) (bool, runtime.Object, error) {
		if fail != nil {
			return true, nil, fail
		}
		return false, nil, nil
	})

	fail = apierrors.NewForbidden(schema.GroupResource{Resource: "runners"}, "runner-test", errors.New("no"))
	g.beat(context.Background())
	if closed != 0 {
		t.Errorf("reconnected after the apiserver answered")
	}
	fail = context.DeadlineExceeded
	g.beat(context.Background())
	if closed != 1 {
		t.Errorf("reconnected %d times after a heartbeat got no answer, want 1", closed)
	}
}

// Each heartbeat has a deadline, so a request that hangs does not stop the next.
func TestRegistryBoundsEachHeartbeat(t *testing.T) {
	client := fake.NewSimpleClientset()
	g := newRegistry("runner-test", client, time.Hour, 1, 0)
	if got := g.heartbeatTimeout(); got != maxHeartbeatTimeout {
		t.Errorf("timeout %s, want %s", got, maxHeartbeatTimeout)
	}
	var deadline bool
	client.PrependReactor("*", "runners", func(clienttesting.Action) (bool, runtime.Object, error) {
		return false, nil, nil
	})
	ctx := &deadlineSpy{Context: context.Background(), seen: &deadline}
	g.beat(ctx)
	if !deadline {
		t.Error("heartbeat ran without a deadline")
	}
}

type deadlineSpy struct {
	context.Context
	seen *bool
}

func (d *deadlineSpy) Value(key any) any { return d.Context.Value(key) }

// Deadline is asked of the parent by context.WithTimeout.
func (d *deadlineSpy) Deadline() (time.Time, bool) {
	*d.seen = true
	return d.Context.Deadline()
}

// A runner deletes only the Runner it registered, not one a runner of the same
// name registered since.
func TestRegistryRemovesOnlyItsOwnRunner(t *testing.T) {
	client := fake.NewSimpleClientset(&v1alpha1.Runner{ObjectMeta: metav1.ObjectMeta{Name: "runner-test", UID: "uid-1"}})
	g := newRegistry("runner-test", client, time.Second, 1, 0)
	g.remove(context.Background())
	for _, action := range client.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatal("deleted a Runner it never registered")
		}
	}

	g.beat(context.Background())
	var uid *types.UID
	client.PrependReactor("delete", "runners", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if p := action.(clienttesting.DeleteAction).GetDeleteOptions().Preconditions; p != nil {
			uid = p.UID
		}
		return false, nil, nil
	})
	g.remove(context.Background())
	if uid == nil || *uid != "uid-1" {
		t.Errorf("deleted with UID precondition %v, want uid-1", uid)
	}
}

// The runner reads the bearers its chunks need, not every bearer, and reads one
// again only after a while.
func TestRunnerReadsBearersOnDemand(t *testing.T) {
	bearer := &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "b"},
		Status: v1alpha1.BearerStatus{
			Phase:     v1alpha1.BearerPhaseSucceeded,
			TokenInfo: &v1alpha1.BearerTokenInfo{Token: "t", IssuedAt: metav1.Now(), ExpiresIn: 3600},
		},
	}
	runner, client := newTestRunner(t, 1, nil, []*v1alpha1.Bearer{bearer})
	gets := 0
	client.PrependReactor("get", "bearers", func(clienttesting.Action) (bool, runtime.Object, error) {
		gets++
		return false, nil, nil
	})
	for i := 0; i < 3; i++ {
		chunk := newTestChunk("c", 0, 0)
		chunk.Spec.BearerName = "b"
		if err := runner.tryAddBearer(context.Background(), chunk); err != nil {
			t.Fatal(err)
		}
		if got := chunk.Spec.Source.Request.Headers["Authorization"]; got != "Bearer t" {
			t.Fatalf("Authorization %q", got)
		}
	}
	if gets != 1 {
		t.Errorf("read the bearer %d times, want once", gets)
	}
}

func newTestBearer(token string, age time.Duration) *v1alpha1.Bearer {
	return &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "b"},
		Status: v1alpha1.BearerStatus{
			Phase:     v1alpha1.BearerPhaseSucceeded,
			TokenInfo: &v1alpha1.BearerTokenInfo{Token: token, IssuedAt: metav1.NewTime(time.Now().Add(-age)), ExpiresIn: 300},
		},
	}
}

// A bearer the apiserver does not hand over leaves the chunk waiting, not failed.
func TestRunnerWaitsWhenItCannotReadABearer(t *testing.T) {
	runner, client := newTestRunner(t, 1, nil, []*v1alpha1.Bearer{newTestBearer("t", 0)})
	client.PrependReactor("get", "bearers", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, context.DeadlineExceeded
	})
	chunk := newTestChunk("c", 0, 0)
	chunk.Spec.BearerName = "b"
	if err := runner.tryAddBearer(context.Background(), chunk); !errors.Is(err, ErrBearerNotReady) {
		t.Errorf("err = %v, want the chunk to wait for the bearer", err)
	}
}

// A bearer read a while ago is read again before its token is taken as expiring:
// a controller may have fetched a new one since, which the runner must not reset.
func TestRunnerRereadsACachedBearerBeforeResettingIt(t *testing.T) {
	runner, client := newTestRunner(t, 1, nil, []*v1alpha1.Bearer{newTestBearer("new", 0)})
	runner.bearers.put(newTestBearer("old", 250*time.Second), time.Now())
	chunk := newTestChunk("c", 0, 0)
	chunk.Spec.BearerName = "b"
	if err := runner.tryAddBearer(context.Background(), chunk); err != nil {
		t.Fatal(err)
	}
	if got := chunk.Spec.Source.Request.Headers["Authorization"]; got != "Bearer new" {
		t.Errorf("Authorization %q, want the new token", got)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "update" {
			t.Errorf("reset a bearer with a new token: %v", action)
		}
	}
}

// A reset that meets a newer token, as after a conflict, leaves the bearer alone.
func TestRunnerDoesNotResetABearerThatGotANewToken(t *testing.T) {
	runner, client := newTestRunner(t, 1, nil, []*v1alpha1.Bearer{newTestBearer("new", 0)})
	conflicted := false
	client.PrependReactor("update", "bearers", func(clienttesting.Action) (bool, runtime.Object, error) {
		if !conflicted {
			conflicted = true
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "bearers"}, "b", errors.New("changed"))
		}
		return false, nil, nil
	})
	if err := runner.resetBearer(context.Background(), newTestBearer("old", 290*time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := client.TaskV1alpha1().Bearers().Get(context.Background(), "b", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1alpha1.BearerPhaseSucceeded {
		t.Errorf("phase %s, want the bearer with a new token left Succeeded", got.Status.Phase)
	}
}

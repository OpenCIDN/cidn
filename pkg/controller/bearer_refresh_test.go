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
	"encoding/json"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func newTestSucceededBearer(name string, age time.Duration, expiresIn int64) *v1alpha1.Bearer {
	return &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: v1alpha1.BearerStatus{
			Phase:       v1alpha1.BearerPhaseSucceeded,
			HandlerName: testHandlerName,
			TokenInfo: &v1alpha1.BearerTokenInfo{
				Token:     "token",
				ExpiresIn: expiresIn,
				IssuedAt:  metav1.NewTime(time.Now().Add(-age)),
			},
		},
	}
}

func newTestBearerChunk(name, bearerName string, phase v1alpha1.ChunkPhase, retryable bool) *v1alpha1.Chunk {
	return &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.ChunkSpec{BearerName: bearerName},
		Status:     v1alpha1.ChunkStatus{Phase: phase, Retryable: retryable},
	}
}

func runReleaseBearer(t *testing.T, bearer *v1alpha1.Bearer, objects ...runtime.Object) *fake.Clientset {
	t.Helper()
	client, factory := newTestInformers(t, append([]runtime.Object{bearer}, objects...)...)
	c := NewReleaseBearerController(testHandlerName, client, factory)
	t.Cleanup(c.workqueue.ShutDown)
	c.lastSeen[bearer.Name] = time.Now()
	c.handler(context.Background(), bearer.Name)
	return client
}

func TestReleaseBearerRefreshesAnExpiringBearerInUse(t *testing.T) {
	for _, tc := range []struct {
		name  string
		age   time.Duration
		chunk *v1alpha1.Chunk
	}{
		{"pending chunk, 3/4 of the lifetime", 240 * time.Second, newTestBearerChunk("c", "b", v1alpha1.ChunkPhasePending, false)},
		{"running chunk, expired", 400 * time.Second, newTestBearerChunk("c", "b", v1alpha1.ChunkPhaseRunning, false)},
		{"retryable failed chunk, expired", 400 * time.Second, newTestBearerChunk("c", "b", v1alpha1.ChunkPhaseFailed, true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bearer := newTestSucceededBearer("b", tc.age, 300)
			client := runReleaseBearer(t, bearer, tc.chunk)
			got, err := client.TaskV1alpha1().Bearers().Get(context.Background(), "b", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("bearer in use was deleted: %v", err)
			}
			if got.Status.Phase != v1alpha1.BearerPhasePending || got.Status.HandlerName != "" {
				t.Errorf("got phase %q handler %q, want Pending and no handler", got.Status.Phase, got.Status.HandlerName)
			}
			if got.Status.TokenInfo == nil || got.Status.TokenInfo.Token != "token" {
				t.Errorf("refresh dropped the current token: %+v", got.Status.TokenInfo)
			}
		})
	}
}

func TestReleaseBearerDeletesAnExpiredBearerNoLongerInUse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		objects []runtime.Object
	}{
		{"no chunk", nil},
		{"failed chunk", []runtime.Object{newTestBearerChunk("c", "b", v1alpha1.ChunkPhaseFailed, false)}},
		{"succeeded chunk", []runtime.Object{newTestBearerChunk("c", "b", v1alpha1.ChunkPhaseSucceeded, false)}},
		{"chunk of another bearer", []runtime.Object{newTestBearerChunk("c", "other", v1alpha1.ChunkPhasePending, false)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := runReleaseBearer(t, newTestSucceededBearer("b", 400*time.Second, 300), tc.objects...)
			_, err := client.TaskV1alpha1().Bearers().Get(context.Background(), "b", metav1.GetOptions{})
			if !apierrors.IsNotFound(err) {
				t.Errorf("got %v, want the expired bearer deleted", err)
			}
		})
	}
}

func TestReleaseBearerLeavesAFreshBearerAlone(t *testing.T) {
	for _, tc := range []struct {
		name string
		age  time.Duration
		obj  []runtime.Object
	}{
		{"in use, before 3/4 of the lifetime", 100 * time.Second, []runtime.Object{newTestBearerChunk("c", "b", v1alpha1.ChunkPhasePending, false)}},
		{"not in use, not yet expired", 240 * time.Second, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := runReleaseBearer(t, newTestSucceededBearer("b", tc.age, 300), tc.obj...)
			got, err := client.TaskV1alpha1().Bearers().Get(context.Background(), "b", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if got.Status.Phase != v1alpha1.BearerPhaseSucceeded {
				t.Errorf("got phase %q, want Succeeded", got.Status.Phase)
			}
		})
	}
}

func TestBearerFromChunkTakesIssuedAtFromCompletion(t *testing.T) {
	created := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	completed := time.Now().Truncate(time.Second)
	body, err := json.Marshal(map[string]any{"token": "t", "expires_in": 300})
	if err != nil {
		t.Fatal(err)
	}
	bearer := &v1alpha1.Bearer{
		ObjectMeta: metav1.ObjectMeta{Name: "b"},
		Status:     v1alpha1.BearerStatus{Phase: v1alpha1.BearerPhaseRunning, HandlerName: testHandlerName},
	}
	completion := metav1.NewTime(completed)
	chunk := &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{Name: buildBearerChunkName("b"), CreationTimestamp: metav1.NewTime(created)},
		Status: v1alpha1.ChunkStatus{
			Phase:          v1alpha1.ChunkPhaseSucceeded,
			ResponseBody:   body,
			CompletionTime: &completion,
		},
	}
	client, factory := newTestInformers(t, bearer, chunk)
	c := NewBearerFromChunkController(testHandlerName, client, factory)
	t.Cleanup(c.workqueue.ShutDown)
	c.handler(context.Background(), "b")

	got, err := client.TaskV1alpha1().Bearers().Get(context.Background(), "b", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.TokenInfo == nil {
		t.Fatalf("bearer has no token info: %+v", got.Status)
	}
	if issued := got.Status.TokenInfo.IssuedAt.Time; !issued.Equal(completed) {
		t.Errorf("got IssuedAt %s, want the chunk's completion %s, not its creation %s", issued, completed, created)
	}
}

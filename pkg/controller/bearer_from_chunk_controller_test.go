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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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

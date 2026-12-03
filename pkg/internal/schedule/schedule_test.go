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

package schedule

import (
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func newTestChunk(name string, priority, retry int64) *v1alpha1.Chunk {
	return &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.ChunkSpec{Priority: priority},
		Status:     v1alpha1.ChunkStatus{Phase: v1alpha1.ChunkPhasePending, Retry: retry},
	}
}

func names(chunks []*v1alpha1.Chunk) []string {
	out := make([]string, 0, len(chunks))
	for _, chunk := range chunks {
		out = append(out, chunk.Name)
	}
	return out
}

func TestSortPendingTieredOldestFirst(t *testing.T) {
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

	SortPending(chunks, 1)
	if got := names(chunks); !reflect.DeepEqual(got, want) {
		t.Fatalf("got order\n%v\nwant\n%v", got, want)
	}
}

func TestSortPendingShufflesOnlyWithinWindows(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sequences := make(map[string]bool)
	for attempt := 0; attempt < 20; attempt++ {
		var chunks []*v1alpha1.Chunk
		for index := 0; index < 20; index++ {
			chunk := newTestChunk(fmt.Sprintf("chunk-%02d", index), 0, 0)
			chunk.CreationTimestamp = metav1.NewTime(base.Add(time.Duration(index) * time.Second))
			chunks = append(chunks, chunk)
		}
		SortPending(chunks, 5)
		var first []string
		for position, chunk := range chunks {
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

func TestCapacityDefaultsLightChunksToSharedSlots(t *testing.T) {
	runner := &v1alpha1.Runner{Status: v1alpha1.RunnerStatus{Capacity: map[string]int64{v1alpha1.RunnerCapacityChunks: 3}}}
	if chunks, light, shared := Capacity(runner); chunks != 3 || light != 0 || !shared {
		t.Errorf("got %d %d %v, want 3 0 shared", chunks, light, shared)
	}
	runner.Status.Capacity[v1alpha1.RunnerCapacityLightChunks] = 8
	if chunks, light, shared := Capacity(runner); chunks != 3 || light != 8 || shared {
		t.Errorf("got %d %d %v, want 3 8 apart", chunks, light, shared)
	}
}

func TestThrottledUntil(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		code       int
		retryAfter string
		want       time.Duration
		throttled  bool
	}{
		{503, "", 0, false},
		{429, "", ThrottleDefault, true},
		{429, "120", 2 * time.Minute, true},
		{429, "1", ThrottleMin, true},
		{429, "86400", ThrottleMax, true},
		{429, now.Add(3 * time.Minute).Format(http.TimeFormat), 3 * time.Minute, true},
	}
	for _, tt := range tests {
		until, ok := ThrottledUntil(tt.code, tt.retryAfter, now)
		if ok != tt.throttled || (ok && until.Sub(now) != tt.want) {
			t.Errorf("ThrottledUntil(%d, %q) = %v %v, want %v %v", tt.code, tt.retryAfter, until.Sub(now), ok, tt.want, tt.throttled)
		}
	}
}

func TestHosts(t *testing.T) {
	chunk := &v1alpha1.Chunk{Spec: v1alpha1.ChunkSpec{
		Source: v1alpha1.ChunkHTTP{Request: v1alpha1.ChunkHTTPRequest{URL: "https://src.example/a"}},
		Destination: []v1alpha1.ChunkHTTP{
			{Request: v1alpha1.ChunkHTTPRequest{URL: "https://dst.example/1"}},
			{Request: v1alpha1.ChunkHTTPRequest{URL: "https://dst.example/2"}},
		},
	}}
	if got := Hosts(chunk); !slices.Equal(got, []string{"src.example", "dst.example"}) {
		t.Errorf("Hosts = %v", got)
	}
}

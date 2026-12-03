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

// Package schedule holds the chunk ordering, eligibility and capacity rules the
// controller assigns chunks to runners by, and the runner orders its assigned chunks by.
package schedule

import (
	"math/rand"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	listers "github.com/OpenCIDN/cidn/pkg/listers/task/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// IsLight reports whether a chunk only asks its source, like a bearer token or a HEAD probe.
func IsLight(chunk *v1alpha1.Chunk) bool {
	return len(chunk.Spec.Destination) == 0
}

// IsUnassignedPending reports whether a chunk waits in the queue with nobody holding it.
func IsUnassignedPending(chunk *v1alpha1.Chunk) bool {
	return chunk.Status.HandlerName == "" && chunk.Status.Phase == v1alpha1.ChunkPhasePending
}

// QueueTime is when a chunk joined the pending queue: its last completion
// for a retried chunk, else its creation.
func QueueTime(chunk *v1alpha1.Chunk) time.Time {
	if chunk.Status.CompletionTime != nil {
		return chunk.Status.CompletionTime.Time
	}
	return chunk.CreationTimestamp.Time
}

// SortPending orders chunks by priority descending, retry ascending and oldest
// first, then shuffles them only within windows of each tier. A small window
// spreads runners over the head of the queue without letting new chunks overtake
// old ones, so a blob's parts still run roughly in order.
func SortPending(chunks []*v1alpha1.Chunk, window int) {
	sort.Slice(chunks, func(i, j int) bool {
		a := chunks[i]
		b := chunks[j]
		if a.Spec.Priority != b.Spec.Priority {
			return a.Spec.Priority > b.Spec.Priority
		}
		if a.Status.Retry != b.Status.Retry {
			return a.Status.Retry < b.Status.Retry
		}
		atime, btime := QueueTime(a), QueueTime(b)
		if !atime.Equal(btime) {
			return atime.Before(btime)
		}
		return a.Name < b.Name
	})

	window = max(window, 1)
	for start := 0; start < len(chunks); {
		end := start + 1
		for end < len(chunks) &&
			chunks[end].Spec.Priority == chunks[start].Spec.Priority &&
			chunks[end].Status.Retry == chunks[start].Status.Retry {
			end++
		}
		for from := start; from < end; from += window {
			part := chunks[from:min(from+window, end)]
			rand.Shuffle(len(part), func(left, right int) {
				part[left], part[right] = part[right], part[left]
			})
		}
		start = end
	}
}

// BearerState tells whether a chunk's bearer lets it start.
type BearerState int

const (
	// BearerUsable means the chunk can start: no bearer, a usable token, or a failed
	// bearer the chunk itself reports.
	BearerUsable BearerState = iota
	// BearerNoToken means the bearer has no token yet.
	BearerNoToken
	// BearerExpired means the bearer's token has expired.
	BearerExpired
)

// CheckBearer tells whether the chunk using the bearer can start now.
// A nil bearer, as for a chunk without one or a bearer not found, is usable.
func CheckBearer(bearer *v1alpha1.Bearer, now time.Time) BearerState {
	if bearer == nil || bearer.Status.Phase == v1alpha1.BearerPhaseFailed {
		return BearerUsable
	}
	if bearer.Status.TokenInfo == nil {
		return BearerNoToken
	}
	expiresIn := bearer.Status.TokenInfo.ExpiresIn
	issuedAt := bearer.Status.TokenInfo.IssuedAt.Time
	if expiresIn > 0 && !issuedAt.IsZero() && now.Sub(issuedAt) >= time.Duration(expiresIn)*time.Second {
		return BearerExpired
	}
	return BearerUsable
}

// PredecessorState tells whether the chunk whose partial sha256 a chunk continues lets it start.
type PredecessorState int

const (
	// PredecessorReady means the chunk can start.
	PredecessorReady PredecessorState = iota
	// PredecessorPending means the previous chunk has not started yet.
	PredecessorPending
	// PredecessorUnknown means the previous chunk could not be read.
	PredecessorUnknown
)

// CheckPredecessor tells whether the chunk can start with respect to its sha256 predecessor.
func CheckPredecessor(chunk *v1alpha1.Chunk, chunkLister listers.ChunkLister) PredecessorState {
	prev := chunk.Spec.Sha256PartialPreviousName
	if prev == "" || prev == "-" {
		return PredecessorReady
	}
	pchunk, err := chunkLister.Get(prev)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return PredecessorReady
		}
		return PredecessorUnknown
	}
	if pchunk.Status.Phase == v1alpha1.ChunkPhasePending {
		return PredecessorPending
	}
	return PredecessorReady
}

// RunnerTimeout is how long a runner counts as alive after its last heartbeat.
var RunnerTimeout = 40 * time.Second

// Capacity returns how many chunks with and without a destination the runner
// runs at once; shared means the latter take the slots of the former.
func Capacity(runner *v1alpha1.Runner) (chunks, light int64, shared bool) {
	chunks = runner.Status.Capacity[v1alpha1.RunnerCapacityChunks]
	light = runner.Status.Capacity[v1alpha1.RunnerCapacityLightChunks]
	return chunks, light, light <= 0
}

// Bandwidth returns the bytes per second the runner can download, or 0 if unknown.
func Bandwidth(runner *v1alpha1.Runner) int64 {
	return runner.Status.Capacity[v1alpha1.RunnerCapacityBandwidth]
}

// RunnerAlive reports whether the runner sent a heartbeat recently.
func RunnerAlive(runner *v1alpha1.Runner, now time.Time) bool {
	return now.Sub(runner.Status.HeartbeatTime.Time) <= RunnerTimeout
}

// HoldsSlot reports whether a chunk assigned to a runner takes one of its slots.
// A chunk done with its transfer that only waits for its predecessor's sha256 does not.
func HoldsSlot(chunk *v1alpha1.Chunk) bool {
	switch chunk.Status.Phase {
	case v1alpha1.ChunkPhasePending, v1alpha1.ChunkPhaseUnknown:
		return true
	case v1alpha1.ChunkPhaseRunning:
		prev := chunk.Spec.Sha256PartialPreviousName
		waiting := prev != "" && prev != "-" &&
			chunk.Spec.Total > 0 && chunk.Status.Progress >= chunk.Spec.Total
		return !waiting
	}
	return false
}

// URLHost returns the host of a URL, or "" if it has none.
func URLHost(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Host
}

// SourceHost returns the host a chunk downloads from.
func SourceHost(chunk *v1alpha1.Chunk) string {
	return URLHost(chunk.Spec.Source.Request.URL)
}

// Hosts returns the hosts a chunk talks to: its source, then its destinations.
func Hosts(chunk *v1alpha1.Chunk) []string {
	hosts := make([]string, 0, 1+len(chunk.Spec.Destination))
	if h := SourceHost(chunk); h != "" {
		hosts = append(hosts, h)
	}
	for _, dest := range chunk.Spec.Destination {
		if h := URLHost(dest.Request.URL); h != "" && !slices.Contains(hosts, h) {
			hosts = append(hosts, h)
		}
	}
	return hosts
}

var (
	// ThrottleDefault is how long a runner stays off a host that throttled it without saying for how long.
	ThrottleDefault = time.Minute
	// ThrottleMin and ThrottleMax bound the time a host's Retry-After keeps a runner off it.
	ThrottleMin = 10 * time.Second
	ThrottleMax = 10 * time.Minute
)

// ThrottledUntil tells whether a response throttles the runner that got it,
// and until when, from its status code and Retry-After header.
func ThrottledUntil(statusCode int, retryAfter string, now time.Time) (time.Time, bool) {
	if statusCode != http.StatusTooManyRequests {
		return time.Time{}, false
	}
	wait := ThrottleDefault
	if retryAfter != "" {
		if secs, err := strconv.Atoi(retryAfter); err == nil {
			wait = time.Duration(secs) * time.Second
		} else if at, err := http.ParseTime(retryAfter); err == nil {
			wait = at.Sub(now)
		}
	}
	return now.Add(min(max(wait, ThrottleMin), ThrottleMax)), true
}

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

// Package schedule holds the chunk ordering, eligibility and capacity rules the
// controller assigns chunks to runners by, and the runner orders its assigned chunks by.
package schedule

import (
	"container/heap"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"slices"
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

// pendingBefore is the queue order: priority descending, retry ascending, then
// oldest first, then by name.
func pendingBefore(a, b *v1alpha1.Chunk) bool {
	if a.Spec.Priority != b.Spec.Priority {
		return a.Spec.Priority > b.Spec.Priority
	}
	if a.Status.Retry != b.Status.Retry {
		return a.Status.Retry < b.Status.Retry
	}
	return queuedBefore(a, b)
}

// sameTier reports whether two chunks share a priority and a retry count.
func sameTier(a, b *v1alpha1.Chunk) bool {
	return a.Spec.Priority == b.Spec.Priority && a.Status.Retry == b.Status.Retry
}

// SortPending orders chunks by priority descending, retry ascending and oldest
// first, then shuffles them only within windows of each tier. A small window
// spreads runners over the head of the queue without letting new chunks overtake
// old ones, so a blob's parts still run roughly in order.
func SortPending(chunks []*v1alpha1.Chunk, window int) {
	q := NewPendingQueue(slices.Clone(chunks), window)
	for i := range chunks {
		chunks[i] = q.Next()
	}
}

// PendingQueue hands out chunks in the order SortPending sorts them in, one
// window at a time. Building it is linear and each chunk taken costs a log, so a
// pass that fills a few free slots from a long queue does not sort all of it.
type PendingQueue struct {
	heap     chunkHeap
	window   int
	sameTier func(a, b *v1alpha1.Chunk) bool
	buf      []*v1alpha1.Chunk
}

// NewPendingQueue makes a queue of the chunks. It takes the slice over.
func NewPendingQueue(chunks []*v1alpha1.Chunk, window int) *PendingQueue {
	return newQueue(chunks, pendingBefore, sameTier, window)
}

// NewOldestFirstQueue makes a queue of the chunks that hands out the one waiting
// longest first, whatever its priority. It takes the slice over.
func NewOldestFirstQueue(chunks []*v1alpha1.Chunk) *PendingQueue {
	return newQueue(chunks, queuedBefore, nil, 1)
}

func newQueue(chunks []*v1alpha1.Chunk, less, sameTier func(a, b *v1alpha1.Chunk) bool, window int) *PendingQueue {
	q := &PendingQueue{heap: chunkHeap{chunks: chunks, less: less}, window: max(window, 1), sameTier: sameTier}
	heap.Init(&q.heap)
	return q
}

// Len returns the number of chunks left.
func (q *PendingQueue) Len() int {
	return len(q.buf) + q.heap.Len()
}

// Next returns the next chunk, or nil once the queue is empty.
func (q *PendingQueue) Next() *v1alpha1.Chunk {
	if len(q.buf) == 0 {
		q.fill()
		if len(q.buf) == 0 {
			return nil
		}
	}
	chunk := q.buf[0]
	q.buf = q.buf[1:]
	return chunk
}

// fill takes the next window: at most window chunks of the tier of the first,
// shuffled. Windows start where a tier starts, as in SortPending.
func (q *PendingQueue) fill() {
	if q.heap.Len() == 0 {
		return
	}
	first := heap.Pop(&q.heap).(*v1alpha1.Chunk)
	buf := []*v1alpha1.Chunk{first}
	for len(buf) < q.window && q.heap.Len() > 0 && q.sameTier(q.heap.chunks[0], first) {
		buf = append(buf, heap.Pop(&q.heap).(*v1alpha1.Chunk))
	}
	rand.Shuffle(len(buf), func(i, j int) { buf[i], buf[j] = buf[j], buf[i] })
	q.buf = buf
}

// queuedBefore orders chunks by the time they joined the queue, then by name.
func queuedBefore(a, b *v1alpha1.Chunk) bool {
	atime, btime := QueueTime(a), QueueTime(b)
	if !atime.Equal(btime) {
		return atime.Before(btime)
	}
	return a.Name < b.Name
}

type chunkHeap struct {
	chunks []*v1alpha1.Chunk
	less   func(a, b *v1alpha1.Chunk) bool
}

func (h chunkHeap) Len() int           { return len(h.chunks) }
func (h chunkHeap) Less(i, j int) bool { return h.less(h.chunks[i], h.chunks[j]) }
func (h chunkHeap) Swap(i, j int)      { h.chunks[i], h.chunks[j] = h.chunks[j], h.chunks[i] }
func (h *chunkHeap) Push(x any)        { h.chunks = append(h.chunks, x.(*v1alpha1.Chunk)) }
func (h *chunkHeap) Pop() any {
	n := len(h.chunks)
	x := h.chunks[n-1]
	h.chunks[n-1] = nil
	h.chunks = h.chunks[:n-1]
	return x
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
	// PredecessorPending means the previous chunk waits in the queue, assigned to nobody.
	PredecessorPending
	// PredecessorUnknown means the previous chunk could not be read.
	PredecessorUnknown
)

// CheckPredecessor tells whether the chunk can start with respect to its sha256
// predecessor. A predecessor assigned to a runner counts as started: it is about
// to be, and the chunk, once transferred, waits for its sha256 without a slot, so
// starting it alongside cannot hold the predecessor up. Waiting for the
// predecessor to report Running instead would start a blob's parts one by one,
// each a round trip through the scheduler and a runner after the one before.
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
	if IsUnassignedPending(pchunk) {
		return PredecessorPending
	}
	return PredecessorReady
}

// RunnerTimeout is how long a runner counts as alive after a controller last saw
// its heartbeat change.
var RunnerTimeout = 40 * time.Second

// RunnerGCAfter is how long after its last heartbeat a runner that stopped
// reporting itself is deleted, and no longer shown.
var RunnerGCAfter = 2 * time.Hour

// MaxHeartbeatInterval is the longest a runner may wait between heartbeats: a
// third of RunnerTimeout, so a runner missing one or two still counts as alive.
func MaxHeartbeatInterval() time.Duration {
	return RunnerTimeout / 3
}

// CheckHeartbeatInterval tells whether a runner reporting itself every interval
// counts as alive between its heartbeats.
func CheckHeartbeatInterval(interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("heartbeat interval %s must be positive", interval)
	}
	if limit := MaxHeartbeatInterval(); interval > limit {
		return fmt.Errorf("heartbeat interval %s must be at most %s: a controller takes a runner silent for %s as gone and releases its chunks", interval, limit, RunnerTimeout)
	}
	return nil
}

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

// IsDownloading reports whether a runner is reading the chunk's source to transfer
// it: the chunk runs, has a destination, and has not read all of its source yet.
func IsDownloading(chunk *v1alpha1.Chunk) bool {
	if chunk.Status.Phase != v1alpha1.ChunkPhaseRunning || IsLight(chunk) {
		return false
	}
	return chunk.Spec.Total <= 0 || chunk.Status.SourceProgress < chunk.Spec.Total
}

// TakesBandwidth reports whether a chunk assigned to a runner takes the runner's
// download bandwidth: it has a destination, and the runner is about to read its
// source, or reads it.
func TakesBandwidth(chunk *v1alpha1.Chunk) bool {
	if IsLight(chunk) {
		return false
	}
	switch chunk.Status.Phase {
	case v1alpha1.ChunkPhasePending, v1alpha1.ChunkPhaseUnknown:
		return true
	}
	return IsDownloading(chunk)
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

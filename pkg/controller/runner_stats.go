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
	"net/http"
	"sync"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	"k8s.io/klog/v2"
)

var (
	// throughputWindow is how often the bytes counted from chunk progress become speeds.
	throughputWindow = 5 * time.Second
	// estimateTTL is how long a measured per-chunk speed is trusted. An older one is
	// forgotten, so a runner once measured slow gets chunks again to be measured anew.
	estimateTTL = 10 * time.Minute
)

// hostKey names what one runner does with one host.
type hostKey struct {
	runner string
	host   string
}

// hostStat is what the scheduler measured of one runner downloading from one host.
type hostStat struct {
	bytes int64   // downloaded since the last tick
	speed float64 // bytes per second, smoothed
	// perChunk is the speed one chunk got, measured while the runner had some running.
	perChunk   float64
	perChunkAt time.Time
	// throttledUntil keeps the runner off the host after the host answered 429.
	throttledUntil time.Time
}

// runnerStats measures each runner's download speed from each source host, and
// the hosts throttling it, from the chunk progress the scheduler already watches,
// so it costs no extra traffic and works with runners of any version.
type runnerStats struct {
	mu       sync.Mutex
	hosts    map[hostKey]*hostStat
	lastTick time.Time
}

func newRunnerStats(now time.Time) *runnerStats {
	return &runnerStats{
		hosts:    map[hostKey]*hostStat{},
		lastTick: now,
	}
}

func (s *runnerStats) stat(key hostKey) *hostStat {
	st := s.hosts[key]
	if st == nil {
		st = &hostStat{}
		s.hosts[key] = st
	}
	return st
}

// observe records the bytes a chunk update shows downloaded, and a 429 it failed with.
func (s *runnerStats) observe(old, chunk *v1alpha1.Chunk, now time.Time) {
	runner := chunk.Status.HandlerName
	if runner == "" || old == nil || old.Status.HandlerName != runner {
		return
	}
	host := schedule.SourceHost(chunk)
	if host == "" {
		return
	}
	key := hostKey{runner: runner, host: host}

	s.mu.Lock()
	defer s.mu.Unlock()
	if delta := chunk.Status.SourceProgress - old.Status.SourceProgress; delta > 0 {
		s.stat(key).bytes += delta
	}
	if chunk.Status.Phase == v1alpha1.ChunkPhaseFailed && old.Status.Phase != v1alpha1.ChunkPhaseFailed {
		if until, ok := throttledBy(chunk, now); ok {
			s.throttleLocked(key, until, now)
		}
	}
}

// throttledBy tells whether a chunk failed because its source throttled the runner,
// and until when. Runners record the 429 response on the chunk; older ones only
// leave it in the message of the failure condition.
func throttledBy(chunk *v1alpha1.Chunk, now time.Time) (time.Time, bool) {
	if resp := chunk.Status.SourceResponse; resp != nil {
		if until, ok := schedule.ThrottledUntil(resp.StatusCode, resp.Headers["retry-after"], now); ok {
			return until, true
		}
	}
	for _, cond := range chunk.Status.Conditions {
		if cond.Message == utils.RateLimitedMessage {
			return schedule.ThrottledUntil(http.StatusTooManyRequests, "", now)
		}
	}
	return time.Time{}, false
}

// throttle keeps the runner off the host until the given time.
func (s *runnerStats) throttle(runner, host string, until, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.throttleLocked(hostKey{runner: runner, host: host}, until, now)
}

func (s *runnerStats) throttleLocked(key hostKey, until, now time.Time) {
	st := s.stat(key)
	if !until.After(st.throttledUntil) {
		return
	}
	if !st.throttledUntil.After(now) {
		klog.Infof("Keeping runner %s off %s until %s: throttled", key.runner, key.host, until.Format(time.RFC3339))
	}
	st.throttledUntil = until
}

// tick turns the bytes counted since the last tick into speeds, once a window
// has passed. running is the number of chunks each runner runs against each host.
func (s *runnerStats) tick(now time.Time, running map[hostKey]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	elapsed := now.Sub(s.lastTick)
	if elapsed < throughputWindow {
		return
	}
	s.lastTick = now
	for key, st := range s.hosts {
		inst := float64(st.bytes) / elapsed.Seconds()
		st.bytes = 0
		if st.speed == 0 {
			st.speed = inst
		} else {
			st.speed = 0.5*inst + 0.5*st.speed
		}
		if st.speed < 1 {
			st.speed = 0
		}
		if n := running[key]; n > 0 && st.speed > 0 {
			st.perChunk = st.speed / float64(n)
			st.perChunkAt = now
		}
		if st.speed == 0 && running[key] == 0 &&
			!st.throttledUntil.After(now) && now.Sub(st.perChunkAt) > estimateTTL {
			delete(s.hosts, key)
		}
	}
}

// forget drops what was measured of a runner.
func (s *runnerStats) forget(runner string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key := range s.hosts {
		if key.runner == runner {
			delete(s.hosts, key)
		}
	}
}

// throttled reports whether any of the hosts throttles the runner now.
func (s *runnerStats) throttled(runner string, hosts []string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, host := range hosts {
		if st := s.hosts[hostKey{runner: runner, host: host}]; st != nil && st.throttledUntil.After(now) {
			return true
		}
	}
	return false
}

// ingress returns the runner's measured download speed over all hosts.
func (s *runnerStats) ingress(runner string) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var sum float64
	for key, st := range s.hosts {
		if key.runner == runner {
			sum += st.speed
		}
	}
	return sum
}

// perChunk returns the speed one chunk of the runner got from the host, if measured lately.
func (s *runnerStats) perChunk(runner, host string, now time.Time) (float64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.hosts[hostKey{runner: runner, host: host}]
	if st == nil || st.perChunk <= 0 || now.Sub(st.perChunkAt) > estimateTTL {
		return 0, false
	}
	return st.perChunk, true
}

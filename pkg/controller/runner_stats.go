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

package controller

import (
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	"k8s.io/klog/v2"
)

// estimateTTL is how long a reported per-chunk speed is trusted. An older one is
// forgotten, so a runner once slow with a host gets its chunks again to be tried anew.
var estimateTTL = 10 * time.Minute

// hostKey names what one runner does with one host.
type hostKey struct {
	runner string
	host   string
}

// hostStat is what the scheduler keeps of what one runner reported of one host.
type hostStat struct {
	// perChunk is the speed one chunk got from the host, while the runner downloaded some.
	perChunk   float64
	perChunkAt time.Time
	// sharedBy is the number of chunks perChunk was measured over.
	sharedBy int
	// throttledUntil keeps the runner off the host after the host answered 429.
	throttledUntil time.Time
}

// runnerStats keeps what the runners report in their heartbeats of each host: the
// speed one chunk got from it, and until when it throttles them. It keeps a speed
// past the heartbeat that reported it: a runner done with a host reports it no
// more, but how fast it was still tells where the host's next chunks should go.
// Only the scheduling pass uses it.
type runnerStats struct {
	hosts map[hostKey]*hostStat
}

func newRunnerStats() *runnerStats {
	return &runnerStats{hosts: map[hostKey]*hostStat{}}
}

func (s *runnerStats) stat(key hostKey) *hostStat {
	st := s.hosts[key]
	if st == nil {
		st = &hostStat{}
		s.hosts[key] = st
	}
	return st
}

// report records what the runner reports of its hosts. downloading is the number
// of chunks the runner downloads from each source host, as the scheduler's cache
// shows them, which share the host's speed. Light chunks and chunks done
// downloading do not: counting them would make a busy runner look slow.
func (s *runnerStats) report(runner *v1alpha1.Runner, downloading map[string]int, now time.Time) {
	for _, host := range runner.Status.Hosts {
		key := hostKey{runner: runner.Name, host: host.Host}
		if host.ThrottledUntil != nil && host.ThrottledUntil.After(now) {
			// The time is the runner's clock, which may be ahead: no host keeps a
			// runner off for longer than ThrottleMax from now.
			until := host.ThrottledUntil.Time
			if limit := now.Add(schedule.ThrottleMax); until.After(limit) {
				until = limit
			}
			s.throttle(key, until, now)
		}
		if n := downloading[host.Host]; n > 0 && host.Direction == v1alpha1.RunnerHostSource && host.Throughput > 0 {
			st := s.stat(key)
			st.perChunk = float64(host.Throughput) / float64(n)
			st.perChunkAt = now
			st.sharedBy = n
		}
	}
}

// throttle keeps the runner off the host until the given time.
func (s *runnerStats) throttle(key hostKey, until, now time.Time) {
	st := s.stat(key)
	if !until.After(st.throttledUntil) {
		return
	}
	if !st.throttledUntil.After(now) {
		klog.Infof("Keeping runner %s off %s until %s: throttled", key.runner, key.host, until.Format(time.RFC3339))
	}
	st.throttledUntil = until
}

// throttled reports whether any of the hosts throttles the runner.
func (s *runnerStats) throttled(runner string, hosts []string, now time.Time) bool {
	for _, host := range hosts {
		if st := s.hosts[hostKey{runner: runner, host: host}]; st != nil && st.throttledUntil.After(now) {
			return true
		}
	}
	return false
}

// perChunk returns the speed one chunk of the runner got from the host, if reported lately.
func (s *runnerStats) perChunk(runner, host string, now time.Time) (speed float64, sharedBy int, ok bool) {
	st := s.hosts[hostKey{runner: runner, host: host}]
	if st == nil || st.perChunk <= 0 || now.Sub(st.perChunkAt) > estimateTTL {
		return 0, 0, false
	}
	return st.perChunk, st.sharedBy, true
}

// expire forgets what is of no use any more.
func (s *runnerStats) expire(now time.Time) {
	for key, st := range s.hosts {
		if !st.throttledUntil.After(now) && now.Sub(st.perChunkAt) > estimateTTL {
			delete(s.hosts, key)
		}
	}
}

// forget drops what was reported of a runner.
func (s *runnerStats) forget(runner string) {
	for key := range s.hosts {
		if key.runner == runner {
			delete(s.hosts, key)
		}
	}
}

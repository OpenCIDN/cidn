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
	// heartbeat is the runner's heartbeat perChunk was measured from.
	heartbeat time.Time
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
//
// A heartbeat gives one speed per host, taken in the first pass that sees chunks
// downloading from the host: passes come many times between heartbeats, and the
// chunks that start in between did not share the speed the heartbeat reports.
// Divided by them, it would make the runner look slower with every chunk it
// starts, and its bandwidth look free while the next heartbeat is due.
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
			if st.heartbeat.Equal(runner.Status.HeartbeatTime.Time) {
				continue
			}
			st.perChunk = float64(host.Throughput) / float64(n)
			st.perChunkAt = now
			st.sharedBy = n
			st.heartbeat = runner.Status.HeartbeatTime.Time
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

// priors returns, by host, the speed one chunk got from it on average over the
// runners that reported one lately: what pickBySpeed expects of a runner that
// reported none.
func (s *runnerStats) priors(now time.Time) map[string]float64 {
	sums := map[string]float64{}
	counts := map[string]int{}
	for key, st := range s.hosts {
		if st.perChunk <= 0 || now.Sub(st.perChunkAt) > estimateTTL {
			continue
		}
		sums[key.host] += st.perChunk
		counts[key.host]++
	}
	for host, n := range counts {
		sums[host] /= float64(n)
	}
	return sums
}

// expected returns the speed the runner's n chunks downloading from the host are
// expected to get together: what each was expected to get when pickBySpeed gave
// it to the runner, as the one after the others. That is the speed a pass counts
// against the runner's bandwidth for each chunk it assigns, so the bandwidth fills
// up the same whether the chunks were assigned in one pass or in several. prior
// is what a runner that reported no speed with the host is expected to get, 0 if
// no runner reported one.
func (s *runnerStats) expected(runner, host string, n int, prior float64, now time.Time) float64 {
	perChunk, sharedBy, ok := s.perChunk(runner, host, now)
	if !ok {
		perChunk, sharedBy = prior, 1
	}
	var sum float64
	for held := 0; held < n; held++ {
		sum += chunkSpeed(perChunk, sharedBy, held)
	}
	return sum
}

// chunkSpeed is the speed a chunk downloading from a host is expected to get on
// a runner holding held chunks of the host already, whose chunks got perChunk
// each lately, measured over sharedBy chunks: the held chunks and it share the
// sharedBy*perChunk the runner got in all, and it gets no more than one got lately.
func chunkSpeed(perChunk float64, sharedBy, held int) float64 {
	return perChunk * min(1, float64(max(sharedBy, 1))/float64(held+1))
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

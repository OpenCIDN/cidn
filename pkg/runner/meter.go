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
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// hostIdleForget is how long an idle host stays in the report after it last transferred.
var hostIdleForget = time.Minute

type meterKey struct {
	host string
	dir  v1alpha1.RunnerHostDirection
}

type meterStat struct {
	bytes          int64   // transferred since the last sample
	speed          float64 // bytes per second, smoothed
	lastActive     time.Time
	throttledUntil time.Time
}

// meter measures how fast the runner transfers with each host, for its heartbeat.
type meter struct {
	mu         sync.Mutex
	stats      map[meterKey]*meterStat
	lastSample time.Time
	now        func() time.Time
}

func newMeter() *meter {
	return &meter{
		stats:      map[meterKey]*meterStat{},
		lastSample: time.Now(),
		now:        time.Now,
	}
}

// statLocked returns the stat of the key, made if missing. m.mu must be held.
func (m *meter) statLocked(key meterKey) *meterStat {
	st := m.stats[key]
	if st == nil {
		st = &meterStat{lastActive: m.now()}
		m.stats[key] = st
	}
	return st
}

// hostCounter counts the bytes transferred with one host into the meter.
// A nil hostCounter counts nothing.
type hostCounter struct {
	m   *meter
	key meterKey
}

// counter returns the counter of the bytes transferred with the host, or nil
// for no meter or no host.
func (m *meter) counter(host string, dir v1alpha1.RunnerHostDirection) *hostCounter {
	if m == nil || host == "" {
		return nil
	}
	return &hostCounter{m: m, key: meterKey{host: host, dir: dir}}
}

// add counts n bytes. The host is looked up each time, so bytes coming after it
// left the report as idle bring it back instead of being lost.
func (c *hostCounter) add(n int64) {
	if c == nil || n <= 0 {
		return
	}
	c.m.mu.Lock()
	defer c.m.mu.Unlock()
	c.m.statLocked(c.key).bytes += n
}

// throttle records that the host asked the runner to come back no sooner than until.
func (m *meter) throttle(host string, dir v1alpha1.RunnerHostDirection, until time.Time) {
	if m == nil || host == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.statLocked(meterKey{host: host, dir: dir})
	if until.After(st.throttledUntil) {
		st.throttledUntil = until
	}
}

// sample turns the bytes counted since the last sample into speeds, and returns
// the runner's throughput and its throttled and busiest hosts, at most
// v1alpha1.MaxRunnerHosts of them.
func (m *meter) sample() (v1alpha1.RunnerThroughput, []v1alpha1.RunnerHostStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	elapsed := now.Sub(m.lastSample).Seconds()
	m.lastSample = now

	var total v1alpha1.RunnerThroughput
	hosts := make([]v1alpha1.RunnerHostStatus, 0, len(m.stats))
	for key, st := range m.stats {
		if st.bytes > 0 {
			st.lastActive = now
		}
		if elapsed > 0 {
			st.speed = utils.SmoothRate(st.speed, float64(st.bytes)/elapsed)
			if st.speed < 1 {
				st.speed = 0
			}
		}
		st.bytes = 0
		throttled := st.throttledUntil.After(now)
		if st.speed == 0 && !throttled && now.Sub(st.lastActive) > hostIdleForget {
			delete(m.stats, key)
			continue
		}

		speed := int64(st.speed)
		if key.dir == v1alpha1.RunnerHostSource {
			total.Ingress += speed
		} else {
			total.Egress += speed
		}
		host := v1alpha1.RunnerHostStatus{
			Host:       key.host,
			Direction:  key.dir,
			Throughput: speed,
		}
		if throttled {
			until := metav1.NewTime(st.throttledUntil.Truncate(time.Second))
			host.ThrottledUntil = &until
		}
		hosts = append(hosts, host)
	}

	slices.SortFunc(hosts, func(a, b v1alpha1.RunnerHostStatus) int {
		if a.ThrottledUntil != nil && b.ThrottledUntil == nil {
			return -1
		}
		if a.ThrottledUntil == nil && b.ThrottledUntil != nil {
			return 1
		}
		if c := cmp.Compare(b.Throughput, a.Throughput); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Host, b.Host); c != 0 {
			return c
		}
		return cmp.Compare(a.Direction, b.Direction)
	})
	if len(hosts) > v1alpha1.MaxRunnerHosts {
		hosts = hosts[:v1alpha1.MaxRunnerHosts]
	}
	if len(hosts) == 0 {
		hosts = nil
	}
	return total, hosts
}

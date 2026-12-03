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

package runner

import (
	"cmp"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var (
	// maxReportedHosts bounds the hosts a heartbeat reports.
	maxReportedHosts = 32
	// hostIdleForget is how long an idle host stays in the report after its last transfer.
	hostIdleForget = time.Minute
)

type meterKey struct {
	host string
	dir  v1alpha1.RunnerHostDirection
}

type meterStat struct {
	bytes          atomic.Int64 // transferred since the last sample
	running        atomic.Int64
	speed          float64 // bytes per second, smoothed; guarded by meter.mu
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

func (m *meter) stat(host string, dir v1alpha1.RunnerHostDirection) *meterStat {
	key := meterKey{host: host, dir: dir}
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.stats[key]
	if st == nil {
		st = &meterStat{}
		m.stats[key] = st
	}
	st.lastActive = m.now()
	return st
}

// start counts a request to the host in flight until the returned func is called.
func (m *meter) start(host string, dir v1alpha1.RunnerHostDirection) func() {
	if m == nil || host == "" {
		return func() {}
	}
	st := m.stat(host, dir)
	st.running.Add(1)
	return sync.OnceFunc(func() {
		st.running.Add(-1)
		m.mu.Lock()
		st.lastActive = m.now()
		m.mu.Unlock()
	})
}

// reader counts the bytes read through r as transferred with the host.
func (m *meter) reader(r io.Reader, host string, dir v1alpha1.RunnerHostDirection) io.Reader {
	if m == nil || host == "" {
		return r
	}
	return &meteredReader{r: r, st: m.stat(host, dir)}
}

// throttle records that the host asked the runner to come back no sooner than until.
func (m *meter) throttle(host string, dir v1alpha1.RunnerHostDirection, until time.Time) {
	if m == nil || host == "" {
		return
	}
	st := m.stat(host, dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	if until.After(st.throttledUntil) {
		st.throttledUntil = until
	}
}

type meteredReader struct {
	r  io.Reader
	st *meterStat
}

func (r *meteredReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.st.bytes.Add(int64(n))
	}
	return n, err
}

// sample turns the bytes counted since the last sample into speeds, and returns
// the runner's throughput and its busiest and throttled hosts.
func (m *meter) sample() (v1alpha1.RunnerThroughput, []v1alpha1.RunnerHostStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	elapsed := now.Sub(m.lastSample).Seconds()
	m.lastSample = now

	var total v1alpha1.RunnerThroughput
	hosts := make([]v1alpha1.RunnerHostStatus, 0, len(m.stats))
	for key, st := range m.stats {
		bytes := st.bytes.Swap(0)
		if elapsed > 0 {
			inst := float64(bytes) / elapsed
			if st.speed == 0 {
				st.speed = inst
			} else {
				st.speed = 0.5*inst + 0.5*st.speed
			}
			if st.speed < 1 {
				st.speed = 0
			}
		}
		running := st.running.Load()
		throttled := st.throttledUntil.After(now)
		if running == 0 && st.speed == 0 && !throttled && now.Sub(st.lastActive) > hostIdleForget {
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
			Running:    running,
		}
		if throttled {
			until := metav1.NewTime(st.throttledUntil.Truncate(time.Second))
			host.ThrottledUntil = &until
		}
		hosts = append(hosts, host)
	}

	slices.SortFunc(hosts, func(a, b v1alpha1.RunnerHostStatus) int {
		if c := cmp.Compare(boolRank(b.ThrottledUntil != nil), boolRank(a.ThrottledUntil != nil)); c != 0 {
			return c
		}
		if c := cmp.Compare(b.Throughput, a.Throughput); c != 0 {
			return c
		}
		if c := cmp.Compare(b.Running, a.Running); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Host, b.Host); c != 0 {
			return c
		}
		return cmp.Compare(a.Direction, b.Direction)
	})
	if len(hosts) > maxReportedHosts {
		hosts = hosts[:maxReportedHosts]
	}
	if len(hosts) == 0 {
		hosts = nil
	}
	return total, hosts
}

func boolRank(b bool) int {
	if b {
		return 1
	}
	return 0
}

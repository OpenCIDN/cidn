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
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func newTestMeter(now *time.Time) *meter {
	m := newMeter()
	m.now = func() time.Time { return *now }
	m.lastSample = *now
	return m
}

func TestMeterReportsThroughputPerHost(t *testing.T) {
	now := time.Unix(1000, 0)
	m := newTestMeter(&now)

	done := m.start("src.example", v1alpha1.RunnerHostSource)
	io.Copy(io.Discard, m.reader(strings.NewReader(strings.Repeat("x", 4000)), "src.example", v1alpha1.RunnerHostSource))
	io.Copy(io.Discard, m.reader(strings.NewReader(strings.Repeat("x", 1000)), "dst.example", v1alpha1.RunnerHostDestination))
	now = now.Add(2 * time.Second)

	total, hosts := m.sample()
	if total.Ingress != 2000 || total.Egress != 500 {
		t.Errorf("throughput = %+v, want ingress 2000 egress 500", total)
	}
	want := []v1alpha1.RunnerHostStatus{
		{Host: "src.example", Direction: v1alpha1.RunnerHostSource, Throughput: 2000, Running: 1},
		{Host: "dst.example", Direction: v1alpha1.RunnerHostDestination, Throughput: 500},
	}
	if fmt.Sprint(hosts) != fmt.Sprint(want) {
		t.Errorf("hosts = %+v, want %+v", hosts, want)
	}

	// Idle hosts fade out, then leave the report.
	done()
	for i := 0; i < 20; i++ {
		now = now.Add(10 * time.Second)
		_, hosts = m.sample()
	}
	if len(hosts) != 0 {
		t.Errorf("hosts = %+v, want none once idle", hosts)
	}
}

func TestMeterReportsThrottledHostsFirstWithinTheLimit(t *testing.T) {
	now := time.Unix(1000, 0)
	m := newTestMeter(&now)
	for i := 0; i < maxReportedHosts+5; i++ {
		io.Copy(io.Discard, m.reader(strings.NewReader(strings.Repeat("x", 100+i)), fmt.Sprintf("h%02d.example", i), v1alpha1.RunnerHostSource))
	}
	m.throttle("limited.example", v1alpha1.RunnerHostSource, now.Add(time.Minute))
	now = now.Add(time.Second)

	_, hosts := m.sample()
	if len(hosts) != maxReportedHosts {
		t.Fatalf("reported %d hosts, want %d", len(hosts), maxReportedHosts)
	}
	if hosts[0].Host != "limited.example" || hosts[0].ThrottledUntil == nil {
		t.Errorf("first host = %+v, want the throttled one", hosts[0])
	}
	if hosts[1].Throughput < hosts[2].Throughput {
		t.Errorf("hosts not ordered by throughput: %+v", hosts[:3])
	}
}

func TestProcessMetersSourceAndDestination(t *testing.T) {
	content := testContent(50000)
	source := startSource(t, testSource{content: content, acceptRanges: true})
	destination := startDestination(t, "etag-0", nil)
	chunk := newFirstPartChunk(source, nil, destination)
	runner, client := newProcessRunner(t, chunk)
	now := time.Now()
	runner.meter.lastSample = now.Add(-time.Second)

	runProcess(runner, chunk)
	waitForResult(t, client, chunk.Name)

	total, hosts := runner.meter.sample()
	if total.Ingress <= 0 || total.Egress <= 0 {
		t.Errorf("throughput = %+v, want both directions measured", total)
	}
	got := map[v1alpha1.RunnerHostDirection]string{}
	for _, h := range hosts {
		got[h.Direction] = h.Host
		if h.Running != 0 {
			t.Errorf("host %s still has %d requests in flight", h.Host, h.Running)
		}
	}
	if got[v1alpha1.RunnerHostSource] != hostOf(t, source) || got[v1alpha1.RunnerHostDestination] != hostOf(t, destination.url) {
		t.Errorf("hosts = %+v, want the source and the destination", hosts)
	}
}

func TestProcessRecordsAThrottlingSource(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	chunk := newFirstPartChunk(server.URL+"/blob", nil)
	runner, client := newProcessRunner(t, chunk)

	runProcess(runner, chunk)
	waitForResult(t, client, chunk.Name)

	_, hosts := runner.meter.sample()
	if len(hosts) != 1 || hosts[0].ThrottledUntil == nil {
		t.Fatalf("hosts = %+v, want the source throttled", hosts)
	}
	if wait := time.Until(hosts[0].ThrottledUntil.Time); wait < time.Minute || wait > 2*time.Minute {
		t.Errorf("throttled for %v, want about the 120s Retry-After", wait)
	}
}

func TestRegistryReportsThroughputAndHosts(t *testing.T) {
	now := time.Unix(1000, 0)
	m := newTestMeter(&now)
	io.Copy(io.Discard, m.reader(strings.NewReader(strings.Repeat("x", 3000)), "src.example", v1alpha1.RunnerHostSource))
	now = now.Add(time.Second)

	client := fake.NewSimpleClientset()
	g := newRegistry("runner-test", client, time.Second, 1, 0)
	g.meter = m
	g.capacity[v1alpha1.RunnerCapacityBandwidth] = 1 << 20
	g.beat(context.Background())

	got, err := client.TaskV1alpha1().Runners().Get(context.Background(), "runner-test", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Throughput.Ingress != 3000 || len(got.Status.Hosts) != 1 || got.Status.Hosts[0].Host != "src.example" {
		t.Errorf("status = %+v, want ingress 3000 from src.example", got.Status)
	}
	if got.Status.Capacity[v1alpha1.RunnerCapacityBandwidth] != 1<<20 {
		t.Errorf("capacity = %v, want bandwidth 1Mi", got.Status.Capacity)
	}
}

func hostOf(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u.Host
}

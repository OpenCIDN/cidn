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

package webui

import (
	"cmp"
	"net/http"
	"slices"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
)

// blobNameAnnotation names the Blob a Chunk belongs to (controller.BlobNameAnnotationKey).
const blobNameAnnotation = v1alpha1.GroupName + "/blob-name"

// chunkState is what the Store remembers of every Chunk, shown or not,
// to measure runner throughput and to report source status codes on Blobs.
type chunkState struct {
	handler  string
	blob     string
	progress int64
	running  bool
	code     int
}

func chunkStateOf(chunk *v1alpha1.Chunk) chunkState {
	st := chunkState{
		handler:  chunk.Status.HandlerName,
		blob:     chunk.Annotations[blobNameAnnotation],
		progress: chunk.Status.Progress,
		running:  chunk.Status.Phase == v1alpha1.ChunkPhaseRunning,
	}
	if chunk.Status.SourceResponse != nil {
		st.code = chunk.Status.SourceResponse.StatusCode
	}
	return st
}

// errorStatus returns code if it is an HTTP error or redirect status, else 0.
func errorStatus(code int) int {
	if code >= http.StatusMultipleChoices {
		return code
	}
	return 0
}

// runnerStat is the live throughput of one runner.
type runnerStat struct {
	running int
	bytes   int64   // transferred since the last tick
	speed   float64 // bytes per second, smoothed
}

// maxRunnerHosts bounds the hosts of each runner sent to clients: the first of
// the up to v1alpha1.MaxRunnerHosts it reports, throttled and busiest first, are
// what fits in the runner's tooltip.
const maxRunnerHosts = 8

// RunnerHostFacet is what a runner does with one host, as reported to clients.
type RunnerHostFacet struct {
	Host      string `json:"host"`
	Upload    bool   `json:"upload,omitempty"`
	Speed     int64  `json:"speed,omitempty"`
	Throttled int64  `json:"throttled,omitempty"` // until, in Unix milliseconds
}

// runnerFacetOf returns what a Runner object reports, without the chunks the runner holds.
func runnerFacetOf(runner *v1alpha1.Runner) RunnerFacet {
	f := RunnerFacet{
		Name:          runner.Name,
		Phase:         string(runner.Status.Phase),
		Unschedulable: runner.Spec.Unschedulable,
		Capacity:      runner.Status.Capacity[v1alpha1.RunnerCapacityChunks],
		LightCapacity: runner.Status.Capacity[v1alpha1.RunnerCapacityLightChunks],
		Version:       runner.Status.Version,
		Bandwidth:     runner.Status.Capacity[v1alpha1.RunnerCapacityBandwidth],
		Upload:        runner.Status.Throughput.Egress,
		Speed:         runner.Status.Throughput.Ingress,
		Hosts:         hostFacets(runner.Status.Hosts),
	}
	if !runner.Status.HeartbeatTime.IsZero() {
		f.Heartbeat = runner.Status.HeartbeatTime.UnixMilli()
	}
	return f
}

func hostFacets(hosts []v1alpha1.RunnerHostStatus) []RunnerHostFacet {
	if len(hosts) == 0 {
		return nil
	}
	out := make([]RunnerHostFacet, 0, min(len(hosts), maxRunnerHosts))
	for _, h := range hosts[:min(len(hosts), maxRunnerHosts)] {
		f := RunnerHostFacet{
			Host:   h.Host,
			Upload: h.Direction == v1alpha1.RunnerHostDestination,
			Speed:  h.Throughput,
		}
		if h.ThrottledUntil != nil {
			f.Throttled = h.ThrottledUntil.UnixMilli()
		}
		out = append(out, f)
	}
	return out
}

// RunnerFacet is one runner as reported to clients: its Runner object, if it
// reports one, and its throughput measured from the chunks it holds.
// Runners too old to report themselves have no Phase.
type RunnerFacet struct {
	Name          string `json:"name"`
	Phase         string `json:"phase,omitempty"`
	Unschedulable bool   `json:"unschedulable,omitempty"`
	Capacity      int64  `json:"capacity,omitempty"`
	LightCapacity int64  `json:"lightCapacity,omitempty"`
	Version       string `json:"version,omitempty"`
	// Heartbeat is the last heartbeat in Unix milliseconds.
	Heartbeat int64 `json:"heartbeat,omitempty"`
	// Bandwidth is the bytes per second the runner can download, if it says.
	Bandwidth int64 `json:"bandwidth,omitempty"`
	// Upload is the bytes per second the runner reports uploading.
	Upload  int64             `json:"upload,omitempty"`
	Hosts   []RunnerHostFacet `json:"hosts,omitempty"`
	Running int               `json:"running"`
	// Speed is the download speed the runner reports, else the one measured from its chunks.
	Speed int64 `json:"speed"`
}

// ObserveRunner records a Runner object, or forgets the named runner when runner is nil.
// s.mu must not be held.
func (s *Store) ObserveRunner(name string, runner *v1alpha1.Runner) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if runner == nil {
		delete(s.reported, name)
	} else {
		s.reported[name] = runnerFacetOf(runner)
	}
	s.facetDirty = true
}

// ObserveChunk records the state of a Chunk; st is nil when it was deleted.
// s.mu must not be held.
func (s *Store) ObserveChunk(name string, st *chunkState) {
	s.mu.Lock()
	defer s.mu.Unlock()

	old, had := s.chunks[name]
	if had && old.running && old.handler != "" {
		s.runner(old.handler).running--
	}
	if st == nil {
		delete(s.chunks, name)
		return
	}
	if st.handler != "" {
		r := s.runner(st.handler)
		if st.running {
			r.running++
		}
		if had && old.handler == st.handler && st.progress > old.progress {
			r.bytes += st.progress - old.progress
		}
	}
	s.chunks[name] = *st

	if code := errorStatus(st.code); code != 0 && st.blob != "" && s.blobCodes[st.blob] != code {
		s.blobCodes[st.blob] = code
		if e := s.entries[blobID(st.blob)]; e != nil {
			ne := *e
			ne.StatusCode = code
			s.set(ne.ID, &ne)
		}
	}
}

func (s *Store) runner(name string) *runnerStat {
	r := s.runners[name]
	if r == nil {
		r = &runnerStat{}
		s.runners[name] = r
	}
	return r
}

// tickRunners turns the bytes counted since the last tick into speeds. s.mu must be held.
func (s *Store) tickRunners(now time.Time) {
	elapsed := now.Sub(s.lastTick).Seconds()
	s.lastTick = now
	if elapsed <= 0 || len(s.runners) == 0 {
		return
	}
	for name, r := range s.runners {
		inst := float64(r.bytes) / elapsed
		r.bytes = 0
		r.speed = utils.SmoothRate(r.speed, inst)
		if r.running <= 0 && r.speed < 1 {
			delete(s.runners, name)
		}
	}
	s.facetDirty = true
}

// runnerFacets returns the runners, with a Runner object or holding running
// chunks, sorted by name. s.mu must be held.
func (s *Store) runnerFacets() []RunnerFacet {
	out := make([]RunnerFacet, 0, max(len(s.runners), len(s.reported)))
	for _, f := range s.reported {
		reportsSpeed := f.Speed > 0 || f.Upload > 0
		if r := s.runners[f.Name]; r != nil {
			f.Running = max(r.running, 0)
			if !reportsSpeed {
				f.Speed = int64(r.speed)
			}
		}
		out = append(out, f)
	}
	for name, r := range s.runners {
		if _, ok := s.reported[name]; ok {
			continue
		}
		out = append(out, RunnerFacet{Name: name, Running: max(r.running, 0), Speed: int64(r.speed)})
	}
	slices.SortFunc(out, func(a, b RunnerFacet) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

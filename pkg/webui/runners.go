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
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
)

// blobNameAnnotation names the Blob a Chunk belongs to (controller.BlobNameAnnotationKey).
const blobNameAnnotation = v1alpha1.GroupName + "/blob-name"

// chunkState is what the Store remembers of every Chunk, shown or not,
// to measure runner load and throughput and to report source status codes on Blobs.
type chunkState struct {
	handler  string
	blob     string
	progress int64
	running  bool
	// pending is a chunk waiting to start; with a handler, one assigned to a runner.
	pending bool
	// light is a chunk without a destination, which takes a runner's light slot.
	light bool
	code  int
}

func chunkStateOf(chunk *v1alpha1.Chunk) chunkState {
	st := chunkState{
		handler:  chunk.Status.HandlerName,
		blob:     chunk.Annotations[blobNameAnnotation],
		progress: chunk.Status.Progress,
		running:  chunk.Status.Phase == v1alpha1.ChunkPhaseRunning,
		pending:  chunk.Status.Phase == v1alpha1.ChunkPhasePending,
		light:    schedule.IsLight(chunk),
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

// runnerStat is the live load and throughput of one runner, from the chunks it holds.
type runnerStat struct {
	running       int     // chunks running, light ones included
	light         int     // light chunks running
	assigned      int     // chunks assigned to the runner it did not start yet, light ones included
	assignedLight int     // light chunks assigned and not started
	bytes         int64   // transferred since the last tick
	speed         float64 // bytes per second, smoothed
}

// idle reports whether the runner holds nothing and transfers nothing.
func (r *runnerStat) idle() bool {
	return r.running <= 0 && r.assigned <= 0 && r.speed < 1
}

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
		Created:       unixOrZero(&runner.CreationTimestamp),
		Bandwidth:     runner.Status.Capacity[v1alpha1.RunnerCapacityBandwidth],
		Upload:        runner.Status.Throughput.Egress,
		Speed:         runner.Status.Throughput.Ingress,
		Hosts:         hostFacets(runner.Status.Hosts),
		Conditions:    conditionsToErrors(runner.Status.Conditions),
	}
	if !runner.Status.HeartbeatTime.IsZero() {
		f.Heartbeat = runner.Status.HeartbeatTime.UnixMilli()
	}
	return f
}

// hostFacets returns the hosts a runner reports, at most v1alpha1.MaxRunnerHosts:
// only clients listing the runners receive them.
func hostFacets(hosts []v1alpha1.RunnerHostStatus) []RunnerHostFacet {
	if len(hosts) == 0 {
		return nil
	}
	hosts = hosts[:min(len(hosts), v1alpha1.MaxRunnerHosts)]
	out := make([]RunnerHostFacet, 0, len(hosts))
	for _, h := range hosts {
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

// RunnerFacet is one runner as reported to clients listing the runners: its
// Runner object, if it reports one, and its load and throughput measured from
// the chunks it holds. Runners too old to report themselves have no Phase.
type RunnerFacet struct {
	Name          string `json:"name"`
	Phase         string `json:"phase,omitempty"`
	Unschedulable bool   `json:"unschedulable,omitempty"`
	// Capacity is the number of chunks with a destination the runner runs at once.
	Capacity int64 `json:"capacity,omitempty"`
	// LightCapacity is the number of chunks without a destination the runner runs
	// at once; 0 means they take the slots of Capacity.
	LightCapacity int64  `json:"lightCapacity,omitempty"`
	Version       string `json:"version,omitempty"`
	// Created is when the runner registered, in Unix seconds.
	Created int64 `json:"created,omitempty"`
	// Heartbeat is the last heartbeat in Unix milliseconds.
	Heartbeat int64 `json:"heartbeat,omitempty"`
	// Bandwidth is the bytes per second the runner can download, if it says.
	Bandwidth int64 `json:"bandwidth,omitempty"`
	// Upload is the bytes per second the runner reports uploading.
	Upload     int64             `json:"upload,omitempty"`
	Hosts      []RunnerHostFacet `json:"hosts,omitempty"`
	Conditions []string          `json:"conditions,omitempty"`
	// Running is the number of chunks the runner runs, Light of them without a destination.
	Running int `json:"running"`
	Light   int `json:"light,omitempty"`
	// Assigned is the number of chunks assigned to the runner it did not start yet,
	// AssignedLight of them without a destination.
	Assigned      int `json:"assigned,omitempty"`
	AssignedLight int `json:"assignedLight,omitempty"`
	// Speed is the download speed the runner reports, else the one measured from its chunks.
	Speed int64 `json:"speed"`
}

// RunnerSummary sums the runners up for clients that do not list them.
type RunnerSummary struct {
	Total   int `json:"total"`
	Running int `json:"running"`
	// Speed and Upload are the bytes per second downloaded and uploaded.
	Speed  int64 `json:"speed"`
	Upload int64 `json:"upload,omitempty"`
}

// ObserveRunner records a Runner object, or forgets the named runner when runner is nil.
// s.mu must not be held.
func (s *Store) ObserveRunner(name string, runner *v1alpha1.Runner) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if runner == nil {
		delete(s.reported, name)
	} else if f := runnerFacetOf(runner); f.expired(s.now()) {
		delete(s.reported, name)
	} else {
		s.reported[name] = f
	}
	s.touchRunners()
}

// expired reports whether the runner is Unknown and silent for longer than
// schedule.RunnerGCAfter: the controller deletes such a runner, and the WebUI
// stops showing it even before the deletion reaches it, or if it never does.
// It is timed by its last heartbeat, else by when it registered.
func (f *RunnerFacet) expired(now time.Time) bool {
	if f.Phase != string(v1alpha1.RunnerPhaseUnknown) {
		return false
	}
	var last time.Time
	switch {
	case f.Heartbeat != 0:
		last = time.UnixMilli(f.Heartbeat)
	case f.Created != 0:
		last = time.Unix(f.Created, 0)
	default:
		return false
	}
	return now.Sub(last) > schedule.RunnerGCAfter
}

// pruneRunners forgets the runners that expired. s.mu must be held.
func (s *Store) pruneRunners(now time.Time) {
	for name, f := range s.reported {
		if f.expired(now) {
			delete(s.reported, name)
			s.touchRunners()
		}
	}
}

// touchRunners marks what clients are told of the runners as changed. s.mu must be held.
// Of the facets only the summary follows the runners, so the others are not sent again.
func (s *Store) touchRunners() {
	s.summaryDirty = true
	s.runnersDirty = true
}

// ObserveChunk records the state of a Chunk; st is nil when it was deleted.
// s.mu must not be held.
func (s *Store) ObserveChunk(name string, st *chunkState) {
	s.mu.Lock()
	defer s.mu.Unlock()

	old, had := s.chunks[name]
	if had {
		s.countChunk(&old, -1)
	}
	if st == nil {
		delete(s.chunks, name)
		return
	}
	s.countChunk(st, 1)
	if st.handler != "" && had && old.handler == st.handler && st.progress > old.progress {
		s.runner(st.handler).bytes += st.progress - old.progress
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

// countChunk adds (sign = 1) or removes (sign = -1) a chunk from the load of the
// runner holding it. s.mu must be held.
func (s *Store) countChunk(st *chunkState, sign int) {
	if st.handler == "" || (!st.running && !st.pending) {
		return
	}
	r := s.runner(st.handler)
	if st.running {
		r.running += sign
		if st.light {
			r.light += sign
		}
	} else {
		r.assigned += sign
		if st.light {
			r.assignedLight += sign
		}
	}
	s.touchRunners()
}

func (s *Store) runner(name string) *runnerStat {
	r := s.runners[name]
	if r == nil {
		r = &runnerStat{}
		s.runners[name] = r
	}
	return r
}

// tickRunners turns the bytes counted since the last tick into speeds, and forgets
// the runners that expired. s.mu must be held.
func (s *Store) tickRunners(now time.Time) {
	s.pruneRunners(now)
	elapsed := now.Sub(s.lastTick).Seconds()
	s.lastTick = now
	if elapsed <= 0 || len(s.runners) == 0 {
		return
	}
	for name, r := range s.runners {
		inst := float64(r.bytes) / elapsed
		r.bytes = 0
		r.speed = utils.SmoothRate(r.speed, inst)
		if r.idle() {
			delete(s.runners, name)
		}
	}
	s.touchRunners()
}

// runnerFacets returns the runners, with a Runner object or holding chunks,
// sorted by name. s.mu must be held.
func (s *Store) runnerFacets() []RunnerFacet {
	out := make([]RunnerFacet, 0, max(len(s.runners), len(s.reported)))
	for _, f := range s.reported {
		reportsSpeed := f.Speed > 0 || f.Upload > 0
		if r := s.runners[f.Name]; r != nil {
			r.load(&f)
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
		f := RunnerFacet{Name: name, Speed: int64(r.speed)}
		r.load(&f)
		out = append(out, f)
	}
	slices.SortFunc(out, func(a, b RunnerFacet) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// load fills in the chunks the runner holds.
func (r *runnerStat) load(f *RunnerFacet) {
	f.Running = max(r.running, 0)
	f.Light = max(r.light, 0)
	f.Assigned = max(r.assigned, 0)
	f.AssignedLight = max(r.assignedLight, 0)
}

// runnerSummary sums the runners up. s.mu must be held.
func (s *Store) runnerSummary() RunnerSummary {
	sum := RunnerSummary{Total: len(s.reported)}
	for name, f := range s.reported {
		sum.Upload += f.Upload
		r := s.runners[name]
		if r != nil {
			sum.Running += max(r.running, 0)
		}
		switch {
		case f.Speed > 0 || f.Upload > 0:
			sum.Speed += f.Speed
		case r != nil:
			sum.Speed += int64(r.speed)
		}
	}
	for name, r := range s.runners {
		if _, ok := s.reported[name]; ok {
			continue
		}
		sum.Total++
		sum.Running += max(r.running, 0)
		sum.Speed += int64(r.speed)
	}
	return sum
}

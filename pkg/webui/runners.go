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

// RunnerFacet is the throughput of one runner as reported to clients.
type RunnerFacet struct {
	Name    string `json:"name"`
	Running int    `json:"running"`
	Speed   int64  `json:"speed"`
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
		if r.speed == 0 {
			r.speed = inst
		} else {
			r.speed = 0.5*inst + 0.5*r.speed
		}
		if r.running <= 0 && r.speed < 1 {
			delete(s.runners, name)
		}
	}
	s.facetDirty = true
}

// runnerFacets returns the runners sorted by name. s.mu must be held.
func (s *Store) runnerFacets() []RunnerFacet {
	out := make([]RunnerFacet, 0, len(s.runners))
	for name, r := range s.runners {
		out = append(out, RunnerFacet{Name: name, Running: max(r.running, 0), Speed: int64(r.speed)})
	}
	slices.SortFunc(out, func(a, b RunnerFacet) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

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
	"bufio"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

const (
	// snapshotChunk is the number of entries per SNAPSHOT event.
	snapshotChunk = 500
	// heartbeatInterval keeps idle streams alive through proxies.
	heartbeatInterval = 15 * time.Second
)

// writeTimeout is how long a write to a client may take. A client that stopped reading
// without closing its connection would otherwise hold its stream, its subscription and
// with them the informers for as long as the connection stays up.
var writeTimeout = 30 * time.Second

// waitingInterval is how often a client is told that the server still waits for the
// API server to list what it stores, which takes a while with much of it and for ever
// while the API server cannot be reached.
var waitingInterval = 3 * time.Second

// sseWriter writes Server-Sent Events into a buffered writer.
type sseWriter struct {
	w       *bufio.Writer
	flusher http.Flusher
	rc      *http.ResponseController
}

func (s *sseWriter) event(name string, data []byte) {
	s.w.WriteString("event: ")
	s.w.WriteString(name)
	s.w.WriteString("\ndata: ")
	s.w.Write(data)
	s.w.WriteString("\n\n")
}

// array writes an event whose data is a JSON array of already encoded items.
func (s *sseWriter) array(name string, items [][]byte) {
	s.w.WriteString("event: ")
	s.w.WriteString(name)
	s.w.WriteString("\ndata: [")
	for i, it := range items {
		if i > 0 {
			s.w.WriteByte(',')
		}
		s.w.Write(it)
	}
	s.w.WriteString("]\n\n")
}

// flush sends what was written since the last one. With nothing written it does
// nothing, so that a batch holding nothing for this client costs no empty frame.
func (s *sseWriter) flush() error {
	if s.w.Buffered() == 0 {
		return nil
	}
	// Not every ResponseWriter takes a deadline; one that does not is written to as before.
	_ = s.rc.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := s.w.Flush(); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

// facetsEvent is the per-client FACETS payload.
type facetsEvent struct {
	// Counts is the number of entries of each phase matching all conditions but the phase.
	Counts map[string]int `json:"counts"`
	// Matched is the number of entries matching the filter.
	Matched int `json:"matched"`
	// Global holds the facets of all entries. It is left out when they did not
	// change since the last event that had them.
	Global json.RawMessage `json:"global,omitempty"`
}

func (s *sseWriter) facets(sub *subscriber, global []byte) {
	ev := facetsEvent{
		Counts:  make(map[string]int, len(phases)),
		Matched: sub.matched(),
		Global:  global,
	}
	for i, n := range sub.counts {
		ev.Counts[phases[i]] = n
	}
	data, _ := json.Marshal(ev)
	s.event("FACETS", data)
}

// serveEvents streams the entries matching the filter in the query:
//
//	HELLO     sent first; the client must drop what it holds
//	WAITING   sent every few seconds for as long as the server waits for the API server
//	          before it has a snapshot
//	SNAPSHOT  JSON array of entries, possibly split over several events
//	READY     the snapshot is complete
//	UPSERT    JSON array of entries added or changed
//	REMOVE    JSON array of ids that were deleted or no longer match
//	FACETS    counts for the filter bar; the global facets only when they changed
//	SUMMARY   the runner summary of the global facets, when only it changed
//	RUNNERS   JSON array of every runner, sent with view=runners instead of entries:
//	          before READY, then whenever a runner changed
//	RESET     the client fell behind; the stream ends and it should reconnect
func (h *hub) serveEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	filter := ParseFilter(r.URL.Query())
	ctx := r.Context()

	run := h.acquire()
	defer h.release()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	out := &sseWriter{w: bufio.NewWriterSize(w, 32*1024), flusher: flusher, rc: http.NewResponseController(w)}
	out.w.WriteString("retry: 3000\n\n")
	out.event("HELLO", []byte(`{}`))
	if out.flush() != nil {
		return
	}

	waiting := time.NewTicker(waitingInterval)
	defer waiting.Stop()
	for synced := false; !synced; {
		select {
		case <-run.synced:
			synced = true
		case <-ctx.Done():
			return
		case <-waiting.C:
			out.event("WAITING", []byte(`{}`))
			if out.flush() != nil {
				return
			}
		}
	}
	waiting.Stop()

	sub, entries, global := run.store.Subscribe(filter)
	defer run.store.Unsubscribe(sub)

	items := make([][]byte, 0, min(len(entries), snapshotChunk))
	for i, e := range entries {
		data, _ := json.Marshal(e)
		items = append(items, data)
		if len(items) == snapshotChunk || i == len(entries)-1 {
			out.array("SNAPSHOT", items)
			items = items[:0]
			if out.flush() != nil {
				return
			}
		}
	}
	out.facets(sub, global)
	if filter.Runners {
		out.event("RUNNERS", sub.runners)
	}
	out.event("READY", []byte(strconv.Itoa(len(entries))))
	if out.flush() != nil {
		return
	}

	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()
	lastMatched := sub.matched()
	lastCounts := sub.counts
	global = nil // sent; from here on only when it changes
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.kick:
			out.event("RESET", []byte(`{}`))
			_ = out.flush()
			return
		case <-heartbeat.C:
			out.w.WriteString(": ping\n\n")
		case b := <-sub.ch:
			upserts, removes := sub.apply(b)
			if len(removes) > 0 {
				data, _ := json.Marshal(removes)
				out.event("REMOVE", data)
			}
			if len(upserts) > 0 {
				out.array("UPSERT", upserts)
			}
			if filter.Runners && b.runners != nil {
				out.event("RUNNERS", b.runners)
			}
			if b.facets != nil || sub.counts != lastCounts || sub.matched() != lastMatched {
				out.facets(sub, b.facets)
				lastCounts = sub.counts
				lastMatched = sub.matched()
			}
			if b.summary != nil {
				out.event("SUMMARY", b.summary)
			}
		}
		if out.flush() != nil {
			return
		}
	}
}

const (
	// defaultGroupMembers is how many members of each phase a group is listed with.
	defaultGroupMembers = 200
	// maxGroupMembers bounds what a client may ask for instead.
	maxGroupMembers = 5000
)

// serveGroup returns the members of the group named by the name parameter, at most
// limit of each phase (see GroupMemberList).
func (h *hub) serveGroup(w http.ResponseWriter, r *http.Request) {
	run := h.acquire()
	defer h.release()
	select {
	case <-run.synced:
	case <-r.Context().Done():
		return
	}
	limit := defaultGroupMembers
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 {
		limit = min(n, maxGroupMembers)
	}
	members := run.store.GroupMembers(r.URL.Query().Get("name"), limit)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-cache")
	_ = json.NewEncoder(w).Encode(members)
}

// serveEntry returns the entry named by the id parameter, listed by the stream or not:
// the client asks for the Blob of a Chunk when the filters left the Blob out.
func (h *hub) serveEntry(w http.ResponseWriter, r *http.Request) {
	run := h.acquire()
	defer h.release()
	select {
	case <-run.synced:
	case <-r.Context().Done():
		return
	}
	e := run.store.Get(r.URL.Query().Get("id"))
	if e == nil {
		http.Error(w, "no such entry", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-cache")
	_ = json.NewEncoder(w).Encode(e)
}

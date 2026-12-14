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
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Entry kinds.
const (
	KindBlob  = "blob"
	KindChunk = "chunk"
	KindGroup = "group"
)

// Normalized phases shown by the WebUI. Unknown and empty phases are shown as Pending.
const (
	PhasePending   = "Pending"
	PhaseRunning   = "Running"
	PhaseFailed    = "Failed"
	PhaseSucceeded = "Succeeded"
	// PhasePartial is only taken by groups: finished, with some members succeeded and some failed.
	PhasePartial = "Partial"
)

// phases lists the normalized phases in display priority order.
var phases = [...]string{PhaseRunning, PhasePending, PhaseFailed, PhasePartial, PhaseSucceeded}

// phaseIndex returns the index of a normalized phase in phases.
func phaseIndex(phase string) int {
	switch phase {
	case PhaseRunning:
		return 0
	case PhaseFailed:
		return 2
	case PhasePartial:
		return 3
	case PhaseSucceeded:
		return 4
	default:
		return 1
	}
}

func normalizePhase(phase string) string {
	switch phase {
	case PhaseRunning, PhaseFailed, PhaseSucceeded:
		return phase
	default:
		return PhasePending
	}
}

// MemberStats counts the members of a group by phase.
type MemberStats struct {
	Total     int64 `json:"total"`
	Pending   int64 `json:"pending,omitempty"`
	Running   int64 `json:"running,omitempty"`
	Succeeded int64 `json:"succeeded,omitempty"`
	Failed    int64 `json:"failed,omitempty"`
}

func (m *MemberStats) add(phase string, n int64) {
	m.Total += n
	switch phase {
	case PhaseRunning:
		m.Running += n
	case PhaseFailed:
		m.Failed += n
	case PhaseSucceeded:
		m.Succeeded += n
	default:
		m.Pending += n
	}
}

// Entry is the immutable WebUI view of a Blob, a Chunk or a group aggregate.
// An Entry is never modified after it is put into the Store; updates replace it.
type Entry struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
	Name string `json:"name"`
	// Parent is the id of the Blob entry a Chunk is a part of.
	Parent string   `json:"parent,omitempty"`
	Group  string   `json:"group,omitempty"`
	Tags   []string `json:"tags,omitempty"`
	Phase  string   `json:"phase"`

	Total           int64 `json:"total,omitempty"`
	Progress        int64 `json:"progress,omitempty"`
	ChunksNumber    int64 `json:"chunksNumber,omitempty"`
	PendingChunks   int64 `json:"pendingChunks,omitempty"`
	RunningChunks   int64 `json:"runningChunks,omitempty"`
	SucceededChunks int64 `json:"succeededChunks,omitempty"`
	FailedChunks    int64 `json:"failedChunks,omitempty"`
	// Skipped marks a chunk that succeeded without a transfer, as its destinations
	// already held the content; its Total is then the size of that content.
	Skipped bool `json:"skipped,omitempty"`

	Members *MemberStats `json:"members,omitempty"`
	Errors  []string     `json:"errors,omitempty"`

	// Handler is the controller or runner currently working on the entry.
	Handler string `json:"handler,omitempty"`
	// Sources are the hosts the data is fetched from.
	Sources  []string `json:"sources,omitempty"`
	Priority int64    `json:"priority,omitempty"`
	Retry    int64    `json:"retry,omitempty"`
	MaxRetry int64    `json:"maxRetry,omitempty"`
	// StatusCode is the HTTP error status the source last answered with, if any.
	StatusCode int `json:"statusCode,omitempty"`
	// TTL is how long, in seconds, the object is kept after it finished
	// (release TTL annotation); 0 means it is kept until deleted.
	TTL int64 `json:"ttl,omitempty"`

	// Created is the creation time in unix seconds.
	Created int64 `json:"created,omitempty"`
	// Completed is the completion time in unix seconds.
	Completed int64 `json:"completed,omitempty"`
	// Updated is the time of the last visible change in unix milliseconds.
	Updated int64 `json:"updated"`

	// The fields below are only set for groups. A group lives as long as members keep
	// arriving, so it reports what is left to do and when it last saw activity instead
	// of a progress and a creation time, which would mix in members that finished long ago.

	// Active is when a member was last created or last completed, in unix seconds.
	Active int64 `json:"active,omitempty"`
	// Remaining is the number of bytes the unfinished members still have to transfer.
	Remaining int64 `json:"remaining,omitempty"`
	// Unsized is the number of unfinished members whose size is not known yet;
	// Remaining does not account for them.
	Unsized int64 `json:"unsized,omitempty"`

	// groupIgnoreSize marks a part of another group member (group-ignore-size annotation).
	groupIgnoreSize bool `json:"-"`
	// bodiless marks a chunk whose request has no response body (a HEAD request), such as
	// a manifest check: it has nothing to transfer, so its size is not unknown but zero.
	bodiless bool `json:"-"`
	// Part is groupIgnoreSize as sent to clients.
	Part bool `json:"part,omitempty"`
	// search is the lower-cased name, group and tags used for text search.
	search string
}

// sameContent reports whether a and b show the same thing, ignoring Updated.
func sameContent(a, b *Entry) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.ID != b.ID || a.Kind != b.Kind || a.Name != b.Name || a.Parent != b.Parent || a.Group != b.Group || a.Phase != b.Phase ||
		a.Total != b.Total || a.Progress != b.Progress || a.ChunksNumber != b.ChunksNumber ||
		a.PendingChunks != b.PendingChunks || a.RunningChunks != b.RunningChunks ||
		a.SucceededChunks != b.SucceededChunks || a.FailedChunks != b.FailedChunks || a.Skipped != b.Skipped ||
		a.Created != b.Created || a.groupIgnoreSize != b.groupIgnoreSize || a.bodiless != b.bodiless ||
		a.Handler != b.Handler || a.Priority != b.Priority || a.Retry != b.Retry || a.MaxRetry != b.MaxRetry ||
		a.Completed != b.Completed || a.StatusCode != b.StatusCode || a.TTL != b.TTL ||
		a.Active != b.Active || a.Remaining != b.Remaining || a.Unsized != b.Unsized {
		return false
	}
	if (a.Members == nil) != (b.Members == nil) || (a.Members != nil && *a.Members != *b.Members) {
		return false
	}
	return slices.Equal(a.Tags, b.Tags) && slices.Equal(a.Errors, b.Errors) && slices.Equal(a.Sources, b.Sources)
}

// finish fills derived fields. prev, if any, is the entry being replaced and is used
// to share unchanged slices so that frequent progress updates allocate less.
func (e *Entry) finish(prev *Entry) {
	if e.Kind != KindGroup || e.Phase != PhasePartial {
		e.Phase = normalizePhase(e.Phase)
	}
	if prev != nil {
		if slices.Equal(prev.Tags, e.Tags) {
			e.Tags = prev.Tags
		}
		if slices.Equal(prev.Errors, e.Errors) {
			e.Errors = prev.Errors
		}
		if slices.Equal(prev.Sources, e.Sources) {
			e.Sources = prev.Sources
		}
		if prev.Name == e.Name && prev.Group == e.Group && prev.Handler == e.Handler &&
			slices.Equal(prev.Tags, e.Tags) && slices.Equal(prev.Sources, e.Sources) {
			e.search = prev.search
			return
		}
	}
	var sb strings.Builder
	sb.WriteString(strings.ToLower(e.Name))
	if e.Group != "" {
		sb.WriteByte(0)
		sb.WriteString(strings.ToLower(e.Group))
	}
	for _, t := range e.Tags {
		sb.WriteByte(0)
		sb.WriteString(strings.ToLower(t))
	}
	for _, h := range e.Sources {
		sb.WriteByte(0)
		sb.WriteString(strings.ToLower(h))
	}
	if e.Handler != "" {
		sb.WriteByte(0)
		sb.WriteString(strings.ToLower(e.Handler))
	}
	e.search = sb.String()
}

// parseTagsFromAnnotation parses a comma-separated list of tags from an annotation value
func parseTagsFromAnnotation(tagsStr string) []string {
	if tagsStr == "" {
		return nil
	}
	tags := strings.Split(tagsStr, ",")
	result := make([]string, 0, len(tags))
	for _, tag := range tags {
		if trimmed := strings.TrimSpace(tag); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	if len(result) == 0 {
		return nil
	}

	sort.Strings(result)
	return slices.Compact(result)
}

func conditionsToErrors(conditions []v1alpha1.Condition) []string {
	if len(conditions) == 0 {
		return nil
	}
	errs := make([]string, 0, len(conditions))
	for _, condition := range conditions {
		errs = append(errs, fmt.Sprintf("%s: %s", condition.Type, condition.Message))
	}
	return errs
}

// sourceHost returns the host of a URL, or s itself if it has no scheme
// (the informer transform already reduces source URLs to their host).
func sourceHost(s string) string {
	if i := strings.Index(s, "://"); i >= 0 {
		s = s[i+3:]
		if j := strings.IndexAny(s, "/?#"); j >= 0 {
			s = s[:j]
		}
		if j := strings.LastIndexByte(s, '@'); j >= 0 {
			s = s[j+1:]
		}
	}
	return s
}

// sourceHosts returns the sorted distinct hosts of the given URLs.
func sourceHosts(urls ...string) []string {
	var hosts []string
	for _, u := range urls {
		if h := sourceHost(u); h != "" && !slices.Contains(hosts, h) {
			hosts = append(hosts, h)
		}
	}
	slices.Sort(hosts)
	return hosts
}

func unixOrZero(t *metav1.Time) int64 {
	if t == nil || t.IsZero() {
		return 0
	}
	return t.Unix()
}

// releaseTTL returns the release TTL annotation in seconds, or 0 if unset or invalid.
func releaseTTL(annotations map[string]string) int64 {
	d, err := time.ParseDuration(annotations[v1alpha1.ReleaseTTLAnnotation])
	if err != nil || d <= 0 {
		return 0
	}
	return int64(d / time.Second)
}

func blobID(name string) string  { return KindBlob + ":" + name }
func chunkID(name string) string { return KindChunk + ":" + name }
func groupID(name string) string { return KindGroup + ":" + name }

// blobToEntry converts a Blob to an entry for the WebUI.
// It returns nil if the Blob is not meant to be shown.
func blobToEntry(blob *v1alpha1.Blob) *Entry {
	displayName := blob.Annotations[v1alpha1.WebuiDisplayNameAnnotation]
	if displayName == "" {
		return nil
	}
	e := &Entry{
		ID:              blobID(blob.Name),
		Kind:            KindBlob,
		Name:            displayName,
		Group:           blob.Annotations[v1alpha1.WebuiGroupAnnotation],
		Tags:            parseTagsFromAnnotation(blob.Annotations[v1alpha1.WebuiTagAnnotation]),
		Phase:           string(blob.Status.Phase),
		Progress:        blob.Status.Progress,
		ChunksNumber:    blob.Spec.ChunksNumber,
		PendingChunks:   blob.Status.PendingChunks,
		RunningChunks:   blob.Status.RunningChunks,
		SucceededChunks: blob.Status.SucceededChunks,
		FailedChunks:    blob.Status.FailedChunks,
		Created:         unixOrZero(&blob.CreationTimestamp),
		Completed:       unixOrZero(blob.Status.CompletionTime),
		Errors:          conditionsToErrors(blob.Status.Conditions),
		Handler:         blob.Status.HandlerName,
		TTL:             releaseTTL(blob.Annotations),
		Priority:        blob.Spec.Priority,
		Retry:           blob.Status.Retry,
		MaxRetry:        blob.Spec.MaximumRetry,
	}
	if len(blob.Spec.Source) > 0 {
		urls := make([]string, len(blob.Spec.Source))
		for i, src := range blob.Spec.Source {
			urls[i] = src.URL
		}
		e.Sources = sourceHosts(urls...)
	}
	if blob.Status.Total > 0 {
		e.Total = blob.Status.Total
	}

	if e.Progress == 0 &&
		e.RunningChunks == 0 &&
		e.FailedChunks == 0 &&
		e.SucceededChunks == 0 {
		if e.Phase == string(v1alpha1.BlobPhaseRunning) {
			e.Phase = string(v1alpha1.BlobPhasePending)
		}
		if e.Phase == string(v1alpha1.BlobPhaseFailed) {
			e.ChunksNumber = 0
		}
	}
	return e
}

// chunkToEntry converts a Chunk to an entry for the WebUI.
// It returns nil if the Chunk is not meant to be shown.
func chunkToEntry(chunk *v1alpha1.Chunk) *Entry {
	displayName := chunk.Annotations[v1alpha1.WebuiDisplayNameAnnotation]
	if displayName == "" {
		return nil
	}
	e := &Entry{
		ID:              chunkID(chunk.Name),
		Kind:            KindChunk,
		Name:            displayName,
		Group:           chunk.Annotations[v1alpha1.WebuiGroupAnnotation],
		Tags:            parseTagsFromAnnotation(chunk.Annotations[v1alpha1.WebuiTagAnnotation]),
		Progress:        chunk.Status.Progress,
		Created:         unixOrZero(&chunk.CreationTimestamp),
		Completed:       unixOrZero(chunk.Status.CompletionTime),
		Handler:         chunk.Status.HandlerName,
		TTL:             releaseTTL(chunk.Annotations),
		Sources:         sourceHosts(chunk.Spec.Source.Request.URL),
		Priority:        chunk.Spec.Priority,
		Retry:           chunk.Status.Retry,
		MaxRetry:        chunk.Spec.MaximumRetry,
		groupIgnoreSize: chunk.Annotations[v1alpha1.WebuiGroupIgnoreSizeAnnotation] == "true",
		bodiless:        strings.EqualFold(chunk.Spec.Source.Request.Method, http.MethodHead),
	}
	e.Part = e.groupIgnoreSize
	if blob := chunk.Annotations[blobNameAnnotation]; blob != "" {
		e.Parent = blobID(blob)
	}
	if chunk.Status.SourceResponse != nil {
		e.StatusCode = errorStatus(chunk.Status.SourceResponse.StatusCode)
	}
	if chunk.Spec.Total > 0 {
		e.Total = chunk.Spec.Total
	}
	if chunk.Status.Skipped && chunk.Status.Phase == v1alpha1.ChunkPhaseSucceeded {
		e.Skipped = true
		// A skipped first chunk was created before its size was known; the source
		// response it skipped on tells the size its destinations already hold.
		if e.Total == 0 && chunk.Status.SourceResponse != nil {
			if total, _ := v1alpha1.ParseResponseHeaders(chunk.Status.SourceResponse.Headers, false); total > 0 {
				e.Total = total
			}
		}
	}
	if chunk.Status.Phase == v1alpha1.ChunkPhaseFailed && chunk.Status.Retryable {
		e.Phase = string(v1alpha1.ChunkPhaseRunning)
	} else {
		e.Phase = string(chunk.Status.Phase)
		e.Errors = conditionsToErrors(chunk.Status.Conditions)
	}
	return e
}

// groupAgg incrementally aggregates the members of a group.
type groupAgg struct {
	name    string
	members map[string]struct{}
	// stats counts every member and decides the group phase; shown counts only the
	// members that are not parts of another member (group-ignore-size chunks).
	stats MemberStats
	shown MemberStats

	progress, total, chunks             int64
	pending, running, succeeded, failed int64
	idle                                int64
	created                             int64
	// active is the latest creation or completion time of any member seen so far.
	// Like created it is not recomputed when members leave.
	active int64
	// remaining and unsized describe the unfinished members: the bytes they have left,
	// and how many of them have no size yet. Bodiless members have nothing to transfer
	// and count in neither.
	remaining, unsized int64
}

// unfinished reports whether a member in the given normalized phase still has work to do.
func unfinished(phase string) bool {
	return phase != PhaseSucceeded && phase != PhaseFailed
}

func newGroupAgg(name string) *groupAgg {
	return &groupAgg{name: name, members: map[string]struct{}{}}
}

// apply adds (sign = 1) or removes (sign = -1) a member.
func (g *groupAgg) apply(e *Entry, sign int64) {
	if sign > 0 {
		g.members[e.ID] = struct{}{}
		if e.Created > 0 && (g.created == 0 || e.Created < g.created) {
			g.created = e.Created
		}
		g.active = max(g.active, e.Created, e.Completed)
	} else {
		delete(g.members, e.ID)
	}
	g.stats.add(e.Phase, sign)
	if e.groupIgnoreSize {
		return
	}
	g.shown.add(e.Phase, sign)
	g.progress += sign * e.Progress
	g.total += sign * e.Total
	g.chunks += sign * e.ChunksNumber
	g.pending += sign * e.PendingChunks
	g.running += sign * e.RunningChunks
	g.succeeded += sign * e.SucceededChunks
	g.failed += sign * e.FailedChunks
	g.idle += sign * (e.ChunksNumber - (e.PendingChunks + e.RunningChunks + e.SucceededChunks + e.FailedChunks))
	if unfinished(e.Phase) {
		if e.Total > 0 {
			g.remaining += sign * max(0, e.Total-e.Progress)
		} else if !e.bodiless {
			g.unsized += sign
		}
	}
}

// entry builds the aggregate entry of the group.
func (g *groupAgg) entry(prev *Entry) *Entry {
	stats := g.stats
	shown := g.shown
	if shown.Total == 0 {
		shown = stats // only parts: show them
	}
	e := &Entry{
		ID:              groupID(g.name),
		Kind:            KindGroup,
		Name:            g.name,
		Total:           g.total,
		Progress:        g.progress,
		ChunksNumber:    g.chunks,
		PendingChunks:   g.pending,
		RunningChunks:   g.running,
		SucceededChunks: g.succeeded,
		FailedChunks:    g.failed,
		Members:         &shown,
		Created:         g.created,
		Active:          g.active,
		Remaining:       g.remaining,
		Unsized:         g.unsized,
	}

	hasFailed := stats.Failed > 0
	hasRunning := stats.Running > 0
	hasPending := stats.Pending > 0
	completed := g.pending == 0 && g.running == 0 && g.idle == 0 && !hasRunning && !hasPending

	switch {
	case completed && shown.Failed > 0 && shown.Succeeded > 0:
		e.Phase = PhasePartial
	case completed && (hasFailed || g.failed > 0):
		e.Phase = PhaseFailed
	case completed:
		e.Phase = PhaseSucceeded
	case !hasRunning && hasPending:
		e.Phase = PhasePending
	default:
		e.Phase = PhaseRunning
	}
	e.finish(prev)
	return e
}

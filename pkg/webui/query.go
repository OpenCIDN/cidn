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
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// Filter selects the entries streamed to a client.
// The zero value matches everything.
type Filter struct {
	// Phases selects normalized phases; empty means all.
	Phases [len(phases)]bool
	// AnyPhase is true when no phase was selected.
	AnyPhase bool
	// Kinds selects entry kinds; empty means all.
	Kinds map[string]bool
	// Tags must all be present on an entry.
	Tags []string
	// Group selects the members and the aggregate of one group.
	Group string
	// Terms must all be found in the name, group, tags or errors (lower-cased).
	Terms []string
	// Excludes must not be found in the name, group, tags or errors (lower-cased).
	Excludes []string
	// Handlers selects entries held by one of these controllers or runners.
	Handlers map[string]bool
	// Sources selects entries fetched from one of these hosts.
	Sources map[string]bool
	// Codes selects entries whose source answered with one of these HTTP status codes.
	Codes map[int]bool
	// HasError selects entries that report errors or failed chunks.
	HasError bool
	// Retried selects entries that were retried at least once.
	Retried bool
	// Runners is set by the runners view: the client is streamed every runner
	// instead of entries.
	Runners bool
}

// Views select which kinds of entries a client lists.
const (
	// ViewItems lists Blobs and Chunks, never group aggregates.
	ViewItems = "items"
	// ViewGroups lists group aggregates only.
	ViewGroups = "groups"
	// ViewRunners lists the runners, which are not entries: no entry matches.
	ViewRunners = "runners"
)

// splitValues returns all comma-separated values of a query parameter.
func splitValues(q url.Values, key string) []string {
	var out []string
	for _, v := range q[key] {
		for _, s := range strings.Split(v, ",") {
			if s = strings.TrimSpace(s); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

func valueSet(values []string) map[string]bool {
	if len(values) == 0 {
		return nil
	}
	m := make(map[string]bool, len(values))
	for _, v := range values {
		m[v] = true
	}
	return m
}

func parseBool(s string) bool {
	b, _ := strconv.ParseBool(s)
	return b
}

// ParseFilter parses a Filter from URL query parameters:
// view, phase, kind, tag, handler, source, code (repeatable or comma-separated), group, q, error and retried.
// partial=1, from before groups had a Partial phase, selects that phase alone.
//
// view=items lists only Blobs and Chunks (kind narrows them further), view=groups only group
// aggregates (kind is ignored), view=runners no entry but every runner. Without a view,
// kind alone selects the kinds.
func ParseFilter(q url.Values) Filter {
	f := Filter{AnyPhase: true}

	for _, p := range splitValues(q, "phase") {
		for i, name := range phases {
			if strings.EqualFold(p, name) {
				f.Phases[i] = true
				f.AnyPhase = false
			}
		}
	}

	for _, k := range splitValues(q, "kind") {
		k = strings.ToLower(k)
		if k == KindBlob || k == KindChunk || k == KindGroup {
			if f.Kinds == nil {
				f.Kinds = map[string]bool{}
			}
			f.Kinds[k] = true
		}
	}

	switch strings.ToLower(strings.TrimSpace(q.Get("view"))) {
	case ViewGroups:
		f.Kinds = map[string]bool{KindGroup: true}
	case ViewItems:
		if f.Kinds == nil || (!f.Kinds[KindBlob] && !f.Kinds[KindChunk]) {
			f.Kinds = map[string]bool{KindBlob: true, KindChunk: true}
		}
		delete(f.Kinds, KindGroup)
	case ViewRunners:
		f.Kinds = map[string]bool{}
		f.Runners = true
	}

	f.Tags = splitValues(q, "tag")
	f.Group = strings.TrimSpace(q.Get("group"))

	for _, term := range strings.Fields(strings.ToLower(q.Get("q"))) {
		if neg, ok := strings.CutPrefix(term, "-"); ok {
			if neg != "" {
				f.Excludes = append(f.Excludes, neg)
			}
			continue
		}
		f.Terms = append(f.Terms, term)
	}

	f.Handlers = valueSet(splitValues(q, "handler"))
	f.Sources = valueSet(splitValues(q, "source"))
	for _, c := range splitValues(q, "code") {
		if n, err := strconv.Atoi(c); err == nil {
			if f.Codes == nil {
				f.Codes = map[int]bool{}
			}
			f.Codes[n] = true
		}
	}
	f.HasError = parseBool(q.Get("error"))
	f.Retried = parseBool(q.Get("retried"))
	if parseBool(q.Get("partial")) {
		f.Phases = [len(phases)]bool{}
		f.Phases[phaseIndex(PhasePartial)] = true
		f.AnyPhase = false
	}
	return f
}

// Match reports whether e is selected by the filter.
func (f *Filter) Match(e *Entry) bool {
	return f.matchPhase(e) && f.MatchExceptPhase(e)
}

func (f *Filter) matchPhase(e *Entry) bool {
	return f.AnyPhase || f.Phases[phaseIndex(e.Phase)]
}

// MatchExceptPhase reports whether e is selected by every condition of the filter but the phase.
// It is used to count the entries of each phase under the other conditions.
func (f *Filter) MatchExceptPhase(e *Entry) bool {
	if f.Kinds != nil && !f.Kinds[e.Kind] {
		return false
	}
	if f.Group != "" && e.Group != f.Group && (e.Kind != KindGroup || e.Name != f.Group) {
		return false
	}
	if f.HasError && len(e.Errors) == 0 && e.FailedChunks == 0 && (e.Members == nil || e.Members.Failed == 0) {
		return false
	}
	if f.Retried && e.Retry == 0 {
		return false
	}
	if f.Codes != nil && !f.Codes[e.StatusCode] {
		return false
	}
	if f.Handlers != nil && !f.Handlers[e.Handler] {
		return false
	}
	if f.Sources != nil && !slices.ContainsFunc(e.Sources, func(h string) bool { return f.Sources[h] }) {
		return false
	}
	for _, t := range f.Tags {
		if !slices.Contains(e.Tags, t) {
			return false
		}
	}
	for _, t := range f.Terms {
		if !containsText(e, t) {
			return false
		}
	}
	for _, t := range f.Excludes {
		if containsText(e, t) {
			return false
		}
	}
	return true
}

// containsText reports whether the lower-cased term is found in the searchable text of e.
func containsText(e *Entry, term string) bool {
	if strings.Contains(e.search, term) {
		return true
	}
	for _, err := range e.Errors {
		if strings.Contains(strings.ToLower(err), term) {
			return true
		}
	}
	return false
}

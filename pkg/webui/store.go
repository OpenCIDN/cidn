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
	"bytes"
	"cmp"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// maxFacetValues bounds the number of tags and groups reported in facets.
	maxFacetValues = 100
	// clientQueue is the number of batches buffered per client before it is reset.
	clientQueue = 16
)

// batchItem is one changed entry in a batch.
// Old is the value at the start of the tick (nil if created), New the current value (nil if deleted).
type batchItem struct {
	id  string
	old *Entry
	new *Entry
	raw []byte // JSON of new, shared by all clients
}

// batch is the set of changes of one tick, shared by all clients.
type batch struct {
	items  []batchItem
	facets []byte // global facets JSON; nil if unchanged
	// summary is the JSON of the runner summary, when it changed and the facets,
	// which hold it too, did not.
	summary []byte
	// runners is the JSON of every runner, for the subscribers listing them; nil if unchanged.
	runners []byte
}

// subscriber is the Store side of a streaming client.
type subscriber struct {
	filter Filter
	ch     chan *batch
	// kick is closed when the subscriber fell behind and must resynchronize.
	kick   chan struct{}
	kicked bool

	// baseline holds the entries the snapshot saw for ids that were already dirty
	// when the subscriber registered; it replaces batchItem.old in the first batch.
	baseline map[string]*Entry
	// counts is the number of entries of each phase matching the filter except phase.
	counts [len(phases)]int
	// runners is the JSON of every runner as of the snapshot, if the filter lists them.
	runners []byte
}

func (s *subscriber) matched() int {
	n := 0
	for i, c := range s.counts {
		if s.filter.AnyPhase || s.filter.Phases[i] {
			n += c
		}
	}
	return n
}

// Store keeps the entries shown by the WebUI, aggregates groups and facets incrementally,
// and fans coalesced changes out to subscribers.
type Store struct {
	mu      sync.Mutex
	entries map[string]*Entry
	groups  map[string]*groupAgg
	// pending maps dirty ids to their value at the start of the tick.
	pending map[string]*Entry

	kindCount  map[string]int
	phaseCount map[string]*[len(phases)]int
	tags       valueCounter
	handlers   valueCounter
	sources    valueCounter
	groupSizes valueCounter
	codes      valueCounter
	ttls       valueCounter
	facetDirty bool
	// summaryDirty is set when the runner summary may differ from lastSummary, the
	// JSON last given to subscribers. It changes with every tick of a busy runner,
	// while the rest of the facets only follows what entries exist.
	summaryDirty bool
	lastSummary  []byte

	// chunks, runners and blobCodes track every Chunk, shown or not, for runner
	// throughput and for the source status code of failed Blobs.
	chunks    map[string]chunkState
	runners   map[string]*runnerStat
	blobCodes map[string]int
	lastTick  time.Time
	// reported holds what each Runner object reports, by name.
	reported map[string]RunnerFacet
	// runnersDirty is set when the runners may differ from lastRunners, the JSON
	// last given to the subscribers listing them.
	runnersDirty bool
	lastRunners  []byte

	subs map[*subscriber]struct{}
	now  func() time.Time
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{
		entries:    map[string]*Entry{},
		groups:     map[string]*groupAgg{},
		pending:    map[string]*Entry{},
		kindCount:  map[string]int{},
		phaseCount: map[string]*[len(phases)]int{},
		tags:       newValueCounter(),
		handlers:   newValueCounter(),
		sources:    newValueCounter(),
		groupSizes: newValueCounter(),
		codes:      newValueCounter(),
		ttls:       newValueCounter(),
		chunks:     map[string]chunkState{},
		runners:    map[string]*runnerStat{},
		blobCodes:  map[string]int{},
		reported:   map[string]RunnerFacet{},
		lastTick:   time.Now(),
		subs:       map[*subscriber]struct{}{},
		now:        time.Now,
	}
}

// Len returns the number of entries, including group aggregates.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// Get returns the entry with the given id.
func (s *Store) Get(id string) *Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.entries[id]
}

// Upsert adds or replaces a blob or chunk entry.
func (s *Store) Upsert(e *Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set(e.ID, e)
}

// Delete removes a blob or chunk entry.
func (s *Store) Delete(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set(id, nil)
}

// set adds, replaces or (if e is nil) removes a member entry. s.mu must be held.
func (s *Store) set(id string, e *Entry) {
	old := s.entries[id]
	if e == nil {
		// Also reached for every update of a Blob that is not shown, which keeps
		// blobCodes limited to shown Blobs.
		if name, ok := strings.CutPrefix(id, KindBlob+":"); ok {
			delete(s.blobCodes, name)
		}
		if old == nil {
			return
		}
	} else {
		if e.Kind == KindBlob && e.StatusCode == 0 {
			e.StatusCode = s.blobCodes[strings.TrimPrefix(id, KindBlob+":")]
		}
		e.finish(old)
		if sameContent(old, e) {
			return
		}
	}

	var oldGroup, newGroup string
	if old != nil {
		oldGroup = old.Group
	}
	if e != nil {
		newGroup = e.Group
	}

	s.replace(old, e)

	if oldGroup != newGroup {
		s.groupSizes.add(oldGroup, -1)
		s.groupSizes.add(newGroup, 1)
		s.facetDirty = true
	}
	if oldGroup != "" {
		s.groups[oldGroup].apply(old, -1)
	}
	if newGroup != "" {
		g := s.groups[newGroup]
		if g == nil {
			g = newGroupAgg(newGroup)
			s.groups[newGroup] = g
		}
		g.apply(e, 1)
	}
	if oldGroup != "" && oldGroup != newGroup {
		s.refreshGroup(oldGroup)
	}
	if newGroup != "" {
		s.refreshGroup(newGroup)
	}
}

// refreshGroup recomputes the aggregate entry of a group. s.mu must be held.
func (s *Store) refreshGroup(name string) {
	g := s.groups[name]
	id := groupID(name)
	old := s.entries[id]
	if len(g.members) == 0 {
		delete(s.groups, name)
		if old != nil {
			s.replace(old, nil)
		}
		return
	}
	e := g.entry(old)
	if !sameContent(old, e) {
		s.replace(old, e)
	}
}

// replace swaps old for e in the entry map, marks the id dirty and updates facets.
// Either may be nil. s.mu must be held.
func (s *Store) replace(old, e *Entry) {
	var id string
	if e != nil {
		id = e.ID
		e.Updated = s.now().UnixMilli()
		s.entries[id] = e
	} else {
		id = old.ID
		delete(s.entries, id)
	}
	if _, ok := s.pending[id]; !ok {
		s.pending[id] = old
	}

	if old != nil && e != nil && old.Kind == e.Kind && old.Phase == e.Phase && old.Handler == e.Handler && old.StatusCode == e.StatusCode && old.TTL == e.TTL &&
		slices.Equal(old.Tags, e.Tags) && slices.Equal(old.Sources, e.Sources) {
		return // facets unchanged, e.g. a progress update
	}
	if old != nil {
		s.countFacets(old, -1)
	}
	if e != nil {
		s.countFacets(e, 1)
	}
}

func (s *Store) countFacets(e *Entry, sign int) {
	s.kindCount[e.Kind] += sign
	pc := s.phaseCount[e.Kind]
	if pc == nil {
		pc = &[len(phases)]int{}
		s.phaseCount[e.Kind] = pc
	}
	pc[phaseIndex(e.Phase)] += sign
	for _, t := range e.Tags {
		s.tags.add(t, sign)
	}
	for _, h := range e.Sources {
		s.sources.add(h, sign)
	}
	s.handlers.add(e.Handler, sign)
	if e.StatusCode != 0 {
		s.codes.add(strconv.Itoa(e.StatusCode), sign)
	}
	if e.Kind != KindGroup {
		s.ttls.add(strconv.FormatInt(e.TTL, 10), sign)
	}
	s.facetDirty = true
}

// valueCounter counts entries per value and caches its top values,
// so that phase changes do not re-sort every tag, handler, source and group.
type valueCounter struct {
	counts map[string]int
	dirty  bool
	top    []facetValue
}

func newValueCounter() valueCounter {
	return valueCounter{counts: map[string]int{}, top: []facetValue{}}
}

func (c *valueCounter) add(v string, sign int) {
	if v == "" {
		return
	}
	if c.counts[v] += sign; c.counts[v] <= 0 {
		delete(c.counts, v)
	}
	c.dirty = true
}

// topValues returns the most frequent values, by count then name.
func (c *valueCounter) topValues() []facetValue {
	if !c.dirty {
		return c.top
	}
	out := make([]facetValue, 0, len(c.counts))
	for name, count := range c.counts {
		out = append(out, facetValue{Name: name, Count: count})
	}
	slices.SortFunc(out, func(a, b facetValue) int {
		if c := cmp.Compare(b.Count, a.Count); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	if len(out) > maxFacetValues {
		out = slices.Clip(out[:maxFacetValues])
	}
	c.top = out
	c.dirty = false
	return out
}

type facetValue struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

type facets struct {
	Total      int                       `json:"total"`
	Kinds      map[string]int            `json:"kinds"`
	Phases     map[string]map[string]int `json:"phases"`
	Tags       []facetValue              `json:"tags"`
	TagCount   int                       `json:"tagCount"`
	Groups     []facetValue              `json:"groups"`
	GroupCount int                       `json:"groupCount"`
	Handlers   []facetValue              `json:"handlers"`
	Sources    []facetValue              `json:"sources"`
	// RunnerSummary sums the runners up; view=runners streams each of them.
	RunnerSummary RunnerSummary `json:"runnerSummary"`
	Codes         []facetValue  `json:"codes"`
	// TTLs counts blobs and chunks by release TTL in seconds ("0": kept until deleted).
	TTLs []facetValue `json:"ttls"`
}

// facetsJSON returns the global facets. s.mu must be held.
func (s *Store) facetsJSON() []byte {
	f := facets{
		Total:         len(s.entries),
		Kinds:         make(map[string]int, len(s.kindCount)),
		Phases:        make(map[string]map[string]int, len(s.phaseCount)),
		Tags:          s.tags.topValues(),
		TagCount:      len(s.tags.counts),
		Groups:        s.groupSizes.topValues(),
		GroupCount:    len(s.groups),
		Handlers:      s.handlers.topValues(),
		Sources:       s.sources.topValues(),
		RunnerSummary: s.runnerSummary(),
		Codes:         s.codes.topValues(),
		TTLs:          s.ttls.topValues(),
	}
	for k, n := range s.kindCount {
		if n > 0 {
			f.Kinds[k] = n
		}
	}
	for k, pc := range s.phaseCount {
		m := map[string]int{}
		for i, n := range pc {
			if n > 0 {
				m[phases[i]] = n
			}
		}
		f.Phases[k] = m
	}
	data, _ := json.Marshal(f)
	return data
}

// Subscribe registers a subscriber and returns the entries matching its filter
// and the current global facets. Changes after the snapshot are delivered in batches.
func (s *Store) Subscribe(f Filter) (*subscriber, []*Entry, []byte) {
	sub := &subscriber{
		filter: f,
		ch:     make(chan *batch, clientQueue),
		kick:   make(chan struct{}),
	}

	s.mu.Lock()
	first := len(s.subs) == 0
	if first {
		// Nobody needs the changes accumulated so far: the snapshot covers them.
		clear(s.pending)
	}
	var matches []*Entry
	for _, e := range s.entries {
		if f.MatchExceptPhase(e) {
			sub.counts[phaseIndex(e.Phase)]++
			if f.matchPhase(e) {
				matches = append(matches, e)
			}
		}
	}
	if len(s.pending) != 0 {
		sub.baseline = make(map[string]*Entry, len(s.pending))
		for id := range s.pending {
			sub.baseline[id] = s.entries[id]
		}
	}
	fj := s.facetsJSON()
	if first {
		// Nor the facets, which the snapshot holds as they are now.
		s.facetDirty = false
		s.summaryDirty = false
		s.lastSummary, _ = json.Marshal(s.runnerSummary())
	}
	if f.Runners {
		sub.runners, _ = json.Marshal(s.runnerFacets())
		// With others listing the runners, lastRunners is left alone: they may
		// not know this state yet.
		if !s.listsRunners() {
			s.lastRunners = sub.runners
			s.runnersDirty = false
		}
	}
	s.subs[sub] = struct{}{}
	s.mu.Unlock()

	return sub, matches, fj
}

// listsRunners reports whether a subscriber lists the runners. s.mu must be held.
func (s *Store) listsRunners() bool {
	for sub := range s.subs {
		if sub.filter.Runners {
			return true
		}
	}
	return false
}

// Unsubscribe removes a subscriber.
func (s *Store) Unsubscribe(sub *subscriber) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.subs, sub)
}

// Flush sends the changes accumulated since the last flush to all subscribers.
// Each changed entry is serialized once, outside the lock.
func (s *Store) Flush() {
	s.mu.Lock()
	s.tickRunners(s.now())
	if len(s.subs) == 0 {
		clear(s.pending)
		s.mu.Unlock()
		return
	}
	b := &batch{}
	if len(s.pending) != 0 {
		b.items = make([]batchItem, 0, len(s.pending))
		for id, old := range s.pending {
			e := s.entries[id]
			if old == nil && e == nil {
				continue
			}
			b.items = append(b.items, batchItem{id: id, old: old, new: e})
		}
		clear(s.pending)
	}
	if s.facetDirty || s.summaryDirty {
		// The facets hold the summary: it goes on its own only when they are not sent.
		data, _ := json.Marshal(s.runnerSummary())
		changed := !bytes.Equal(data, s.lastSummary)
		s.lastSummary = data
		if s.facetDirty {
			b.facets = s.facetsJSON()
		} else if changed {
			b.summary = data
		}
		s.facetDirty = false
		s.summaryDirty = false
	}
	// A heartbeat that reports what the last one did changes nothing to show.
	if s.runnersDirty && s.listsRunners() {
		data, _ := json.Marshal(s.runnerFacets())
		if !bytes.Equal(data, s.lastRunners) {
			s.lastRunners = data
			b.runners = data
		}
		s.runnersDirty = false
	}
	if len(b.items) == 0 && b.facets == nil && b.summary == nil && b.runners == nil {
		// Nothing a client could be told, e.g. a runner heartbeat that reports the same.
		s.mu.Unlock()
		return
	}
	subs := make([]*subscriber, 0, len(s.subs))
	for sub := range s.subs {
		subs = append(subs, sub)
	}
	s.mu.Unlock()

	for i := range b.items {
		if e := b.items[i].new; e != nil {
			b.items[i].raw, _ = json.Marshal(e)
		}
	}

	for _, sub := range subs {
		select {
		case sub.ch <- b:
		default:
			// The client cannot keep up; make it resynchronize instead of buffering.
			s.mu.Lock()
			if !sub.kicked {
				sub.kicked = true
				close(sub.kick)
			}
			s.mu.Unlock()
		}
	}
}

// GroupMemberList is what a client is told of the members of a group.
type GroupMemberList struct {
	// Total is the number of members the counts add up to.
	Total int `json:"total"`
	// Counts is the number of members in each phase, listed below or not.
	Counts map[string]int `json:"counts"`
	// Members holds the members by phase, failed ones first, then by name;
	// of each phase no more than the limit asked for.
	Members []*Entry `json:"members"`
}

// memberPhases is the order members are listed in: what went wrong first, then
// what is going on, and last what is done.
var memberPhases = [...]string{PhaseFailed, PhaseRunning, PhasePending, PhaseSucceeded}

func memberRank(phase string) int {
	for i, p := range memberPhases {
		if p == phase {
			return i
		}
	}
	return len(memberPhases)
}

// GroupMembers returns the members of a group, at most limit of each phase; a limit
// of 0 or less returns them all. A group can hold more members than a client can
// show, and it asks again whenever the group changes. Parts of another member, the
// chunks of a blob, are left out unless the group holds nothing else.
func (s *Store) GroupMembers(name string, limit int) GroupMemberList {
	out := GroupMemberList{Counts: map[string]int{}, Members: []*Entry{}}
	s.mu.Lock()
	g := s.groups[name]
	if g == nil {
		s.mu.Unlock()
		return out
	}
	members := make([]*Entry, 0, len(g.members))
	parts := 0
	for id := range g.members {
		if e := s.entries[id]; e != nil {
			members = append(members, e)
			if e.groupIgnoreSize {
				parts++
			}
		}
	}
	s.mu.Unlock()

	if parts > 0 && parts < len(members) {
		members = slices.DeleteFunc(members, func(e *Entry) bool { return e.groupIgnoreSize })
	}
	slices.SortFunc(members, func(a, b *Entry) int {
		if c := cmp.Compare(memberRank(a.Phase), memberRank(b.Phase)); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	out.Total = len(members)
	for _, e := range members {
		out.Counts[e.Phase]++
		if limit <= 0 || out.Counts[e.Phase] <= limit {
			out.Members = append(out.Members, e)
		}
	}
	return out
}

// apply computes what a subscriber must receive for a batch and updates its counters.
// It returns the JSON of upserted entries and the ids to remove.
func (sub *subscriber) apply(b *batch) (upserts [][]byte, removes []string) {
	baseline := sub.baseline
	sub.baseline = nil
	f := &sub.filter
	for i := range b.items {
		it := &b.items[i]
		old := it.old
		if baseline != nil {
			if e, ok := baseline[it.id]; ok {
				old = e
			}
		}
		oldMatch := old != nil && f.Match(old)
		newMatch := it.new != nil && f.Match(it.new)
		if old != nil && f.MatchExceptPhase(old) {
			sub.counts[phaseIndex(old.Phase)]--
		}
		if it.new != nil && f.MatchExceptPhase(it.new) {
			sub.counts[phaseIndex(it.new.Phase)]++
		}
		switch {
		case newMatch:
			upserts = append(upserts, it.raw)
		case oldMatch:
			removes = append(removes, it.id)
		}
	}
	return upserts, removes
}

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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// RunnerKind is the kind of the Runner resource.
	RunnerKind = "Runner"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +genclient
// +genclient:nonNamespaced

// Runner is a chunk runner reporting itself, so a controller can assign chunks to it.
// +k8s:deepcopy-gen=true
// +k8s:openapi-gen=true
type Runner struct {
	metav1.TypeMeta `json:",inline"`
	// Standard list metadata.
	// More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#metadata
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// Spec holds what an administrator sets on the runner.
	Spec RunnerSpec `json:"spec"`
	// Status holds status for the Runner
	Status RunnerStatus `json:"status,omitempty"`
}

// RunnerPhase defines the phase of a Runner
type RunnerPhase string

const (
	// RunnerPhaseReady means the runner accepts chunks
	RunnerPhaseReady RunnerPhase = "Ready"
	// RunnerPhaseDraining means the runner is shutting down and accepts no new chunks
	RunnerPhaseDraining RunnerPhase = "Draining"
	// RunnerPhaseUnknown means the runner stopped reporting itself without shutting down,
	// like a node whose kubelet went silent; a controller sets it and the runner's next
	// heartbeat sets it back.
	RunnerPhaseUnknown RunnerPhase = "Unknown"
)

const (
	// RunnerConditionNotResponding is the condition a controller sets on a runner
	// it marks RunnerPhaseUnknown; the runner drops it with its next heartbeat.
	RunnerConditionNotResponding = "NotResponding"
)

// RunnerSpec defines the specification for Runner.
// +k8s:deepcopy-gen=true
// +k8s:openapi-gen=true
type RunnerSpec struct {
	// Unschedulable keeps a controller from assigning new chunks to the runner,
	// like a cordoned node.
	Unschedulable bool `json:"unschedulable,omitempty"`
}

const (
	// RunnerCapacityChunks is the capacity key for the chunks with a destination the runner runs at once.
	RunnerCapacityChunks = "chunks"
	// RunnerCapacityLightChunks is the capacity key for the chunks without a destination,
	// like bearer tokens and HEAD probes, the runner runs at once. Absent or 0 means
	// they take the slots of RunnerCapacityChunks.
	RunnerCapacityLightChunks = "lightChunks"
	// RunnerCapacityBandwidth is the capacity key for the bytes per second the runner
	// can download. Absent means unknown, and the runner is limited by its slots only.
	RunnerCapacityBandwidth = "bandwidth"
)

// RunnerHostDirection tells whether a runner downloads from or uploads to a host.
type RunnerHostDirection string

const (
	// RunnerHostSource is a host the runner downloads from.
	RunnerHostSource RunnerHostDirection = "Source"
	// RunnerHostDestination is a host the runner uploads to.
	RunnerHostDestination RunnerHostDirection = "Destination"
)

// RunnerThroughput is how fast a runner transfers, in bytes per second.
// +k8s:deepcopy-gen=true
// +k8s:openapi-gen=true
type RunnerThroughput struct {
	// Ingress is the bytes per second downloaded from sources.
	Ingress int64 `json:"ingress,omitempty"`
	// Egress is the bytes per second uploaded to destinations.
	Egress int64 `json:"egress,omitempty"`
}

// MaxRunnerHosts bounds status.hosts, keeping a Runner small for everyone
// watching it. A runner reports its busiest hosts, and the hosts throttling it,
// up to this many.
const MaxRunnerHosts = 64

// RunnerHostStatus is what a runner does with one host.
// +k8s:deepcopy-gen=true
// +k8s:openapi-gen=true
type RunnerHostStatus struct {
	// Host is the host, with its port if the URLs name one.
	Host string `json:"host"`
	// Direction tells whether the runner downloads from or uploads to the host.
	Direction RunnerHostDirection `json:"direction"`
	// Throughput is the bytes per second transferred with the host, smoothed.
	Throughput int64 `json:"throughput,omitempty"`
	// ThrottledUntil is when the host, having answered 429 Too Many Requests,
	// is expected to take the runner's requests again.
	ThrottledUntil *metav1.Time `json:"throttledUntil,omitempty"`
}

// RunnerStatus holds status for the Runner
// +k8s:deepcopy-gen=true
// +k8s:openapi-gen=true
type RunnerStatus struct {
	// Phase represents the current phase of the runner.
	Phase RunnerPhase `json:"phase,omitempty"`

	// Version is the runner's version.
	Version string `json:"version,omitempty"`

	// Capacity is how many chunks the runner runs at once, keyed by
	// RunnerCapacityChunks and RunnerCapacityLightChunks.
	Capacity map[string]int64 `json:"capacity,omitempty"`

	// HeartbeatTime is the last time the runner reported itself.
	HeartbeatTime metav1.Time `json:"heartbeatTime,omitempty"`

	// Throughput is how fast the runner transferred lately.
	Throughput RunnerThroughput `json:"throughput,omitempty"`

	// Hosts is what the runner does with the hosts it talked to lately,
	// the busiest and the throttled ones first, at most a few dozen.
	// +listType=atomic
	Hosts []RunnerHostStatus `json:"hosts,omitempty"`

	// Conditions holds conditions for the Runner.
	// +patchMergeKey=type
	// +patchStrategy=merge
	// +listType=map
	// +listMapKey=type
	Conditions []Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// RunnerList contains a list of Runner
// +k8s:deepcopy-gen=true
// +k8s:openapi-gen=true
type RunnerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Runner `json:"items"`
}

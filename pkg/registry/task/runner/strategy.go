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

package runner

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/apiserver/user"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/names"
)

// NewStrategy creates and returns a runnerStrategy instance
func NewStrategy(typer runtime.ObjectTyper) *runnerStrategy {
	return &runnerStrategy{typer, names.SimpleNameGenerator}
}

// GetAttrs returns labels.Set, fields.Set, and error in case the given runtime.Object is not a Runner
func GetAttrs(obj runtime.Object) (labels.Set, fields.Set, error) {
	runner, ok := obj.(*v1alpha1.Runner)
	if !ok {
		return nil, nil, fmt.Errorf("given object is not a Runner")
	}
	return labels.Set(runner.ObjectMeta.Labels), SelectableFields(runner), nil
}

// MatchRunner is the filter used by the generic etcd backend to watch events
// from etcd to clients of the apiserver only interested in specific labels/fields.
func MatchRunner(label labels.Selector, field fields.Selector) storage.SelectionPredicate {
	return storage.SelectionPredicate{
		Label:    label,
		Field:    field,
		GetAttrs: GetAttrs,
	}
}

// SelectableFields returns a field set that represents the object.
func SelectableFields(obj *v1alpha1.Runner) fields.Set {
	set := generic.ObjectMetaFieldsSet(&obj.ObjectMeta, false)
	set["status.phase"] = string(obj.Status.Phase)
	return set
}

type runnerStrategy struct {
	runtime.ObjectTyper
	names.NameGenerator
}

func (*runnerStrategy) NamespaceScoped() bool {
	return false
}

// PrepareForCreate leaves a runner registering itself its status, but not its
// spec: that is the administrator's, as cordoning a runner is.
func (*runnerStrategy) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	runner := obj.(*v1alpha1.Runner)
	if u, ok := genericapirequest.UserFrom(ctx); ok && slices.Contains(u.GetGroups(), user.RunnerGroup) {
		runner.Spec = v1alpha1.RunnerSpec{}
	}
}

func (*runnerStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	newRunner := obj.(*v1alpha1.Runner)
	oldRunner := old.(*v1alpha1.Runner)

	newRunner.Status = oldRunner.Status
}

func (*runnerStrategy) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	runner := obj.(*v1alpha1.Runner)
	var errList field.ErrorList
	switch runner.Status.Phase {
	// An empty phase becomes Ready when the object is stored.
	case "", v1alpha1.RunnerPhaseReady, v1alpha1.RunnerPhaseDraining, v1alpha1.RunnerPhaseUnknown:
	default:
		errList = append(errList, field.NotSupported(field.NewPath("status", "phase"), runner.Status.Phase,
			[]v1alpha1.RunnerPhase{v1alpha1.RunnerPhaseReady, v1alpha1.RunnerPhaseDraining, v1alpha1.RunnerPhaseUnknown}))
	}
	for _, name := range slices.Sorted(maps.Keys(runner.Status.Capacity)) {
		if value := runner.Status.Capacity[name]; value < 0 {
			errList = append(errList, field.Invalid(field.NewPath("status", "capacity").Key(name), value, "must not be negative"))
		}
	}
	throughput := field.NewPath("status", "throughput")
	if v := runner.Status.Throughput.Ingress; v < 0 {
		errList = append(errList, field.Invalid(throughput.Child("ingress"), v, "must not be negative"))
	}
	if v := runner.Status.Throughput.Egress; v < 0 {
		errList = append(errList, field.Invalid(throughput.Child("egress"), v, "must not be negative"))
	}
	hosts := field.NewPath("status", "hosts")
	if len(runner.Status.Hosts) > v1alpha1.MaxRunnerHosts {
		errList = append(errList, field.TooMany(hosts, len(runner.Status.Hosts), v1alpha1.MaxRunnerHosts))
	}
	for i, host := range runner.Status.Hosts {
		p := hosts.Index(i)
		if host.Host == "" {
			errList = append(errList, field.Required(p.Child("host"), ""))
		}
		switch host.Direction {
		case v1alpha1.RunnerHostSource, v1alpha1.RunnerHostDestination:
		default:
			errList = append(errList, field.NotSupported(p.Child("direction"), host.Direction,
				[]v1alpha1.RunnerHostDirection{v1alpha1.RunnerHostSource, v1alpha1.RunnerHostDestination}))
		}
		if host.Throughput < 0 {
			errList = append(errList, field.Invalid(p.Child("throughput"), host.Throughput, "must not be negative"))
		}
	}
	return errList
}

// WarningsOnCreate returns warnings for the creation of the given object.
func (*runnerStrategy) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string { return nil }

func (*runnerStrategy) AllowCreateOnUpdate() bool {
	return false
}

func (*runnerStrategy) AllowUnconditionalUpdate() bool {
	return false
}

func (*runnerStrategy) Canonicalize(obj runtime.Object) {
	runner := obj.(*v1alpha1.Runner)

	if runner.Status.Phase == "" {
		runner.Status.Phase = v1alpha1.RunnerPhaseReady
	}
}

func (s *runnerStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	return s.Validate(ctx, obj)
}

// WarningsOnUpdate returns warnings for the given update.
func (*runnerStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}

func (*runnerStrategy) ConvertToTable(ctx context.Context, object runtime.Object, tableOptions runtime.Object) (*metav1.Table, error) {
	table := &metav1.Table{}

	if m, err := meta.ListAccessor(object); err == nil {
		table.ResourceVersion = m.GetResourceVersion()
		table.Continue = m.GetContinue()
		table.RemainingItemCount = m.GetRemainingItemCount()
	} else {
		if m, err := meta.CommonAccessor(object); err == nil {
			table.ResourceVersion = m.GetResourceVersion()
		}
	}

	opt, ok := tableOptions.(*metav1.TableOptions)
	if !ok {
		opt = &metav1.TableOptions{}
	}
	if !opt.NoHeaders {
		table.ColumnDefinitions = []metav1.TableColumnDefinition{
			{Name: "Name", Type: "string", Format: "name", Description: "Name of the runner"},
			{Name: "Phase", Type: "string", Description: "Current phase of the runner"},
			{Name: "Capacity", Type: "string", Description: "Chunks the runner runs at once"},
			{Name: "Ingress", Type: "string", Description: "Bytes per second downloaded lately"},
			{Name: "Heartbeat", Type: "string", Description: "Time since the last heartbeat"},
			{Name: "Version", Type: "string", Description: "Version of the runner"},
			{Name: "Age", Type: "date", Description: "Creation timestamp of the runner"},
		}
	}

	fn := func(obj runtime.Object) error {
		runner, ok := obj.(*v1alpha1.Runner)
		if !ok {
			return fmt.Errorf("expected *v1alpha1.Runner, got %T", obj)
		}

		phase := string(runner.Status.Phase)
		if runner.Spec.Unschedulable {
			phase += ",Unschedulable"
		}
		capacity := "<none>"
		if len(runner.Status.Capacity) != 0 {
			parts := make([]string, 0, len(runner.Status.Capacity))
			for _, name := range slices.Sorted(maps.Keys(runner.Status.Capacity)) {
				parts = append(parts, fmt.Sprintf("%s=%d", name, runner.Status.Capacity[name]))
			}
			capacity = strings.Join(parts, ",")
		}
		heartbeat := "<none>"
		if !runner.Status.HeartbeatTime.IsZero() {
			heartbeat = time.Since(runner.Status.HeartbeatTime.Time).Truncate(time.Second).String()
		}

		row := metav1.TableRow{
			Cells: []interface{}{
				runner.Name,
				phase,
				capacity,
				resource.NewQuantity(runner.Status.Throughput.Ingress, resource.BinarySI).String() + "/s",
				heartbeat,
				runner.Status.Version,
				time.Since(runner.CreationTimestamp.Time).Truncate(time.Second).String(),
			},
		}

		switch opt.IncludeObject {
		case metav1.IncludeMetadata, "":
			partial := &metav1.PartialObjectMetadata{
				ObjectMeta: runner.ObjectMeta,
			}
			row.Object = runtime.RawExtension{Object: partial}
		case metav1.IncludeObject:
			row.Object = runtime.RawExtension{Object: runner}
		}

		table.Rows = append(table.Rows, row)
		return nil
	}

	switch {
	case meta.IsListType(object):
		if err := meta.EachListItem(object, fn); err != nil {
			return nil, err
		}
	default:
		if err := fn(object); err != nil {
			return nil, err
		}
	}

	return table, nil
}

type runnerStatusStrategy struct {
	*runnerStrategy
}

// NewStatusStrategy creates a runnerStatusStrategy instance.
func NewStatusStrategy(strategy *runnerStrategy) *runnerStatusStrategy {
	return &runnerStatusStrategy{strategy}
}

// PrepareForUpdate clears fields that are not allowed to be set by end users on update of status.
func (*runnerStatusStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	newRunner := obj.(*v1alpha1.Runner)
	oldRunner := old.(*v1alpha1.Runner)

	// Status changes are not allowed to update spec
	newRunner.Spec = oldRunner.Spec
}

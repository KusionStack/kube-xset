/*
 * Copyright 2024-2026 KusionStack Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package synccontrols

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"kusionstack.io/kube-xset/api"
	xsetpatches "kusionstack.io/kube-xset/patches"
)

func TestConvergeRetiredPatchReferencesRewritesInstanceVector(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0","b":"0"}}`)
	r1 := multiPatchTestRevision("r1", 2, `{"spec":{"a":"1","b":"0"}}`)
	r2 := multiPatchTestRevision("r2", 3, `{"spec":{"a":"0","b":"2"}}`)
	zero := int32(0)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{
		multiPatchTestPatch(t, "p2", `.spec.b`, `"2"`, `"0"`, zero),
	}}
	retired := multiPatchTestPatch(t, "p1", `.spec.a`, `"1"`, `"0"`, zero)

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default",
		Name:      "instance-0",
		Labels: map[string]string{
			appsv1.ControllerRevisionHashLabelKey: "r1",
			"patch/p1":                            "apply",
		},
	}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	detail := &api.ContextDetail{ID: 0, Data: map[string]string{
		testContextKey(api.EnumRevisionContextDataKey): "r1",
	}}
	contexts := &syncControlTestResourceContexts{}
	control := &RealSyncControl{
		xControl:               &syncControlTestTargetControl{},
		resourceContextControl: contexts,
	}
	syncContext := &SyncContext{
		Revisions:       []*appsv1.ControllerRevision{r0, r1, r2},
		UpdatedRevision: r2,
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{0: detail},
	}
	identities := []multiPatchIdentity{{
		ID:           0,
		RevisionName: "r1",
		Labels:       map[string]string{appsv1.ControllerRevisionHashLabelKey: "r1", "patch/p1": "apply"},
	}}

	converged, err := control.convergeRetiredPatchReferences(
		context.Background(), syncControlTestOwner(), syncContext, plan, identities,
		[]api.PatchRevision{retired}, multiPatchTestRevisionBuilder, "patch/",
	)
	if err != nil {
		t.Fatalf("convergeRetiredPatchReferences() error = %v", err)
	}
	if converged[0].RevisionName != "r0" {
		t.Fatalf("identity revision = %q, want r0 (base without the retired patch)", converged[0].RevisionName)
	}
	if got := wrapper.GetLabels()[appsv1.ControllerRevisionHashLabelKey]; got != "r0" {
		t.Fatalf("instance revision label = %q, want r0", got)
	}
	if _, exists := wrapper.GetLabels()["patch/p1"]; exists {
		t.Fatalf("retired command label survived convergence: %#v", wrapper.GetLabels())
	}
	if got, _ := detail.Get(testContextKey(api.EnumRevisionContextDataKey)); got != "r0" {
		t.Fatalf("resource context revision = %q, want r0", got)
	}
}

func TestConvergeRetiredPatchReferencesLeavesResolvableInstancesAlone(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0","b":"0"}}`)
	r2 := multiPatchTestRevision("r2", 3, `{"spec":{"a":"1","b":"2"}}`)
	zero := int32(0)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{
		multiPatchTestPatch(t, "p1", `.spec.a`, `"1"`, `"0"`, zero),
		multiPatchTestPatch(t, "p2", `.spec.b`, `"2"`, `"0"`, zero),
	}}
	retired := multiPatchTestPatch(t, "p9", `.spec.c`, `"9"`, `"0"`, zero)

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default",
		Name:      "instance-0",
		Labels:    map[string]string{appsv1.ControllerRevisionHashLabelKey: "r2"},
	}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	control := &RealSyncControl{
		xControl:               &syncControlTestTargetControl{},
		resourceContextControl: &syncControlTestResourceContexts{},
	}
	syncContext := &SyncContext{
		Revisions:       []*appsv1.ControllerRevision{r0, r2},
		UpdatedRevision: r2,
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{},
	}
	identities := []multiPatchIdentity{{
		ID:           0,
		RevisionName: "r2",
		Labels:       map[string]string{appsv1.ControllerRevisionHashLabelKey: "r2"},
	}}

	converged, err := control.convergeRetiredPatchReferences(
		context.Background(), syncControlTestOwner(), syncContext, plan, identities,
		[]api.PatchRevision{retired}, multiPatchTestRevisionBuilder, "patch/",
	)
	if err != nil {
		t.Fatalf("convergeRetiredPatchReferences() error = %v", err)
	}
	if converged[0].RevisionName != "r2" {
		t.Fatalf("identity revision = %q, want unchanged r2", converged[0].RevisionName)
	}
	if got := wrapper.GetLabels()[appsv1.ControllerRevisionHashLabelKey]; got != "r2" {
		t.Fatalf("instance revision label = %q, want unchanged r2", got)
	}
}

// TestConvergeRetiredPatchReferencesDecodesNestedTemplateLayout covers workloads
// whose revision payload nests the instance template, so patch paths are not
// rooted at the payload itself. Decoding therefore has to go through the
// revision builder instead of relying on the payload layout.
func TestConvergeRetiredPatchReferencesDecodesNestedTemplateLayout(t *testing.T) {
	zero := int32(0)
	artifact := multiPatchTestPatch(t, "p-artifact", `.spec.runtime.artifact`, `"v2"`, `"v1"`, zero)
	env := multiPatchTestPatch(t, "p-env", `.spec.runtime.env`,
		`[{"name":"LOG_LEVEL","value":"debug"}]`, `[{"name":"LOG_LEVEL","value":"info"}]`, zero)

	base := nestedTemplateRevision(t, "r0", 1, nil, nil)
	artifactOnly := nestedTemplateRevision(t, "r1", 2, base, []api.PatchRevision{artifact})
	artifactAndEnv := nestedTemplateRevision(t, "r2", 3, base, []api.PatchRevision{artifact, env})
	// Head is the rewound template: the artifact patch was cancelled while the
	// env patch stays active.
	head := nestedTemplateRevision(t, "r3", 4, base, []api.PatchRevision{env})

	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{env}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default",
		Name:      "instance-0",
		Labels:    map[string]string{appsv1.ControllerRevisionHashLabelKey: "r2"},
	}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	control := &RealSyncControl{
		xControl:               &syncControlTestTargetControl{},
		resourceContextControl: &syncControlTestResourceContexts{},
	}
	syncContext := &SyncContext{
		Revisions:       []*appsv1.ControllerRevision{base, artifactOnly, artifactAndEnv, head},
		UpdatedRevision: head,
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{},
	}
	identities := []multiPatchIdentity{{
		ID:           0,
		RevisionName: "r2",
		Labels:       map[string]string{appsv1.ControllerRevisionHashLabelKey: "r2"},
	}}

	converged, err := control.convergeRetiredPatchReferences(
		context.Background(), syncControlTestOwner(), syncContext, plan, identities,
		[]api.PatchRevision{artifact}, nestedTemplateRevisionBuilder, "patch/",
	)
	if err != nil {
		t.Fatalf("convergeRetiredPatchReferences() error = %v", err)
	}
	if converged[0].RevisionName != "r3" {
		t.Fatalf("identity revision = %q, want r3 (artifact rewound, env kept)", converged[0].RevisionName)
	}
	if got := wrapper.GetLabels()[appsv1.ControllerRevisionHashLabelKey]; got != "r3" {
		t.Fatalf("instance revision label = %q, want r3", got)
	}
}

func nestedTemplatePayload(artifact, level string) string {
	return fmt.Sprintf(
		`{"spec":{"template":{"spec":{"runtime":{"artifact":%q,"env":[{"name":"LOG_LEVEL","value":%q}]}}}}}`,
		artifact, level)
}

func nestedTemplateRevision(
	t *testing.T,
	name string,
	revision int64,
	base *appsv1.ControllerRevision,
	patches []api.PatchRevision,
) *appsv1.ControllerRevision {
	t.Helper()
	if base == nil {
		base = multiPatchTestRevision("base", 0, nestedTemplatePayload("v1", "info"))
	}
	result, err := nestedTemplateRevisionBuilder(base, patches, name)
	if err != nil {
		t.Fatalf("build revision %s: %v", name, err)
	}
	if base.Name != "base" {
		result.Revision = revision
	}
	return result
}

// nestedTemplateRevisionBuilder mirrors a workload whose revisions wrap the
// instance template in spec.template, which is where patch paths are rooted.
func nestedTemplateRevisionBuilder(
	base *appsv1.ControllerRevision,
	patchSet []api.PatchRevision,
	name string,
) (*appsv1.ControllerRevision, error) {
	var payload map[string]interface{}
	if err := json.Unmarshal(base.Data.Raw, &payload); err != nil {
		return nil, fmt.Errorf("decode base revision %q: %w", base.Name, err)
	}
	spec, ok := payload["spec"].(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("base revision %q has no object spec", base.Name)
	}
	templateRaw, err := json.Marshal(spec["template"])
	if err != nil {
		return nil, fmt.Errorf("encode base template: %w", err)
	}
	for i := range patchSet {
		if templateRaw, err = xsetpatches.Apply(templateRaw, patchSet[i].Patch); err != nil {
			return nil, fmt.Errorf("apply patch %q: %w", patchSet[i].ID, err)
		}
	}
	var template interface{}
	if err := json.Unmarshal(templateRaw, &template); err != nil {
		return nil, fmt.Errorf("decode desired template: %w", err)
	}
	spec["template"] = template
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode revision: %w", err)
	}
	result := base.DeepCopy()
	result.Name = name
	result.Data.Raw = raw
	return result, nil
}

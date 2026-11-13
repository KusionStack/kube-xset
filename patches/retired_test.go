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

package patches

import (
	"reflect"
	"testing"

	"kusionstack.io/kube-xset/api"
)

func TestMarshalParseRetiredPatchesRoundTrip(t *testing.T) {
	patches := []api.PatchRevision{
		testPatch(t, "p2", `.spec.b`, `"2"`, `"0"`),
		testPatch(t, "p1", `.spec.a`, `"1"`, `"0"`),
	}
	raw, err := MarshalRetiredPatches(patches)
	if err != nil {
		t.Fatalf("MarshalRetiredPatches() error = %v", err)
	}
	if raw == "" {
		t.Fatal("MarshalRetiredPatches() encoded empty payload")
	}

	decoded, err := ParseRetiredPatches(raw)
	if err != nil {
		t.Fatalf("ParseRetiredPatches() error = %v", err)
	}
	if got := RetiredPatchIDs(decoded); !reflect.DeepEqual(got, []string{"p1", "p2"}) {
		t.Fatalf("decoded retired IDs = %#v, want [p1 p2]", got)
	}

	empty, err := MarshalRetiredPatches(nil)
	if err != nil || empty != "" {
		t.Fatalf("MarshalRetiredPatches(nil) = %q, %v, want empty string without error", empty, err)
	}
	decoded, err = ParseRetiredPatches("")
	if err != nil || len(decoded) != 0 {
		t.Fatalf("ParseRetiredPatches(\"\") = %#v, %v, want empty", decoded, err)
	}
}

func TestParseRetiredPatchesRejectsMalformedAnnotation(t *testing.T) {
	if _, err := ParseRetiredPatches("{not json"); err == nil {
		t.Fatal("ParseRetiredPatches() error = nil, want decode failure")
	}
}

func TestMergeRetiredPatchesKeepsFirstOccurrencePerID(t *testing.T) {
	first := testPatch(t, "p1", `.spec.a`, `"1"`, `"0"`)
	second := testPatch(t, "p2", `.spec.b`, `"2"`, `"0"`)
	duplicate := first
	duplicate.Patch = second.Patch

	merged := MergeRetiredPatches([]api.PatchRevision{first}, []api.PatchRevision{duplicate, second})
	if got := RetiredPatchIDs(merged); !reflect.DeepEqual(got, []string{"p1", "p2"}) {
		t.Fatalf("merged IDs = %#v, want [p1 p2]", got)
	}
	if !reflect.DeepEqual(merged[0].Patch, first.Patch) {
		t.Fatal("MergeRetiredPatches() replaced the first occurrence instead of keeping it")
	}

	raw, err := MarshalRetiredPatches(merged)
	if err != nil {
		t.Fatalf("MarshalRetiredPatches() error = %v", err)
	}
	again, err := MarshalRetiredPatches(merged)
	if err != nil || raw != again {
		t.Fatalf("retired payload is not byte-stable across reinvocations: %q vs %q", raw, again)
	}
}

func TestConvergePatchIDsDropsRetiredOnly(t *testing.T) {
	tests := []struct {
		name    string
		current []string
		retired []string
		want    []string
	}{
		{name: "no retired", current: []string{"p2", "p1"}, want: []string{"p1", "p2"}},
		{name: "drop retired", current: []string{"p1", "p2"}, retired: []string{"p1"}, want: []string{"p2"}},
		{name: "retired absent from vector", current: []string{"p2"}, retired: []string{"p1"}, want: []string{"p2"}},
		{name: "drop all", current: []string{"p1"}, retired: []string{"p1"}, want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ConvergePatchIDs(tt.current, tt.retired); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("ConvergePatchIDs(%v, %v) = %#v, want %#v", tt.current, tt.retired, got, tt.want)
			}
		})
	}
}

func TestStripRetiredPatchesUnwindsOnlyAppliedPatches(t *testing.T) {
	p1 := testPatch(t, "p1", `.spec.a`, `"1"`, `"0"`)
	withPatch := []byte(`{"spec":{"a":"1","b":"0"}}`)
	withoutPatch := []byte(`{"spec":{"a":"0","b":"2"}}`)

	stripped, err := StripRetiredPatches(withPatch, []api.PatchRevision{p1})
	if err != nil {
		t.Fatalf("StripRetiredPatches() error = %v", err)
	}
	assertJSONEqual(t, stripped, []byte(`{"spec":{"a":"0","b":"0"}}`))

	unchanged, err := StripRetiredPatches(withoutPatch, []api.PatchRevision{p1})
	if err != nil {
		t.Fatalf("StripRetiredPatches() error = %v", err)
	}
	assertJSONEqual(t, unchanged, withoutPatch)

	untouched, err := StripRetiredPatches(withPatch, nil)
	if err != nil {
		t.Fatalf("StripRetiredPatches(nil) error = %v", err)
	}
	assertJSONEqual(t, untouched, withPatch)
}

func TestStripRetiredPatchesUnwindsOverlappingEntriesNewestFirst(t *testing.T) {
	// Both patches touch .spec.a, so a single pass cannot unwind the nested
	// values; repeated passes must converge regardless of list order.
	outer := testPatch(t, "outer", `.spec.a`, `"1"`, `"0"`)
	inner := testPatch(t, "inner", `.spec.a`, `"2"`, `"1"`)
	payload := []byte(`{"spec":{"a":"2"}}`)

	stripped, err := StripRetiredPatches(payload, []api.PatchRevision{inner, outer})
	if err != nil {
		t.Fatalf("StripRetiredPatches() error = %v", err)
	}
	assertJSONEqual(t, stripped, []byte(`{"spec":{"a":"0"}}`))
}

func TestPlanWithPatchesAppendsMissingEntries(t *testing.T) {
	p1 := testPatch(t, "p1", `.spec.a`, `"1"`, `"0"`)
	p2 := testPatch(t, "p2", `.spec.b`, `"2"`, `"0"`)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{p2}}

	merged := PlanWithPatches(plan, []api.PatchRevision{p1, p2})
	if len(merged.ActivePatches) != 2 {
		t.Fatalf("merged active patches = %#v, want p1 and p2", merged.ActivePatches)
	}
	if len(plan.ActivePatches) != 1 {
		t.Fatalf("PlanWithPatches() mutated its input: %#v", plan.ActivePatches)
	}
	if merged.ActivePatches[0].ID != "p2" || merged.ActivePatches[1].ID != "p1" {
		t.Fatalf("merged order = %#v, want existing entry first", merged.ActivePatches)
	}
	if got := PlanWithPatches(nil, nil); got == nil || len(got.ActivePatches) != 0 {
		t.Fatalf("PlanWithPatches(nil, nil) = %#v, want empty plan", got)
	}
}

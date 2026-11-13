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
	"encoding/json"
	"fmt"

	"kusionstack.io/kube-xset/api"
)

// RetiredPatchIDs returns the sorted IDs of cancelled journal entries.
func RetiredPatchIDs(patches []api.PatchRevision) []string {
	if len(patches) == 0 {
		return nil
	}
	ids := make([]string, 0, len(patches))
	for i := range patches {
		if patches[i].ID != "" {
			ids = append(ids, patches[i].ID)
		}
	}
	return canonicalIDs(ids)
}

// ConvergePatchIDs removes retired patches from an instance vector. Deleting a
// journal entry never rolls an instance back: its recorded vector simply drops
// the cancelled patch, which is exactly a catalog subset because the retired
// entry used to be an active patch.
func ConvergePatchIDs(current, retired []string) []string {
	if len(retired) == 0 {
		return canonicalIDs(current)
	}
	drop := make(map[string]struct{}, len(retired))
	for _, id := range retired {
		drop[id] = struct{}{}
	}
	kept := make([]string, 0, len(current))
	for _, id := range canonicalIDs(current) {
		if _, exists := drop[id]; exists {
			continue
		}
		kept = append(kept, id)
	}
	return kept
}

// StripRetiredPatches removes the effect of cancelled patches from a template
// payload and returns the payload an instance would carry if it never had them.
//
// A retired patch is only stripped when the payload actually carries it: its
// reverse patch is applied and the forward patch is replayed, which must
// reproduce the input byte-for-byte in JSON terms. Patches are stripped in
// repeated passes so overlapping retired field sets unwind newest first
// regardless of the order recorded in the annotation.
func StripRetiredPatches(payload []byte, patches []api.PatchRevision) ([]byte, error) {
	result := append([]byte(nil), payload...)
	for pass := 0; pass < len(patches); pass++ {
		changed := false
		for i := range patches {
			reverted, err := Apply(result, patches[i].ReversePatch)
			if err != nil {
				continue
			}
			restored, err := Apply(reverted, patches[i].Patch)
			if err != nil || !jsonEqual(restored, result) {
				continue
			}
			result = reverted
			changed = true
		}
		if !changed {
			break
		}
	}
	return result, nil
}

// PlanWithPatches returns a copy of plan with extra entries appended when their
// IDs are not already present. It is used to rebuild the pre-deletion catalog
// needed to decode instance vectors that still mention a retired patch.
func PlanWithPatches(plan *api.RevisionPlan, extra []api.PatchRevision) *api.RevisionPlan {
	result := normalizePlan(plan)
	if len(extra) == 0 {
		return result
	}
	seen := make(map[string]struct{}, len(result.ActivePatches))
	for i := range result.ActivePatches {
		seen[result.ActivePatches[i].ID] = struct{}{}
	}
	for i := range extra {
		if extra[i].ID == "" {
			continue
		}
		if _, exists := seen[extra[i].ID]; exists {
			continue
		}
		seen[extra[i].ID] = struct{}{}
		result.ActivePatches = append(result.ActivePatches, extra[i])
	}
	return result
}

// ParseRetiredPatches decodes the retired patch annotation.
func ParseRetiredPatches(raw string) ([]api.PatchRevision, error) {
	if raw == "" {
		return nil, nil
	}
	var patches []api.PatchRevision
	if err := json.Unmarshal([]byte(raw), &patches); err != nil {
		return nil, fmt.Errorf("decode retired patches: %w", err)
	}
	return MergeRetiredPatches(nil, patches), nil
}

// MarshalRetiredPatches encodes the retired patch annotation, returning an
// empty string when there is nothing to record.
func MarshalRetiredPatches(patches []api.PatchRevision) (string, error) {
	patches = MergeRetiredPatches(nil, patches)
	if len(patches) == 0 {
		return "", nil
	}
	raw, err := json.Marshal(patches)
	if err != nil {
		return "", fmt.Errorf("encode retired patches: %w", err)
	}
	return string(raw), nil
}

// MergeRetiredPatches unions two retired patch lists by ID, keeping the first
// occurrence so a re-invoked admission request stays byte-stable.
func MergeRetiredPatches(existing, incoming []api.PatchRevision) []api.PatchRevision {
	if len(existing) == 0 && len(incoming) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(existing)+len(incoming))
	result := make([]api.PatchRevision, 0, len(existing)+len(incoming))
	for _, list := range [][]api.PatchRevision{existing, incoming} {
		for i := range list {
			patch := list[i]
			if patch.ID == "" {
				continue
			}
			if _, exists := seen[patch.ID]; exists {
				continue
			}
			seen[patch.ID] = struct{}{}
			result = append(result, patch)
		}
	}
	return result
}

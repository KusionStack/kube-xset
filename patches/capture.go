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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"kusionstack.io/kube-xset/api"
)

const DefaultMaxActivePatches = 8

type CaptureOptions struct {
	SourceResourceVersion string
	PatchID               string
	OldReplicas           int32
	Replicas              int32
	Schema                Schema
	MaxActivePatches      int

	// DefaultRollout seeds the rollout of a patch created by this update.
	// Existing journal entries always keep their user-owned rollout. A nil
	// value preserves the historical default: ByPartition with the partition
	// set to the current replica count.
	DefaultRollout *api.PatchRolloutStrategy
}

type CaptureResult struct {
	Template []byte
	Plan     *api.RevisionPlan
	PatchID  string
	Canceled bool
	// Retired lists journal entries deleted by this update. The plan no longer
	// contains them, so adapters must persist these payloads (the retired patch
	// annotation) for the sync control to converge instance vectors.
	Retired []api.PatchRevision
}

// CaptureUpdate classifies one workload update. System-owned journal fields
// are reconstructed from oldPlan, while user-owned rollout changes are merged
// from currentPlan. The same sourceResourceVersion is an idempotent upsert key
// for Admission IfNeeded reinvocation.
func CaptureUpdate(oldTemplate, currentTemplate []byte, oldPlan, currentPlan *api.RevisionPlan, options CaptureOptions) (*CaptureResult, error) {
	if options.SourceResourceVersion == "" {
		return nil, fmt.Errorf("sourceResourceVersion must not be empty")
	}
	oldPlan = normalizePlan(oldPlan)
	currentPlan = normalizePlan(currentPlan)
	if err := validateModeTransition(oldPlan, currentPlan); err != nil {
		return nil, err
	}
	if oldPlan.Mode == "" && currentPlan.Mode == api.RevisionModeConcurrentPatches && !jsonEqual(oldTemplate, currentTemplate) {
		return nil, fmt.Errorf("cannot enable %q mode in the same update as a template change", api.RevisionModeConcurrentPatches)
	}
	if oldPlan.Mode == api.RevisionModeConcurrentPatches && currentPlan.Mode == "" && !jsonEqual(oldTemplate, currentTemplate) {
		return nil, fmt.Errorf("cannot disable %q mode in the same update as a template change", api.RevisionModeConcurrentPatches)
	}

	patchID := options.PatchID
	if patchID == "" {
		patchID = PatchIDForSource(options.SourceResourceVersion)
	}
	journal, retired, err := mergeOwnedJournal(oldPlan, currentPlan, options.SourceResourceVersion, patchID)
	if err != nil {
		return nil, err
	}
	resultPlan := &api.RevisionPlan{Mode: currentPlan.Mode, ActivePatches: journal}
	// Scale-out policy belongs to every already-active patch, regardless of
	// whether this API update also changes the template or withdraws a patch.
	// Otherwise a combined scale+template update would skip DoNotApply and the
	// newly allocated identities could join an older patch on the next plan.
	applyScaleOutPolicy(resultPlan, options.OldReplicas, options.Replicas)

	changedTargets, err := findTargetStateTransitions(oldPlan, resultPlan)
	if err != nil {
		return nil, err
	}
	if len(changedTargets) != 0 || len(retired) != 0 {
		return captureJournalTransitions(oldTemplate, currentTemplate, resultPlan, changedTargets, retired)
	}

	forward, reverse, fieldSet, err := BuildPatchPair(oldTemplate, currentTemplate, options.Schema)
	if err != nil {
		return nil, fmt.Errorf("build template patch: %w", err)
	}
	if len(fieldSet) == 0 {
		if err := ValidateRevisionPlan(resultPlan); err != nil {
			return nil, err
		}
		return &CaptureResult{Template: append([]byte(nil), currentTemplate...), Plan: resultPlan}, nil
	}

	owners, err := JournalFieldSetConflicts(fieldSet, resultPlan.ActivePatches)
	if err != nil {
		return nil, err
	}
	if len(owners) != 0 {
		if len(owners) == 1 {
			owner := findPatch(resultPlan, owners[0])
			if owner != nil && DefaultRollout(owner.Rollout).TargetState == api.PatchTargetStateApplied {
				restored, applyErr := Apply(oldTemplate, owner.ReversePatch)
				if applyErr == nil && jsonEqual(restored, currentTemplate) && sameStringSet(fieldSet, owner.FieldSet) {
					markWithdrawing(owner)
					if err := ValidateRevisionPlan(resultPlan); err != nil {
						return nil, err
					}
					return &CaptureResult{
						Template: append([]byte(nil), currentTemplate...),
						Plan:     resultPlan,
						PatchID:  owner.ID,
						Canceled: true,
					}, nil
				}
			}
		}
		return nil, fmt.Errorf("template field conflict with active patches %v", owners)
	}

	limit := options.MaxActivePatches
	if limit <= 0 {
		limit = DefaultMaxActivePatches
	}
	if len(resultPlan.ActivePatches) >= limit {
		return nil, fmt.Errorf("active patch limit %d reached", limit)
	}
	entry := api.PatchRevision{
		ID:                    patchID,
		SourceResourceVersion: options.SourceResourceVersion,
		Patch:                 forward,
		ReversePatch:          reverse,
		FieldSet:              fieldSet,
		Rollout:               defaultPatchRollout(options),
	}
	resultPlan.ActivePatches = append(resultPlan.ActivePatches, entry)
	if err := ValidateRevisionPlan(resultPlan); err != nil {
		return nil, err
	}
	return &CaptureResult{
		Template: append([]byte(nil), currentTemplate...),
		Plan:     resultPlan,
		PatchID:  patchID,
	}, nil
}

// defaultPatchRollout returns the rollout of the patch captured by this update.
// Callers may override the historical ByPartition default, for example to
// require explicit per-instance by-label commands before any instance changes.
func defaultPatchRollout(options CaptureOptions) api.PatchRolloutStrategy {
	if options.DefaultRollout == nil {
		partition := options.Replicas
		return api.PatchRolloutStrategy{
			TargetState:       api.PatchTargetStateApplied,
			NewInstancePolicy: api.PatchNewInstancePolicyApply,
			Type:              api.PatchRolloutStrategyTypeByPartition,
			ByPartition:       &api.PatchByPartition{Partition: &partition},
		}
	}
	return cloneRollout(DefaultRollout(*options.DefaultRollout))
}

func cloneRollout(rollout api.PatchRolloutStrategy) api.PatchRolloutStrategy {
	result := rollout
	if rollout.ByPartition != nil {
		partition := *rollout.ByPartition
		if rollout.ByPartition.Partition != nil {
			value := *rollout.ByPartition.Partition
			partition.Partition = &value
		}
		result.ByPartition = &partition
	}
	if rollout.ByLabel != nil {
		label := *rollout.ByLabel
		result.ByLabel = &label
	}
	return result
}

func normalizePlan(plan *api.RevisionPlan) *api.RevisionPlan {
	if plan == nil {
		return &api.RevisionPlan{}
	}
	raw, _ := json.Marshal(plan)
	copy := &api.RevisionPlan{}
	_ = json.Unmarshal(raw, copy)
	return copy
}

func validateModeTransition(oldPlan, currentPlan *api.RevisionPlan) error {
	if oldPlan.Mode == "" {
		if currentPlan.Mode == "" || currentPlan.Mode == api.RevisionModeConcurrentPatches {
			return nil
		}
		return fmt.Errorf("unsupported revision mode %q", currentPlan.Mode)
	}
	if oldPlan.Mode != api.RevisionModeConcurrentPatches {
		return fmt.Errorf("unsupported old revision mode %q", oldPlan.Mode)
	}
	if currentPlan.Mode == "" {
		if len(oldPlan.ActivePatches) != 0 || len(currentPlan.ActivePatches) != 0 {
			return fmt.Errorf("revision mode %q cannot be disabled while active patches remain", oldPlan.Mode)
		}
		return nil
	}
	if currentPlan.Mode != oldPlan.Mode {
		return fmt.Errorf("revision mode %q cannot be changed to %q", oldPlan.Mode, currentPlan.Mode)
	}
	return nil
}

func mergeOwnedJournal(oldPlan, currentPlan *api.RevisionPlan, source, patchID string) ([]api.PatchRevision, []api.PatchRevision, error) {
	oldByID := make(map[string]api.PatchRevision, len(oldPlan.ActivePatches))
	for i := range oldPlan.ActivePatches {
		oldByID[oldPlan.ActivePatches[i].ID] = oldPlan.ActivePatches[i]
	}
	currentByID := make(map[string]api.PatchRevision, len(currentPlan.ActivePatches))
	for i := range currentPlan.ActivePatches {
		patch := currentPlan.ActivePatches[i]
		if _, exists := currentByID[patch.ID]; exists {
			return nil, nil, fmt.Errorf("duplicate patch id %q", patch.ID)
		}
		currentByID[patch.ID] = patch
	}

	journal := make([]api.PatchRevision, 0, len(oldPlan.ActivePatches))
	retired := make([]api.PatchRevision, 0)
	for i := range oldPlan.ActivePatches {
		oldPatch := oldPlan.ActivePatches[i]
		currentPatch, exists := currentByID[oldPatch.ID]
		if !exists {
			// Deleting an entry cancels the patch instead of withdrawing it:
			// the journal forgets the patch and the adapter records it as
			// retired so the sync control can rewrite instance vectors from
			// `current - id` without rolling anything back.
			retired = append(retired, oldPatch)
			continue
		}
		if !sameSystemFields(oldPatch, currentPatch) {
			return nil, nil, fmt.Errorf("system-owned fields of patch %q cannot be modified", oldPatch.ID)
		}
		oldPatch.Rollout = currentPatch.Rollout
		journal = append(journal, oldPatch)
	}

	for i := range currentPlan.ActivePatches {
		currentPatch := currentPlan.ActivePatches[i]
		if _, existed := oldByID[currentPatch.ID]; existed {
			continue
		}
		// A reinvoked admission request may already contain the entry inserted
		// by the previous invocation. Drop it and deterministically rebuild it.
		if currentPatch.SourceResourceVersion == source && currentPatch.ID == patchID {
			continue
		}
		return nil, nil, fmt.Errorf("system-owned patch %q cannot be added by the caller", currentPatch.ID)
	}
	return journal, retired, nil
}

func sameSystemFields(left, right api.PatchRevision) bool {
	return left.ID == right.ID &&
		left.SourceResourceVersion == right.SourceResourceVersion &&
		reflect.DeepEqual(left.Patch, right.Patch) &&
		reflect.DeepEqual(left.ReversePatch, right.ReversePatch) &&
		reflect.DeepEqual(left.FieldSet, right.FieldSet)
}

func findTargetStateTransitions(oldPlan, currentPlan *api.RevisionPlan) ([]*api.PatchRevision, error) {
	oldByID := make(map[string]api.PatchRevision, len(oldPlan.ActivePatches))
	for i := range oldPlan.ActivePatches {
		oldByID[oldPlan.ActivePatches[i].ID] = oldPlan.ActivePatches[i]
	}
	changed := make([]*api.PatchRevision, 0)
	for i := range currentPlan.ActivePatches {
		patch := &currentPlan.ActivePatches[i]
		oldPatch, exists := oldByID[patch.ID]
		if !exists {
			continue
		}
		oldTarget := DefaultRollout(oldPatch.Rollout).TargetState
		newTarget := DefaultRollout(patch.Rollout).TargetState
		if oldTarget == newTarget {
			continue
		}
		if oldTarget == api.PatchTargetStateAbsent || newTarget != api.PatchTargetStateAbsent {
			return nil, fmt.Errorf("patch %q cannot transition from %q to %q", patch.ID, oldTarget, newTarget)
		}
		changed = append(changed, patch)
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i].ID < changed[j].ID })
	return changed, nil
}

// captureJournalTransitions handles updates that remove head fields outside of
// a normal template diff: explicit `Applied -> Absent` withdrawals and deleted
// journal entries (retirement). Both rewind Head, and retirement additionally
// drops the entry from the plan instead of keeping it as a withdrawal.
func captureJournalTransitions(oldTemplate, currentTemplate []byte, plan *api.RevisionPlan, changed []*api.PatchRevision, retired []api.PatchRevision) (*CaptureResult, error) {
	reverted := make([]*api.PatchRevision, 0, len(changed)+len(retired))
	reverted = append(reverted, changed...)
	for i := range retired {
		// An already-withdrawn entry no longer contributes to Head, so there is
		// nothing to rewind and the template must stay untouched.
		if DefaultRollout(retired[i].Rollout).TargetState == api.PatchTargetStateApplied {
			reverted = append(reverted, &retired[i])
		}
	}
	sort.Slice(reverted, func(i, j int) bool { return reverted[i].ID < reverted[j].ID })

	expected := append([]byte(nil), oldTemplate...)
	ids := make([]string, 0, len(reverted))
	for _, patch := range reverted {
		var err error
		expected, err = Apply(expected, patch.ReversePatch)
		if err != nil {
			return nil, fmt.Errorf("apply reverse patch %q: %w", patch.ID, err)
		}
		ids = append(ids, patch.ID)
	}
	if !jsonEqual(currentTemplate, oldTemplate) && !jsonEqual(currentTemplate, expected) {
		return nil, fmt.Errorf("targetState transitions for patches %v conflict with unrelated template changes", ids)
	}
	for _, patch := range changed {
		markWithdrawing(patch)
	}
	if err := ValidateRevisionPlan(plan); err != nil {
		return nil, err
	}
	patchID := ""
	if len(changed)+len(retired) == 1 {
		if len(changed) == 1 {
			patchID = changed[0].ID
		} else {
			patchID = retired[0].ID
		}
	}
	return &CaptureResult{
		Template: expected,
		Plan:     plan,
		PatchID:  patchID,
		Canceled: true,
		Retired:  append([]api.PatchRevision(nil), retired...),
	}, nil
}

func markWithdrawing(patch *api.PatchRevision) {
	patch.Rollout = DefaultRollout(patch.Rollout)
	patch.Rollout.TargetState = api.PatchTargetStateAbsent
	patch.Rollout.Paused = false
	if patch.Rollout.Type == api.PatchRolloutStrategyTypeByPartition {
		zero := int32(0)
		if patch.Rollout.ByPartition == nil {
			patch.Rollout.ByPartition = &api.PatchByPartition{}
		}
		patch.Rollout.ByPartition.Partition = &zero
	}
}

func applyScaleOutPolicy(plan *api.RevisionPlan, oldReplicas, replicas int32) {
	delta := replicas - oldReplicas
	if delta <= 0 {
		return
	}
	for i := range plan.ActivePatches {
		patch := &plan.ActivePatches[i]
		rollout := DefaultRollout(patch.Rollout)
		if rollout.TargetState != api.PatchTargetStateApplied ||
			rollout.NewInstancePolicy != api.PatchNewInstancePolicyDoNotApply ||
			rollout.Type != api.PatchRolloutStrategyTypeByPartition || rollout.ByPartition == nil {
			continue
		}
		partition := int32(0)
		if rollout.ByPartition.Partition != nil {
			partition = *rollout.ByPartition.Partition
		}
		partition += delta
		if partition > replicas {
			partition = replicas
		}
		rollout.ByPartition.Partition = &partition
		patch.Rollout = rollout
	}
}

func findPatch(plan *api.RevisionPlan, id string) *api.PatchRevision {
	for i := range plan.ActivePatches {
		if plan.ActivePatches[i].ID == id {
			return &plan.ActivePatches[i]
		}
	}
	return nil
}

func PatchIDForSource(source string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(source) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	clean := strings.Trim(b.String(), "-")
	if clean == "" {
		clean = "rv"
	}
	sum := sha256.Sum256([]byte(source))
	suffix := hex.EncodeToString(sum[:5])
	if len(clean) > 42 {
		clean = strings.Trim(clean[:42], "-")
	}
	return "p-" + clean + "-" + suffix
}

func jsonEqual(left, right []byte) bool {
	leftValue, leftErr := decodeJSON(left)
	rightValue, rightErr := decodeJSON(right)
	return leftErr == nil && rightErr == nil && reflect.DeepEqual(leftValue, rightValue)
}

func sameStringSet(left, right []string) bool {
	left = append([]string(nil), left...)
	right = append([]string(nil), right...)
	sort.Strings(left)
	sort.Strings(right)
	return reflect.DeepEqual(left, right)
}

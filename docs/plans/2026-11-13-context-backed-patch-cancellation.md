# Context-backed Patch Cancellation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Cancel a deleted concurrent patch by changing only persisted identity intent in ResourceContext while preserving live target revision labels.

**Architecture:** Orphan patch statuses are durable cancellation tombstones. ResourceContext stores applied and desired patch vectors plus a deferred-update marker; live targets retain their actual revision until another update or recreation occurs.

**Tech Stack:** Go, controller-runtime, Kubernetes ControllerRevision, envtest integration tests.

**Spec:** `docs/plans/2026-11-13-context-backed-patch-cancellation-design.md`

## Global Constraints

- Do not use `xset.kusionstack.io/retired-patches` as a cancellation signal.
- Do not rewrite a live target's `controller-revision-hash` merely because a patch was deleted.
- Persist cancellation progress before removing its orphan patch status.
- Every production behavior change must be introduced by a failing test and covered by an E2E scenario.

## Review Focus

- A controller crash between context convergence and status persistence must retry safely.
- A deleted patch must not cause the generic updater to recreate a live target.
- A later genuine patch rollout must clear deferred state and still update the target.
- Placeholder/recreated identities must use the context desired vector, not the stale live revision.
- Multiple deleted patches and stale command labels must converge without requiring deleted patch diffs.

---

### Task 1: Persist authoritative patch vectors in ResourceContext

**Files:**
- Modify: `api/resourcecontext_types.go`
- Modify: `resourcecontexts/default_adapters.go`
- Modify: `resourcecontexts/resource_context.go`
- Test: `resourcecontexts/resource_context_test.go`

**Interfaces:**
- Produces context keys for applied patch IDs, desired patch IDs, and deferred patch update state.
- Produces canonical JSON encode/decode helpers for patch vectors.

- [ ] Write failing tests for vector round-trip, malformed data, and adapter key validation.
- [ ] Run focused tests and confirm failure is caused by missing context-vector support.
- [ ] Implement the resourcecontext keys and helpers.
- [ ] Run focused tests and confirm they pass.

### Task 2: Treat orphan patch statuses as cancellation tombstones

**Files:**
- Modify: `patches/capture.go`
- Modify: `synccontrols/multipatch.go`
- Replace/remove: retired-patch annotation helpers and sync path
- Test: `patches/e2e_test.go`
- Test: `synccontrols/multipatch_test.go`

**Interfaces:**
- Produces `PendingDeletedPatchIDs(plan, status) []string`.
- Preserves orphan statuses until identity context convergence is complete.

- [ ] Write failing tests proving physical deletion remains absent from spec while status survives.
- [ ] Run focused tests and confirm the current implementation drops the status or requires retired annotations.
- [ ] Implement status-difference detection and tombstone preservation.
- [ ] Run focused tests and confirm they pass.

### Task 3: Converge only ResourceContext and defer physical updates

**Files:**
- Modify: `synccontrols/multipatch.go`
- Modify: `synccontrols/multipatch_replace.go`
- Modify: `synccontrols/x_update.go`
- Create: `synccontrols/multipatch_cancellation.go`
- Test: `synccontrols/multipatch_test.go`
- Test: `synccontrols/multipatch_replace_test.go`
- Test: `patches/e2e_test.go`

**Interfaces:**
- Consumes pending deleted patch IDs and context vectors.
- Produces separate live execution and rebuild revisions.

- [ ] Write a failing E2E-style test proving the target label stays unchanged while context desired vector drops the patch.
- [ ] Write a failing restart test proving an already-converged context completes status cleanup idempotently.
- [ ] Implement vector migration, cancellation convergence, deferred-update suppression, and recreation behavior.
- [ ] Run focused and full kube-xset tests.

### Task 4: Integrate ASE adapters and admission

**Files in `modelops-controller`:**
- Modify: `pkg/controllers/ase/aseset/resourcecontext_adapter.go`
- Modify: `pkg/controllers/modelset/resourcecontext_adapter.go`
- Modify: `pkg/webhook/mutating/ase/ase_mutating.go`
- Modify: `pkg/webhook/validating/ase/ase_validating.go`
- Update: `go.mod`, `go.sum`, and `vendor/kusionstack.io/kube-xset/**`
- Test: ASE webhook unit tests

**Interfaces:**
- Consumes kube-xset context keys and deletion capture behavior.
- Removes all retired-patches annotation projection and validation.

- [ ] Add failing adapter and admission tests proving deletion produces no retired annotation.
- [ ] Update the local kube-xset dependency/vendor tree and ASE adapters.
- [ ] Run ASE webhook and adapter tests.

### Task 5: Real ASE E2E

**Files in `modelops-controller`:**
- Create/modify: `pkg/controllers/ase/integration/ase_deployment_multipatch_cancel_e2e_test.go`

**Interfaces:**
- Exercises real admission, ASEDeployment controller, ASESet controller, ASEInstance, and ResourceContext.

- [ ] Write the failing real-admission E2E before modelops production changes.
- [ ] Prove patch deletion removes the spec entry and produces no retired annotation.
- [ ] Prove an upgraded instance label remains unchanged while context desired vector excludes the patch.
- [ ] Prove the orphan patch status remains until all contexts converge, then disappears.
- [ ] Delete/recreate the instance and prove the new target uses the context revision without the canceled patch.
- [ ] Run the focused E2E, ASE package tests, kube-xset full tests, and modelops full tests; report unrelated failures separately.

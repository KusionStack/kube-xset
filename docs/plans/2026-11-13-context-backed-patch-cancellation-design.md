# Context-backed Patch Cancellation Design

## Goal

Deleting a `PatchRevision` from a `ConcurrentPatches` plan cancels future use
of that patch without changing the revision label or payload of an already
running target. The cancellation must survive controller restarts and must not
depend on an admission-written retired-patch annotation.

## State model

The target revision label remains the observation of the payload currently
running on a live target. ResourceContext becomes the durable identity intent
and stores:

- `AppliedPatchIDs`: the patch vector represented by the live target. It is
  updated only after a target is observed at the intended revision.
- `DesiredPatchIDs`: the patch vector to use for the next physical update or
  recreation.
- `Revision`: the revision materialized from `DesiredPatchIDs`.
- `PatchUpdateDeferred`: whether the difference between the live revision and
  `Revision` is intentional and must not by itself trigger a physical update.

Deleting patch `P` changes only `DesiredPatchIDs`, `Revision`, and
`PatchUpdateDeferred`. It does not change the target revision label or
`AppliedPatchIDs`. A later normal patch rollout clears the deferred state and
may update the target. A target recreated for any reason uses the context
revision, after which `AppliedPatchIDs` converges to `DesiredPatchIDs`.

## Cancellation journal

The controller derives pending cancellations from:

```text
status.multiPatchRevision.patchStatuses - spec.revisionPlan.activePatches
```

An orphan status entry is a controller-owned cancellation tombstone. It is
kept until every identity context has a valid desired vector and revision that
exclude the deleted patch, and stale per-patch command labels no longer affect
planning. The status entry is then removed. Completion means identity intent
has converged; it does not mean that live targets have rolled back.

The controller must persist an active patch status before allowing that patch
to cause target updates. This ordering makes status a reliable deletion
journal. Existing identities without context vectors are migrated while the
patch remains active; deletion with an undecodable identity fails safely and
retries instead of guessing.

## Reconciliation

For each identity, the controller loads the applied and desired vectors from
ResourceContext. During migration it may derive both from a revision that the
current catalog can resolve. Pending cancellation IDs are removed from the
desired vector, which is resolved in the live catalog and persisted together
with the deferred marker.

Live target update selection distinguishes execution revision from rebuild
revision. While deferred and no active rollout changes the desired vector, the
live target keeps its existing revision and no updater runs. Placeholder and
new target creation uses the ResourceContext revision. When a normal rollout
changes the desired vector, the deferred marker is cleared and the ordinary
update machinery applies the live-catalog revision.

## Error and restart behavior

ResourceContext updates are idempotent and precede removal of the orphan patch
status. A crash before context persistence leaves the tombstone for retry. A
crash after context persistence but before status update revalidates the
context and removes the tombstone on the next reconcile. No in-memory retired
patch payload is required.

## Verification

The kube-xset E2E scenario must prove that deleting a patch removes the spec
entry, preserves the live target revision, persists context vectors, avoids a
physical update, survives another reconciliation, and uses the context target
when the identity is recreated. The modelops-controller real-admission E2E
must prove the same behavior through ASEDeployment, ASESet, ASEInstance, and
ResourceContext APIs, including status tombstone cleanup and absence of the
retired-patches annotation.

# Retired 2026-09 — the engenho-stack NATS layer

NATS is not engenho's fabric (`docs/IMPROVEMENT-PLAN.md` §5.1). The fabric is
in-binary — `fabric: in_binary` in `EngenhoConfig` — and the NATS client in
`engenho-teia` is fenced behind the `teia-nats` cargo feature, off by default
and not built by `charts/engenho`. The chart's own description has said so
since it dropped the subchart.

These two manifests kept deploying a three-replica JetStream cluster with a
20Gi PVC per replica that nothing in the stack published to or subscribed
from, and three references pointed at it: `engenho`'s `dependsOn`, its
`nats: enabled: false` values block for a subchart the chart no longer
declares, and vector's two `type: nats` sources.

## Retired, not deleted

Per ★★ MODULARIZE, DON'T DELETE, the declarations survive. They live here,
**outside** `flux/engenho-stack`, which is the `spec.path` of the
`engenho-stack` Kustomization. That Kustomization carries no kustomize
`kustomization.yaml`, so it reconciles every manifest under its path and
only those: a file here is fetched by the GitRepository and never applied.

## Reviving

Revive only with the `teia-nats` feature — that is, when a build of
`engenho-teia` that actually speaks NATS is what the cluster runs. Then:

1. move `nats-helmrelease.yaml` and `helmrepository-nats.yaml` back into
   `flux/engenho-stack/`;
2. restore `dependsOn: - name: nats` on the releases that need the broker up
   first;
3. restore vector's `engenho_health` and `engenho_attestation` sources and
   the sink that consumed them.

Move them back; do not re-author them — these are the manifests that ran.

`ci/flux-fabric.tlisp` fails a NATS object that reappears under the
reconciled path, and its `fabric` rule has no opt-out. That is deliberate:
step 1 above therefore has to amend the rule in the same change, which is
what makes a `teia-nats` rollout a decision on the record rather than a file
drop. The gate's other three rules cover the half-move in both directions —
a reference restored without its broker, or the broker without its
references.

## Files

- `nats-helmrelease.yaml` — the NATS HelmRelease (chart `nats` 1.2.x,
  3-replica cluster, JetStream file store, leafnodes off)
- `helmrepository-nats.yaml` — the `nats-io.github.io` chart repository

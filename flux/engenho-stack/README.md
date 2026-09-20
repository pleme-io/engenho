# engenho-stack — FluxCD orchestrated bring-up

This directory ships a complete FluxCD-driven deployment of the
engenho stack. The HelmRelease + Kustomization manifests enforce the
bring-up order `charts/engenho/Chart.yaml` describes:

```
    HelmRepository (vector)          GitRepository (engenho)
              │                                │
              ↓                                │
    ┌──────────────────┐                       │
    │  HelmRelease     │                       │
    │   vector         │  ← Layer 1 (observability)
    └──────────────────┘                       │
              │  dependsOn                     │
              └───────────────┬────────────────┘
                              ↓
                    ┌──────────────────┐
                    │  HelmRelease     │
                    │   engenho        │  ← Layer 2-4 (store + revoada + apiserver)
                    │   (umbrella)     │
                    └──────────────────┘
```

There is no broker layer. engenho's fabric is in-binary
(`fabric: in_binary` in `EngenhoConfig`), and the NATS client in
`engenho-teia` is behind the `teia-nats` cargo feature, off by default
(`docs/IMPROVEMENT-PLAN.md` §5.1). The NATS HelmRelease and
HelmRepository this stack used to carry are retired, not deleted:
`flux/retired/engenho-stack-nats/` holds them and says what reviving
them takes.

`docs/FABRIC.md` still describes the NATS-and-Vector fabric this stack
used to deploy, and is stale on that point as of 2026-09. What is
deployed is what is in this directory.

## Quickstart

```sh
# 1. Apply the GitRepository + Kustomization
kubectl apply -f gitrepository.yaml
kubectl apply -f kustomization.yaml

# 2. Watch FluxCD reconcile in order
flux get helmreleases
flux get kustomizations

# 3. Verify the engenho stack is up
kubectl -n engenho get all
```

## What is reconciled

The `engenho-stack` Kustomization carries no kustomize
`kustomization.yaml`, so Flux applies **every** manifest under its
`spec.path` — this directory — and only those. Adding a file here adds an
object; moving one out (as the NATS pair was moved) removes it, and every
reference to it has to go in the same change.

`ci/flux-fabric.tlisp` reads that same set on every push and fails a
`dependsOn` that names no declared release, a vector `inputs` that names no
declared source or transform, a values key `charts/engenho` does not answer
to, and any NATS object or `nats://` URL that reappears here.

## Files

- `gitrepository.yaml` — FluxCD GitRepository pointing at engenho main
- `kustomization.yaml` — Kustomization for this stack
- `helmrepository-vector.yaml` — Vector official chart repo
- `vector-helmrelease.yaml` — Layer 1
- `engenho-helmrelease.yaml` — Layers 2-4 (umbrella chart)
- `namespace.yaml` — engenho namespace

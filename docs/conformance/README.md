# Upstream's conformance suite against engenho

One number says how far engenho is from Kubernetes: how many of upstream's own `[Conformance]` tests it passes. This page has the number, what held it back, and how to measure it again.

```mermaid
flowchart LR
  P[e2e.test and ginkgo<br/>pinned by digest] --> M[a NixOS machine<br/>made for the run]
  E[engenho of this tree] --> M
  I[12 images<br/>pinned by digest] --> M
  M -->|json, junit, log| R[conformance-run]
  R --> J{tools/conformance.b}
  K[passing.txt<br/>what passed once] --> J
  J -->|one is lost| X[❌ red]
  J -->|all are held| G[✅ green]
```

## TL;DR

| | |
|---|---|
| Suite | `e2e.test` v1.34.13, 424 tests with `[Conformance]`: 395 beside each other, 29 that ask to be alone |
| Before | 🔴 0 passed, 424 failed |
| Now | 🟢 418 passed, 4 failed, 2 not run (2026-12-30, one pass over all 424) |
| Measure and compare | `nix build .#checks.x86_64-linux.conformance` |
| Read a run | `nix run .#conformance -- show` |
| Keep what is new | `nix run .#conformance -- keep` |

A test that could not run is counted as neither passed nor failed.

## Why the start was at zero

⚠️ Zero does not say that engenho could do nothing. Upstream's framework waits, before each test, until the namespace it made holds the ConfigMap `kube-root-ca.crt`. engenho put it nowhere, so every test ended there, before it asked anything. With four basics in place (the certificate, an address of the API server that a pod can reach, protobuf answers without zeros nobody set, and `pods/proxy`) 48 of the 203 tests that finished in the next run passed.

## The machine

| | |
|---|---|
| Where | `nix/tests/conformance-vm.nix`, `x86_64-linux`, four machines in a row (`api`, `apps`, `node`, `alone`), 3 GB each |
| Runtime | containerd, the kubelet backend `cri`, one node, `iptables` |
| Network | none to the outside: every image is there before engenho starts |
| Options off their default | `runtime.host_path_allowlist: ["/"]` and `runtime.native_security: off`, since the suite runs privileged pods and mounts paths of its machine, as upstream lets it |
| A test that falls | is tried once more on its own in the same machine. The count is of the first try; the comparison forgives what then passes |

## The ladder

What failed at least once after the certificate was there, by what it is about. The rows of [QUALIFICATION.md](../QUALIFICATION.md) name each cause and its test.

| What | Tests | Row |
|---|---|---|
| ⚠️ the certificate every namespace must hold | 424 | 83 |
| volumes and variables: what a pod is told of itself, of ConfigMaps and Secrets, and the modes of files | 64 | 90 |
| the API: defaults, field checks, protobuf, discovery, watches, pages, Tables, fairness | 36 | 84, 88, 89, 97, 100, 110, 111 |
| the network: node ports, slices, sessions, DNS, host ports, `ServiceCIDR` | 30 | 85, 93 |
| sets: revisions, order, adoption, release, rollouts | 22 | 94, 95, 108, 109 |
| the kubelet: probes, init and ephemeral containers, last words, deadlines, sandboxes | 21 | 91, 92, 106, 107, 112 |
| webhooks, conversion, policies, a server behind engenho | 19 | 111, 112 |
| `Job` and `CronJob` | 12 | 96 |
| accounts, certificates, reviews | 6 | 86, 101 |
| two machines | 1 | not run here |

These are 211 tests; each is counted once.

## What still fails

| What | Tests | Why |
|---|---|---|
| ❌ a daemon pod that is replaced has the name of the one before it | 1 | who waits for that pod to go waits for ever. A daemon pod is named by its machine. **Close this first**: name it with a number that is not given twice, as a Job does now (`GivenNames` in `job.rs`), and let the rolling budget count machines, not names |
| ❌ tokens a stranger can check | 1 | the key type, below |
| ❌ then fixed, not in the run above | 2 | a Job's replacement pod took the name of the evicted one; a set's revision held a null. Both passed in a run of these two alone (2026-12-30) |
| ➖ two machines | 2 | the run has one |

## What is larger than a day

| Gap | Design |
|---|---|
| Tokens a stranger can check | Upstream's validator reads RS256 and ES256; engenho signs with Ed25519. Add `runtime.token_signature: eddsa, es256`; the token keys that the machines of a system share carry their kind; the old key stays good until its tokens end; the key set names both. |
| Two machines in one run | Let the run make two smaller machines that form one system, the second only a node, and give the first the suite. It decides whether tests that spread pods hold too. |
| `kubectl exec` and `attach` over SPDY | Only WebSocket is served. Put a SPDY/3.1 framer behind the same `Subprotocol` type, for clients older than 1.31. |
| `nodes/<name>/proxy` | The kubelet has its own port already. Serve the path through `proxied.rs` with the kubelet's certificate, under the RBAC verb of the subresource. |
| `spec.timeZone` of a CronJob | It is taken and read by nobody. Carry the zone table as data, compute the next time in the zone, and refuse a zone that is not in it. |
| What a deleted CRD leaves | Its objects stay in the store and come back with it. Give the CRD the finalizer `customresourcecleanup.apiextensions.k8s.io` and end its objects as a namespace does. |

## Notes

- `engenho-apiserver/src/proto_omitted.txt` lists the fields upstream leaves out of a protobuf answer when they are zero. It was read from the `omitempty` tags of the Go types of v1.34; a field that is missing there shows as a zero nobody set.
- The junit files, the logs and engenho's own log of a run stay in its nix output and are not kept in git.

Related: [QUALIFICATION.md](../QUALIFICATION.md) (every cause) · [TESTING-A-RUNTIME.md](../TESTING-A-RUNTIME.md) (the runtime below) · [K9S-CONFORMANCE.md](../K9S-CONFORMANCE.md) (another client)

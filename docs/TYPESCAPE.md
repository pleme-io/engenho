---
kind: reference
watches: engenho-sui-typescape/src/, engenho-fonte/src/sistema.rs
checked: 2027-01-02
seal: 8d93a7b32950
---
# engenho — the typescape (the typed universe)

> The complete set of typed primitives that make up engenho, and the
> **bridge** that lets them cross from sui's Nix value tree into the
> live runtime. "Typescape this" — the universe of types, organized by
> domain, with the canonical type per node and the round-trip law that
> binds them.
>
> Companions: [`STATE-MACHINES.md`](STATE-MACHINES.md) (the dynamics) ·
> [`STRATEGY.md`](STRATEGY.md) (the invariants) ·
> [`MANY-FACES.md`](MANY-FACES.md). Platform-wide typescape: the
> `typescape` skill (8 typed dimensions, arch-synthesizer).

## The bridge — `engenho-sui-typescape`

engenho's types are `Send + Sync` (they cross Raft logs, attestation
workers, mirante channels, the tokio reconcile runtime). sui's
`sui_eval::Value` tree is single-threaded (`Rc` everywhere) and carries
eval-time machinery (Lambda/Builtin/Thunk). The two cannot meet
directly. [`TypescapeValue`](../engenho-sui-typescape/src/value.rs) is
the Send+Sync mirror; [`Typescape`](../engenho-sui-typescape/src/ext.rs)
is the conversion trait.

```rust
pub enum TypescapeValue { Null, Bool(bool), Int(i64), Float(f64),
    String(Arc<str>), Path(Arc<str>), List(Arc<[TypescapeValue]>),
    Attrs(Arc<BTreeMap<Arc<str>, TypescapeValue>>) }   // sorted ⇒ deterministic BLAKE3

pub trait Typescape: Sized {
    fn to_typescape_value(&self) -> TypescapeValue;
    fn from_typescape_value(v: &TypescapeValue) -> Result<Self, TypescapeError>;
}
```

**Round-trip law (proptest-enforced for every implementer):**

```text
for every well-formed t: T ⇒ T::from_typescape_value(&t.to_typescape_value())? == t
```

Variants Lambda/Builtin/Thunk are *intentionally absent* — thunks force
before crossing; the bridge is lossless because none ever appears.
Foundational impls ship for `bool · i64 · u64 · f64 · String · Vec<T> ·
Option<T>`; every domain type below adds its own (newtype + `Attrs`
shape). The payoff: a primitive that impls `Typescape` can be authored
in a `(defsistema …)` / `(deftypescape …)` form, reconciled by
`engenho-fonte`, attested by tameshi, and observed via mirante — **with
zero per-consumer code**.

## The universe, by domain

Eight domains. Each row is a *node* in the typescape; the canonical type
is the one everything else in that domain hangs off.

### 1. Identity
| Type | Where | Shape |
|---|---|---|
| `NodeId` | revoada/substrate | `[u8;32]` = ed25519 pubkey (revoada); a `String` newtype in topology; `to_hex`/`from_hex` |
| `RaftNodeId` | store | `u64` (compact, serde-friendly) |
| `Selo` | substrate `selo.rs` | capability token `(subject, capability, expires_at)` BLAKE3-MAC'd |

### 2. Cluster / topology
| Type | Where | Shape |
|---|---|---|
| `ClusterState` / `ClusterEvent` | `kikai/src/state.rs` | 15-state lifecycle FSM (SM ①) |
| `Role` | `topology.rs` | `Master · Worker · Bootstrap · Observer`; `is_voting()` |
| `NodeState` | `topology.rs` | `Joining · Standby · Active(Role) · Demoting · Departing · Failed` |
| `RoleAssignment` | `topology.rs` | committed `Vec<(NodeId, NodeState)>`; `has_majority(reachable)` — a strict majority of the configured voters, counted through the quorum fold (`Tally`); `quorum_witness(reachable)` is the only constructor of the `QuorumWitness` `TopologyReactor` needs before it reacts to a loss |
| `Transition` | `topology.rs` | `Admit · Promote · Demote · Reassign · Evict` |
| `RoleAssignment` (cmd) | `engenho-revoada/src/consensus/role_assignment.rs` | `Promote · Demote · Quarantine · Restore` + `Reason` |
| `RoleAttestationBlock` | revoada/attestation | `{prev_hash, assignment, committed_at_ms, raft_term, raft_log_index, leader, leader_signature, witness_signatures}` |

### 3. Resource / kind (the faces)
| Type | Where | Shape |
|---|---|---|
| `KubeResource` (trait) | `engenho-types/src/kind.rs` | `const GVK/GVR/SCOPE`; `name/namespace/resource_version` |
| `GroupVersionKind`, `Scope` | kind.rs | `{group,version,kind}`; `Namespaced \| Cluster` |
| `ObjectMeta` | meta.rs | BTreeMap-everywhere (byte-deterministic) |
| `WatchEvent<R>` | watch.rs | `Added · Modified · Deleted · Bookmark · Error` |
| `WorkloadIntent` + `WorkloadTranslator` | translator.rs | canonical IR; K8s `Deployment` ↔ Nomad `Job` (6 invariants) |
| `nomad_v1::{Job,TaskGroup,Task}` | nomad_v1.rs | the Nomad face's typed catalog |
| generated catalog | `generated_v1_34/` | OpenAPI-emitted; **no hand-authored kinds** |

### 4. Store / command
| Type | Where | Shape |
|---|---|---|
| `ResourceKey` / `ResourceValue` | `engenho-store/src/resource.rs` | catalog key/value |
| `ResourceCommand` | command.rs | `Put · Patch · Delete · Txn · Ceiling` |
| `ResourceOp` | command.rs | `Created · Replaced · Patched · Deleted · DeletionPending`; or nothing was written: `Conflict · PatchRejected · ApplyConflict · Unheld · Unchanged · NoOp` |
| `WatchEvent` / `WatchEventKind` | watch.rs | mutation broadcast |

### 5. Consistency
| Type | Where | Shape |
|---|---|---|
| `ConsistencyTier` / `ConsistencyTierKind` | `engenho-types/src/consistency_tier.rs`, `engenho-config/src/consistency.rs` | `Strong · EventualGossip · DurableStream · Content` (per-resource hint) |

### 6. Substrate / shape (the derivation universe)
| Type | Where | Shape |
|---|---|---|
| `Drv` / `DrvHash` / `NarHash` | `derivation.rs` | content-addressed derivation + closure `input_drvs` |
| `Realisation` | derivation.rs | `{drv_hash, output_name, output_path, nar_hash}` |
| `WorkloadShape` | `shape.rs` | `OciImage · NixClosure · Qcow2 · Wasm · StaticBinary{triple} · HelmChart · Custom{name}` |
| `MaterializationReceipt` / `ReceiptKind` | `receipt.rs` | signed evidence of materialization |
| `QuorumVerdict` | `quorum.rs` | sealed: private fields, built only by `Tally::verdict`; `state()` is `QuorumState{Pending · Reached · Dissent}` (K-of-N independent rebuilds over a `NonZeroUsize` threshold) |
| `LineageGraph` / `LineageProof` | `linhagem_aberta.rs` | causality DAG, BLAKE3 fingerprints |
| `Budget` (orçamento) · `Provacao` · `Clock`/`HlcClock` (relógio) | resp. files | token-bucket · deterministic fault inject · logical clock |
| `StateMachine` / `MachineRunner` / `TransitionRecord` | `maquina.rs` | the FSM substrate every SM lifts into |

### 7. Sistema / promessa (the declaration)
| Type | Where | Shape |
|---|---|---|
| `Sistema` | `engenho-fonte/src/sistema.rs` | `{apps, infra, topology, promessas}` |
| `AppRef · InfraRef · PromessaRef · TopologyRef` | sistema.rs | typed references |
| `PromessaKind` | sistema.rs | `Availability · Budget · Compliance · Security · CustomerKpi` |
| `Change · Decision · Outcome` | change.rs | the convergence event pipeline (SM ⑩) |

### 8. Config
| Type | Where | Shape |
|---|---|---|
| `EngenhoConfig` | `engenho-config/src/lib.rs` | `{cluster, revoada, fabric, scheduler, controllers, consistency, networking, runtime, control}` (shikumi `TieredConfig`, `deny_unknown_fields`). The retired `teia:` key is still *accepted*, for one release, as an inert `LegacyTeiaSection` — private fields, no accessor, read by nothing — and reported by `deprecations()`. |
| `Fabric` | `engenho-config/src/fabric.rs` | `InBinary · Quic{bind}`. `InBinary` keeps the store's traffic in the process; `Quic` carries it between nodes, each peer admitted by its pinned key, and needs `cluster.shared`. `fabric: nats` is refused at parse: NATS is not engenho's fabric ([IMPROVEMENT-PLAN](IMPROVEMENT-PLAN.md) §5.1). |
| `ConfigDeprecation` | fabric.rs | `TeiaSection` — a typed variant a caller or test matches, not log text; carries `key` / `replacement` / `kind` |
| `TopologyStrategyKind` | revoada.rs | mirrors the 6 strategies |
| `SchedulerStrategyKind` · `ControllerEnable` | scheduler.rs, controllers.rs | tunables + per-controller toggles |

## Authoring surface — `(defsistema)` / `(deftypescape)`

The eventual front door (tatara-lisp keyword `defsistema`, registered
via `#[derive(TataraDomain)]`):

```text
(defsistema "rio-cluster"
  :apps     [(appref "podinfo" :version "6.4.1")]
  :infra    [(inframagma "rio-net")]
  :promises [(promessaref "sla" :kind :availability :target 99.99)]
  :topology (topology "quorum-3m" :nodes 3))
```

Today the same `Sistema` shape is reachable three ways that all
converge: `parse_json` (always-on), `SistemaBuilder` (in-Rust),
`parse_nix` (gated `with-sui-eval`), and `to_authoring_form` emits the
canonical lisp for round-trip diagnostics. When the macro lands, all
paths collapse into the keyword.

## Registration status

| Tier | Typescape coverage |
|---|---|
| Foundational scalars/collections | ✅ in `engenho-sui-typescape::ext` |
| Substrate state enums + shapes | none today. `WorkloadShape` and two state enums had `Typescape` impls in `engenho-machines`, which was deleted as a model that contradicted the code (improvement plan T5.3) |
| Resource catalog (`KubeResource` kinds) | via serde today; `Typescape` derive arrives with kube-forge (M0.0.3+) |
| caixa / pangea / magma / viggy-promessa | gain `Typescape` so a `(defsistema)` references them by name without losing type-safety |

The rule (from `engenho-sui-typescape` lib docs): **arch-synthesizer's
typescape registers a `Typescape` impl for every TataraDomain alongside
its Serialize/Deserialize.** engenho participates as one region of that
platform-wide universe; this doc is engenho's slice of it.

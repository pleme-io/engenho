//! The typed command set replicated through openraft.
//!
//! Each variant is an atomic mutation of the resource catalog.
//! K8s API operations decompose into these primitives:
//!
//!   * `kubectl apply` → `Put` (idempotent create-or-replace)
//!   * `kubectl create` → `Put` (with metadata.resourceVersion = 0
//!     enforced to detect existing)
//!   * `kubectl patch` → `Patch` (merge / strategic merge)
//!   * `kubectl delete` → `Delete`

use serde::{Deserialize, Serialize};

use crate::format::Format;
use crate::resource::{ResourceKey, ResourceValue};
use crate::revision::{Revision, VersionMeta};

/// Re-export of the typed patch-algorithm discriminant carried by
/// [`ResourceCommand::Patch`] — consumers (controllers, the apiserver) get it
/// from the crate that defines the command, not a second import.
pub use engenho_types::patch::PatchType;

/// The default [`PatchType`] for a replayed pre-patch-type log entry — the
/// historical behavior was an unconditional RFC 7396 merge, so an old
/// serialized `Patch` command (which has no `patch_type` field) deserializes
/// as [`PatchType::Merge`], preserving its original semantics.
fn default_patch_type() -> PatchType {
    PatchType::Merge
}

/// The default `deletion_timestamp` for a replayed pre-field `Delete` log
/// entry — historical `Delete` commands carried no timestamp, so an old
/// serialized entry deserializes as `None` (no Terminating stamp),
/// preserving its original immediate-remove semantics. Mirrors the
/// [`default_patch_type`] forward-compat shape.
fn default_deletion_timestamp() -> Option<String> {
    None
}

/// The frozen, boundary-supplied server-side-apply metadata carried on a
/// `Patch` command whose `patch_type == PatchType::Apply`. `None` for every
/// non-apply patch (merge / strategic / json-patch) AND for a replayed
/// pre-field log entry (`#[serde(default)]`), so those paths stay
/// byte-identical — the BEHAVIOR-PRESERVATION seam.
///
/// `manager` is the `?fieldManager=` query param (REQUIRED on an apply
/// request — a missing one is a typed 422 at the boundary, never reaching
/// here). `force` is `?force=true|false` (default false). `time` is the
/// boundary-frozen RFC3339 instant stamped onto the manager's
/// managedFields entry — the one non-deterministic input, captured once at
/// the apiserver boundary so every Raft replica replays identical bytes
/// (the same discipline `deletion_timestamp` + `creationTimestamp` obey).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyMeta {
    /// The field manager identity (`?fieldManager=`).
    pub manager: String,
    /// Take ownership of conflicting fields (`?force=`).
    pub force: bool,
    /// Frozen boundary RFC3339 instant for the managedFields entry.
    pub time: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResourceCommand {
    /// Create or replace the resource at `key` with `value`.
    /// State machine sets `metadata.resourceVersion` to the
    /// committed global revision. If the resource already exists,
    /// updates atomically (last-write-wins by Raft order).
    ///
    /// `expected` is the optimistic-concurrency precondition — the
    /// caller's expected per-key `mod_revision`. `None` is
    /// unconditional (K8s: absent `resourceVersion`); `Some(N)`
    /// succeeds iff the live `VersionMeta.mod_revision == N`,
    /// otherwise the apply refuses with [`ResourceOp::Conflict`] and
    /// NO mutation / NO revision advance. The precondition is part of
    /// the replicated command so EVERY node applies the identical CAS
    /// decision deterministically (a leader-only check would diverge
    /// replicas).
    Put {
        key: ResourceKey,
        value: ResourceValue,
        expected: Option<Revision>,
        reason: Reason,
    },
    /// Apply a patch on top of the existing value, dispatching on
    /// `patch_type` into the correct algorithm (RFC 7396 merge / RFC 6902
    /// json-patch / strategic list-merge-by-key) via
    /// [`crate::patch_apply::apply`]. If the resource doesn't exist, the
    /// patch is rejected.
    ///
    /// `patch_type` is the typed discriminant of the client's `Content-Type`
    /// — it is part of the REPLICATED command so every Raft node dispatches
    /// the IDENTICAL algorithm deterministically (a leader-only dispatch
    /// would diverge replicas). Carried alongside the (already-decoded)
    /// `patch` `Value`; for json-patch the value is the RFC 6902 op array.
    ///
    /// `expected` is the optimistic-concurrency precondition — see
    /// [`ResourceCommand::Put`].
    Patch {
        key: ResourceKey,
        patch: ResourceValue,
        /// Which patch algorithm to run. Defaults to
        /// [`PatchType::Merge`] when an older serialized command (pre-patch-
        /// type) is replayed, preserving the historical RFC7396 behavior for
        /// any persisted log entry.
        #[serde(default = "default_patch_type")]
        patch_type: PatchType,
        /// Server-side-apply metadata (`fieldManager` / `force` / frozen
        /// `time`). `Some` ONLY when `patch_type == PatchType::Apply`;
        /// `None` for every other patch algorithm and for a replayed
        /// pre-field log entry (`#[serde(default)]` → forward-compat). The
        /// REPLICATED apply metadata so every Raft node runs the IDENTICAL
        /// SSA decision (a leader-only `fieldManager`/clock read would
        /// diverge replicas — same law `deletion_timestamp` obeys).
        #[serde(default)]
        apply: Option<ApplyMeta>,
        expected: Option<Revision>,
        reason: Reason,
    },
    /// Remove the resource. Idempotent — deleting a non-existent
    /// resource succeeds silently.
    ///
    /// `expected` is the optimistic-concurrency precondition (K8s
    /// `Preconditions.resourceVersion`, surfaced as `?resourceVersion=`
    /// on DELETE) — see [`ResourceCommand::Put`].
    ///
    /// `deletion_timestamp` is the FROZEN RFC3339-UTC instant the proposer
    /// captured for this delete (a CLOCK read, the one non-deterministic
    /// input — see `engenho_types::time`). It is part of the REPLICATED
    /// command so the finalizer delete-gate in `state::apply_delete` stamps
    /// `metadata.deletionTimestamp` from this replicated scalar (NOT a
    /// per-node clock), keeping every Raft replica byte-identical. The gate
    /// decision (finalizers present ⇒ Terminating, else remove) is made
    /// deterministically inside apply_delete; this scalar only supplies the
    /// timestamp it would stamp.
    ///
    /// ★ A DELETE CARRIES ITS CLOCK (T3.6). [`Self::delete`] always stamps
    /// one, so a controller or GC delete of a finalizer-bearing object goes
    /// Terminating the way upstream does. The field stays `Option` on the
    /// wire because the log already holds `None` entries — written before
    /// the field existed, or by the clockless `delete()` before T3.6 — and
    /// those must replay exactly as they did: a finalizer-free object is
    /// removed, a finalizer-bearing one is left untouched (`NoOp`). `None`
    /// is still reachable from [`Self::delete_at`] and a struct literal; it
    /// is no longer reachable from the default constructor.
    Delete {
        key: ResourceKey,
        expected: Option<Revision>,
        reason: Reason,
        /// Frozen boundary timestamp (see variant docs). `#[serde(default)]`
        /// so replayed pre-field log entries deserialize as `None`.
        #[serde(default = "default_deletion_timestamp")]
        deletion_timestamp: Option<String>,
        /// How many seconds the machine that holds a pod has to stop it.
        /// `Some(0)` waits for no machine; `None` leaves it to the pod.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grace_seconds: Option<u32>,
    },

    /// An ATOMIC multi-key transaction — etcd's `Txn`.
    ///
    /// ★ WHY THIS EXISTS AND WHY IT MUST BE ONE COMMAND. Every other
    /// variant here touches exactly one key, which is all engenho's own
    /// apiserver ever needed. etcd's contract is different: a `Txn`
    /// evaluates a compare-list and then applies a WHOLE branch, and the
    /// result must be all-or-nothing. Expressing that as N separate
    /// commands would let a replica apply half a branch and would give each
    /// key its own revision — both observable, both wrong.
    ///
    /// ★ ONE TRANSACTION IS ONE REVISION. etcd stamps every key a `Txn`
    /// mutates with the SAME `mod_revision`. That falls out of the design
    /// here because [`crate::state::ResourceCatalog::apply`] reserves one
    /// revision per command; the branch's ops all commit at it.
    ///
    /// ★ THE COMPARES ARE PART OF THE REPLICATED COMMAND, for the same
    /// reason `expected` is on `Put`: a leader-only evaluation would let
    /// replicas take different branches and diverge.
    Txn {
        /// Predicates, ALL of which must hold to take `success`. An empty
        /// list is vacuously true and takes `success` — etcd's behaviour
        /// for an unconditional transaction.
        compares: Vec<TxnCompare>,
        /// Applied when every compare holds.
        success: Vec<TxnOp>,
        /// Applied otherwise. Usually empty (etcd's `Txn` without an else).
        failure: Vec<TxnOp>,
        reason: Reason,
    },

    Ceiling {
        room: u64,
    },
}

impl ResourceCommand {
    pub(crate) fn keys(&self) -> Vec<&ResourceKey> {
        match self {
            Self::Put { key, .. } | Self::Patch { key, .. } | Self::Delete { key, .. } => vec![key],
            Self::Txn {
                compares,
                success,
                failure,
                ..
            } => compares
                .iter()
                .map(|compare| match compare {
                    TxnCompare::ModRevisionEq { key, .. } | TxnCompare::NotExists { key } => key,
                })
                .chain(success.iter().chain(failure).map(|op| match op {
                    TxnOp::Put { key, .. } | TxnOp::Delete { key, .. } => key,
                }))
                .collect(),
            Self::Ceiling { .. } => Vec::new(),
        }
    }

    pub(crate) fn may_be_told(&self) -> bool {
        self.keys().into_iter().any(may_be_told)
    }

    pub(crate) fn sealed_placeholder() -> Self {
        Self::Txn {
            compares: Vec::new(),
            success: Vec::new(),
            failure: Vec::new(),
            reason: Reason::SealedPlaceholder,
        }
    }

    pub(crate) fn is_sealed_placeholder(&self) -> bool {
        matches!(
            self,
            Self::Txn {
                reason: Reason::SealedPlaceholder,
                ..
            }
        )
    }

    /// Construct an UNCONDITIONAL `Put` (no CAS precondition) — the
    /// common case for controllers + reconcilers that own the object
    /// and don't race a concurrent writer. Equivalent to the struct
    /// literal with `expected: None`.
    #[must_use]
    pub fn put(key: ResourceKey, value: ResourceValue, reason: Reason) -> Self {
        Self::Put {
            key,
            value,
            expected: None,
            reason,
        }
    }

    /// Construct an UNCONDITIONAL `Patch` (no CAS precondition) with an
    /// explicit [`PatchType`].
    #[must_use]
    pub fn patch_typed(
        key: ResourceKey,
        patch: ResourceValue,
        patch_type: PatchType,
        reason: Reason,
    ) -> Self {
        Self::Patch {
            key,
            patch,
            patch_type,
            apply: None,
            expected: None,
            reason,
        }
    }

    /// Construct a server-side-apply `Patch` (`patch_type ==
    /// PatchType::Apply`) carrying the boundary-frozen [`ApplyMeta`]
    /// (`fieldManager` / `force` / `time`). The apply body is the
    /// (possibly partial) declared object. `expected` is the optional CAS
    /// precondition (an apply may carry `metadata.resourceVersion`).
    #[must_use]
    pub fn apply_ssa(
        key: ResourceKey,
        body: ResourceValue,
        apply: ApplyMeta,
        expected: Option<Revision>,
        reason: Reason,
    ) -> Self {
        Self::Patch {
            key,
            patch: body,
            patch_type: PatchType::Apply,
            apply: Some(apply),
            expected,
            reason,
        }
    }

    /// Construct an UNCONDITIONAL RFC 7396 merge `Patch` (no CAS
    /// precondition) — the common controller/reconciler shape (these always
    /// author merge-shaped patches, never strategic/json-patch). Equivalent
    /// to [`Self::patch_typed`] with [`PatchType::Merge`].
    #[must_use]
    pub fn patch(key: ResourceKey, patch: ResourceValue, reason: Reason) -> Self {
        Self::patch_typed(key, patch, PatchType::Merge, reason)
    }

    /// Construct an RFC 7396 merge `Patch` carrying a CAS precondition
    /// (`expected`) — the status-write shape that races a concurrent
    /// writer. `apply` is `None` (non-SSA). Equivalent to the struct literal
    /// with `patch_type: Merge, apply: None`.
    #[must_use]
    pub fn patch_cas(
        key: ResourceKey,
        patch: ResourceValue,
        expected: Option<Revision>,
        reason: Reason,
    ) -> Self {
        Self::Patch {
            key,
            patch,
            patch_type: PatchType::Merge,
            apply: None,
            expected,
            reason,
        }
    }

    /// Construct an UNCONDITIONAL `Delete` (no CAS precondition) that
    /// CARRIES ITS CLOCK — the common controller/GC shape.
    ///
    /// The wall clock is read HERE, once, on the proposing node
    /// (`engenho_types::time::now_rfc3339_utc`), and frozen into the
    /// replicated command, so every replica stamps the same bytes. A
    /// finalizer-free object is removed immediately; a finalizer-bearing one
    /// goes Terminating with this `deletionTimestamp` instead of the silent
    /// `NoOp` a clockless delete gets (see the variant docs). Equivalent to
    /// [`Self::delete_at`] with `expected: None` and `Some(now)`.
    #[must_use]
    pub fn delete(key: ResourceKey, reason: Reason) -> Self {
        Self::delete_at(
            key,
            None,
            reason,
            Some(engenho_types::time::now_rfc3339_utc()),
        )
    }

    /// Construct a `Delete` carrying a FROZEN boundary `deletion_timestamp`
    /// (and optional CAS precondition). The apiserver delete path uses
    /// this so the finalizer gate stamps `metadata.deletionTimestamp` from
    /// the replicated scalar — deterministic across replicas.
    ///
    /// Passing `None` builds the clockless shape the log still holds from
    /// before T3.6; a finalizer-bearing object then stays untouched. The
    /// plan's destination is a required `String` here — that signature
    /// change lands with its callers in other crates.
    #[must_use]
    pub fn delete_at(
        key: ResourceKey,
        expected: Option<Revision>,
        reason: Reason,
        deletion_timestamp: Option<String>,
    ) -> Self {
        Self::Delete {
            key,
            expected,
            reason,
            deletion_timestamp,
            grace_seconds: None,
        }
    }

    /// The same delete, with `seconds` for the machine that holds a pod to
    /// stop it. Every other command stays as it is.
    #[must_use]
    pub fn with_grace(mut self, seconds: Option<u32>) -> Self {
        if let Self::Delete { grace_seconds, .. } = &mut self {
            *grace_seconds = seconds;
        }
        self
    }

    /// A delete that waits for no machine: the one that held the pod says it
    /// stopped, or is known to be gone.
    #[must_use]
    pub fn delete_now(key: ResourceKey, expected: Option<Revision>, reason: Reason) -> Self {
        let now = Some(engenho_types::time::now_rfc3339_utc());
        Self::delete_at(key, expected, reason, now).with_grace(Some(0))
    }
}

/// Which apply rules a logged command is replayed under.
///
/// ★ A LOG ENTRY IS REPLAYED BY WHATEVER BINARY OPENS THE LOG, not by the
/// one that wrote it. Changing what `apply` does with an old entry would
/// renumber every revision after it, so a change to the rules is a new
/// version here, and each entry names the version it was proposed under.
///
/// ★ ABSENCE MEANS V0. Every entry written before the marker existed
/// deserializes as [`Self::V0`] and replays exactly as it did then — the
/// same optional-field pattern `patch_type` and `apply` use on
/// [`ResourceCommand::Patch`]. An older binary ignores the field and reads
/// every entry as V0, which is why a rollback across a version starts only
/// from a clean stop (nothing left to replay).
///
/// `Put`, `Patch` (server-side apply included) and `Delete` read it; `Txn`
/// applies the same way under every version.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplySemantics {
    /// Before T3.5: a `Put` or `Patch` that passes its precondition consumes
    /// a revision even when the stored object comes out identical.
    V0,
    /// T3.5 — a revision means a change. A `Put` or `Patch` whose result
    /// equals the stored object (see [`crate::state::unchanged`]) returns
    /// [`ResourceOp::Unchanged`]: no revision, no history, no watch event.
    V1,
    /// A core/v1 Namespace's `spec.finalizers` holds it Terminating on
    /// delete, as `metadata.finalizers` does, until a write empties both.
    /// Under V0 and V1 a namespace delete removed it at once and left its
    /// contents stored (measured on plo 2026-11-15).
    V2,
    /// A strategic merge (server-side apply included) matches a list element
    /// that omits a merge key by the key's schema default, as upstream does
    /// (`ports` is keyed by `containerPort` and `protocol`, which defaults to
    /// `TCP`), and an apply whose config cannot be merged is refused. Under
    /// V0 to V2 an element without `protocol` failed the merge and the apply
    /// kept the live object, so a Deployment re-applied with a changed
    /// template answered 200 unchanged (measured on plo 2026-11-15).
    V3,
    /// A pod bound to a machine is held by it: a delete leaves it Terminating
    /// until a delete with no grace, which that machine sends once the pod has
    /// stopped. Under V0 to V3 the record went while the containers still ran,
    /// so a pod with a fixed name could run on two machines at once.
    V4,
}

impl ApplySemantics {
    /// The rules this binary proposes under.
    pub const CURRENT: Self = Self::V4;

    /// The rules an entry written before the marker existed was applied
    /// under (the `#[serde(default)]` for [`LoggedCommand`]).
    const fn unmarked() -> Self {
        Self::V0
    }
}

/// What a `Delete` that leaves an object Terminating does to its
/// `metadata.generation`. Upstream's `markAsDeleting` and `BeforeDelete` add
/// one when they first set `deletionTimestamp` on an object whose generation
/// is above zero, so a controller filtering on a generation change sees the
/// delete.
///
/// A per-entry marker beside [`ApplySemantics`], not a version of it: the
/// proposing node's `runtime.deletion_generation` decides it, so it must be
/// expressible in either direction under the current rules. Absence means
/// [`Self::Kept`], so every entry written before the marker replays as it
/// did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeletionGeneration {
    /// Generation is left as it was.
    #[default]
    Kept,
    /// Generation is raised by one when it is above zero.
    Bumped,
}

impl DeletionGeneration {
    #[allow(clippy::trivially_copy_pass_by_ref)]
    fn is_kept(&self) -> bool {
        *self == Self::Kept
    }
}

/// A [`ResourceCommand`] as the Raft log carries it: the command plus the
/// [`ApplySemantics`] it was proposed under.
///
/// The marker is flattened into the command's own JSON object, so a logged
/// `Put` is `{"kind":"put", …, "semantics":"v1"}`: an older binary decodes it
/// as a plain `ResourceCommand` (the extra field is ignored), and an entry
/// written before the marker decodes here as [`ApplySemantics::V0`].
///
/// The fields are private and [`Self::proposed`] is the only constructor, so
/// this binary cannot write an entry under old rules; V0 exists only as
/// decoded history.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoggedCommand {
    #[serde(flatten)]
    command: ResourceCommand,
    #[serde(default = "ApplySemantics::unmarked")]
    semantics: ApplySemantics,
    #[serde(default, skip_serializing_if = "DeletionGeneration::is_kept")]
    deletion_generation: DeletionGeneration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upon: Option<Upon>,
    /// The hold its writer had. Written only when every member reads
    /// [`crate::Format::HOLDS`], so no two of them judge it differently.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    under: Option<crate::hold::Under>,
    /// A uid this entry makes is made of the system's own key. Written only
    /// when the system has one and every member reads
    /// [`crate::Format::NAMED`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    named: bool,
}

/// What a kept write stands on: the objects as its leader held them, with the
/// light writes no log has. Every member lays these down before it applies the
/// write, so all members reach one result from the log alone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Upon {
    pub(crate) term: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) held: Vec<Held>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Held {
    pub(crate) key: ResourceKey,
    pub(crate) value: ResourceValue,
    pub(crate) meta: VersionMeta,
    pub(crate) over: Option<Revision>,
}

pub(crate) fn may_be_told(key: &ResourceKey) -> bool {
    engenho_types::written::may_be_told(&key.group, &key.kind, key.namespace.as_deref())
}

impl LoggedCommand {
    /// Log `command` under the rules this binary proposes under
    /// ([`ApplySemantics::CURRENT`]).
    #[must_use]
    pub fn proposed(command: ResourceCommand) -> Self {
        Self {
            command,
            semantics: ApplySemantics::CURRENT,
            deletion_generation: DeletionGeneration::Kept,
            upon: None,
            under: None,
            named: false,
        }
        .with_deletion_generation(DeletionGeneration::Bumped)
    }

    /// The same command under rules no newer than `rules`, for members that
    /// read no more than those.
    #[must_use]
    pub(crate) fn no_newer_than(mut self, rules: ApplySemantics) -> Self {
        self.semantics = self.semantics.min(rules);
        self
    }

    /// Mark what this entry's `Delete` does to the generation of an object
    /// it leaves Terminating. Every other command keeps no marker.
    #[must_use]
    pub fn with_deletion_generation(mut self, rule: DeletionGeneration) -> Self {
        self.deletion_generation = match self.command {
            ResourceCommand::Delete { .. } => rule,
            _ => DeletionGeneration::Kept,
        };
        self
    }

    /// The generation rule this entry's `Delete` replays under.
    #[must_use]
    pub fn deletion_generation(&self) -> DeletionGeneration {
        self.deletion_generation
    }

    /// The rules this entry replays under.
    #[must_use]
    pub fn semantics(&self) -> ApplySemantics {
        self.semantics
    }

    /// The least a member reads that takes this entry as it was meant.
    pub(crate) fn needs(&self) -> Format {
        let rules = match self.semantics {
            ApplySemantics::V0 => Format::numbered(0),
            ApplySemantics::V1 => Format::numbered(1),
            ApplySemantics::V2 => Format::numbered(2),
            ApplySemantics::V3 => Format::UNSAID,
            ApplySemantics::V4 => Format::HELD,
        };
        let ceiling = matches!(self.command, ResourceCommand::Ceiling { .. });
        let light = (ceiling || self.upon.is_some()).then_some(Format::LIGHT);
        let under = self.under.as_ref().map(|_| Format::HOLDS);
        let named = self.named.then_some(Format::NAMED);
        light
            .max(under)
            .max(named)
            .map_or(rules, |needs| rules.max(needs))
    }

    pub(crate) fn upon(&self) -> Option<&Upon> {
        self.upon.as_ref()
    }

    pub(crate) fn under(&self) -> Option<&crate::hold::Under> {
        self.under.as_ref()
    }

    #[must_use]
    pub(crate) fn made_under(mut self, hold: Option<crate::hold::Under>) -> Self {
        self.under = hold;
        self
    }

    pub(crate) fn named(&self) -> bool {
        self.named
    }

    #[must_use]
    pub(crate) fn of_a_named_system(mut self, named: bool) -> Self {
        self.named = named;
        self
    }

    pub(crate) fn stands_upon(mut self, upon: Upon) -> Self {
        self.upon = Some(upon);
        self
    }

    /// The logged command. Crate-private: applying it without its
    /// [`Self::semantics`] is the one way to replay an entry wrongly, so the
    /// only consumer is [`crate::state::ResourceCatalog::apply_logged`].
    pub(crate) fn command(&self) -> &ResourceCommand {
        &self.command
    }
}

/// Why this command was issued — telemetry + audit chain anchor
/// (matches the shape of `engenho-revoada::consensus::Reason`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// Explicit operator action (kubectl apply / create / patch / delete).
    Operator,
    /// Controller reconciliation (Deployment → ReplicaSet, etc.).
    Controller,
    /// Garbage collection (orphan owner references).
    GarbageCollector,
    /// Admission webhook decision (validation, mutation).
    Admission,
    /// Scheduler binding a pod to a node.
    Scheduler,
    /// Stands in for a sealed log entry this node cannot open. Never proposed;
    /// a store refuses to append or apply it.
    SealedPlaceholder,
}

/// What apply emits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceOp {
    /// Resource didn't exist before; now created at the listed
    /// resource_version (Raft log index).
    Created,
    /// Existing resource replaced.
    Replaced,
    /// Patch successfully applied.
    Patched,
    /// Existing resource removed.
    Deleted,
    /// A delete on a FINALIZER-BEARING object: the object was NOT removed.
    /// Instead `metadata.deletionTimestamp` was stamped (Terminating) and
    /// the object kept; a `ChangeKind::Put` (Modified) watch event fired
    /// carrying the now-Terminating object, and one revision was consumed.
    /// The object is removed later, when an update/patch empties
    /// `metadata.finalizers` (apply_put/apply_patch convert that mutation
    /// into a removal). Idempotent: a second delete while already
    /// Terminating is a [`Self::NoOp`] (no revision, no event). Maps to a
    /// normal DELETE response in the apiserver — kubectl sees the object
    /// still present with a `deletionTimestamp`, exactly like upstream.
    DeletionPending,
    /// Optimistic-concurrency precondition failed: the caller's
    /// `expected` per-key `mod_revision` did not match the live one
    /// (or the key was absent for a `Some(_)` precondition). The
    /// mutation was REFUSED — no revision consumed, no history entry,
    /// no watch event. Maps to a typed HTTP 409 "Conflict" in the
    /// apiserver (distinct from create-already-exists "AlreadyExists").
    Conflict,
    /// The patch algorithm REFUSED the patch (RFC 6902 `test` failure,
    /// a bad JSON-Pointer, a missing strategic merge-key, or an unrecognized
    /// `$patch` directive). Like [`Self::Conflict`]: no mutation, no
    /// revision consumed, no history entry, no watch event — the catalog is
    /// byte-identical. The carried [`crate::patch_apply::PatchError`] is
    /// surfaced via [`crate::ApplyOutcome::patch_error`] so the apiserver
    /// renders the correct typed Status (422/400 for a bad patch).
    PatchRejected,
    /// A server-side apply hit one or more field-ownership CONFLICTS that
    /// `force` did not override — a path the apply wants is owned by a
    /// DIFFERENT apply-manager with a differing value. Like
    /// [`Self::Conflict`] / [`Self::PatchRejected`]: NO mutation, NO
    /// revision consumed, NO history entry, NO watch event — the catalog is
    /// byte-identical. The serialized `details.causes` array
    /// ([`crate::ssa::ApplyConflicts::to_causes`]) rides on
    /// [`crate::ApplyOutcome::patch_error`] so the apiserver renders the K8s
    /// 409 `Status` (reason "Conflict" + per-field causes) — NEVER a silent
    /// overwrite.
    ApplyConflict,
    /// Its writer no longer has what it wrote under ([`crate::hold::Under`]):
    /// that was given again since. Nothing is written.
    Unheld,
    /// A `Put` or `Patch` (server-side apply included) whose result equals
    /// the stored object — T3.5, a revision means a change. Nothing is
    /// written: no revision consumed, no history entry, no watch event, and
    /// the stored `resourceVersion` stays what it was. Distinct from
    /// [`Self::NoOp`], which names a write that had nothing to act on (a
    /// patch or delete of a missing key); this one acted and found nothing
    /// to change. The apiserver answers it like a successful write, with
    /// the stored object read back.
    ///
    /// A response, never a log entry: `ResourceOp` is what `apply` returns,
    /// so adding it changes no replayed bytes. Only entries under
    /// [`ApplySemantics::V1`] or later can produce it.
    Unchanged,
    /// Idempotent no-op (delete-not-found, etc.).
    #[default]
    NoOp,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_command_serializes_tagged() {
        let cmd = ResourceCommand::Put {
            key: ResourceKey::namespaced("", "v1", "Pod", "default", "podinfo"),
            value: serde_json::json!({"spec": {}}),
            expected: None,
            reason: Reason::Operator,
        };
        let s = serde_json::to_string(&cmd).unwrap();
        assert!(s.contains("\"kind\":\"put\""));
        assert!(s.contains("\"reason\":\"operator\""));
        let back: ResourceCommand = serde_json::from_str(&s).unwrap();
        assert_eq!(back, cmd);
    }

    #[test]
    fn every_variant_round_trips() {
        let key = ResourceKey::namespaced("", "v1", "ConfigMap", "kube-system", "coredns");
        let cases = [
            ResourceCommand::Put {
                key: key.clone(),
                value: serde_json::json!({"data": {"k": "v"}}),
                expected: None,
                reason: Reason::Controller,
            },
            ResourceCommand::Patch {
                key: key.clone(),
                patch: serde_json::json!({"data": {"k": "v2"}}),
                patch_type: PatchType::Strategic,
                apply: None,
                expected: Some(crate::revision::Revision(3)),
                reason: Reason::Admission,
            },
            ResourceCommand::Delete {
                key: key.clone(),
                expected: None,
                reason: Reason::GarbageCollector,
                deletion_timestamp: Some("2026-06-08T12:34:56Z".into()),
                grace_seconds: Some(5),
            },
        ];
        for cmd in cases {
            let s = serde_json::to_string(&cmd).unwrap();
            let back: ResourceCommand = serde_json::from_str(&s).unwrap();
            assert_eq!(back, cmd);
        }
    }

    #[test]
    fn patch_deserializes_pre_apply_field_log_entry_as_none() {
        // Forward-compat: a serialized Patch from BEFORE the `apply` field
        // existed deserializes with apply == None — the same #[serde(default)]
        // contract default_patch_type/deletion_timestamp rely on, keeping
        // non-SSA patches byte-identical.
        let legacy = serde_json::json!({
            "kind": "patch",
            "key": ResourceKey::namespaced("", "v1", "ConfigMap", "default", "cm"),
            "patch": {"data": {"k": "v"}},
            "patch_type": "strategic",
            "expected": null,
            "reason": "operator"
        });
        let cmd: ResourceCommand = serde_json::from_value(legacy).unwrap();
        match cmd {
            ResourceCommand::Patch { apply, .. } => assert_eq!(apply, None),
            other => panic!("expected Patch, got {other:?}"),
        }
    }

    #[test]
    fn apply_ssa_constructor_round_trips() {
        let cmd = ResourceCommand::apply_ssa(
            ResourceKey::namespaced("", "v1", "ConfigMap", "default", "cm"),
            serde_json::json!({"data": {"a": "1"}}),
            ApplyMeta {
                manager: "kubectl".into(),
                force: true,
                time: "2026-06-08T00:00:00Z".into(),
            },
            None,
            Reason::Operator,
        );
        let s = serde_json::to_string(&cmd).unwrap();
        let back: ResourceCommand = serde_json::from_str(&s).unwrap();
        assert_eq!(back, cmd);
        match back {
            ResourceCommand::Patch {
                patch_type, apply, ..
            } => {
                assert_eq!(patch_type, PatchType::Apply);
                let meta = apply.expect("apply meta present");
                assert_eq!(meta.manager, "kubectl");
                assert!(meta.force);
            }
            other => panic!("expected Patch, got {other:?}"),
        }
    }

    #[test]
    fn delete_deserializes_pre_field_log_entry_as_no_timestamp() {
        // Forward-compat: a serialized Delete from BEFORE deletion_timestamp
        // existed (no such field) deserializes with deletion_timestamp ==
        // None, preserving its original immediate-remove semantics — the
        // same #[serde(default)] contract default_patch_type relies on.
        let legacy = serde_json::json!({
            "kind": "delete",
            "key": ResourceKey::namespaced("", "v1", "ConfigMap", "default", "old"),
            "expected": null,
            "reason": "operator"
        });
        let cmd: ResourceCommand = serde_json::from_value(legacy).unwrap();
        match cmd {
            ResourceCommand::Delete {
                deletion_timestamp, ..
            } => assert_eq!(deletion_timestamp, None),
            other => panic!("expected Delete, got {other:?}"),
        }
    }

    fn cm_put() -> ResourceCommand {
        ResourceCommand::put(
            ResourceKey::namespaced("", "v1", "ConfigMap", "default", "cm"),
            serde_json::json!({"data": {"k": "v"}}),
            Reason::Operator,
        )
    }

    #[test]
    fn a_log_entry_written_before_the_marker_replays_under_v0() {
        // The exact shape every pre-T3.5 log entry has: a bare command.
        let legacy = serde_json::to_value(cm_put()).unwrap();
        assert!(legacy.get("semantics").is_none());
        let entry: LoggedCommand = serde_json::from_value(legacy).unwrap();
        assert_eq!(entry.semantics(), ApplySemantics::V0);
        assert_eq!(entry.command(), &cm_put());
    }

    #[test]
    fn this_binary_proposes_under_v4_and_the_marker_round_trips() {
        assert_eq!(ApplySemantics::CURRENT, ApplySemantics::V4);
        let entry = LoggedCommand::proposed(cm_put());
        assert_eq!(entry.semantics(), ApplySemantics::V4);
        let wire = serde_json::to_value(&entry).unwrap();
        // Flat: the marker sits beside the command's own fields.
        assert_eq!(wire["kind"], "put");
        assert_eq!(wire["semantics"], "v4");
        let back: LoggedCommand = serde_json::from_value(wire).unwrap();
        assert_eq!(back, entry);
    }

    #[test]
    fn an_older_binary_still_decodes_a_marked_entry_as_its_command() {
        // What a pre-T3.5 binary does with a V1 entry: decode it as a plain
        // ResourceCommand, ignoring the marker. Rollback relies on the entry
        // at least decoding.
        for cmd in [
            cm_put(),
            ResourceCommand::apply_ssa(
                ResourceKey::namespaced("", "v1", "ConfigMap", "default", "cm"),
                serde_json::json!({"data": {"a": "1"}}),
                ApplyMeta {
                    manager: "kubectl".into(),
                    force: false,
                    time: "2026-09-19T00:00:00Z".into(),
                },
                Some(crate::revision::Revision(7)),
                Reason::Operator,
            ),
        ] {
            let wire = serde_json::to_string(&LoggedCommand::proposed(cmd.clone())).unwrap();
            let old: ResourceCommand = serde_json::from_str(&wire).unwrap();
            assert_eq!(old, cmd);
        }
    }

    #[test]
    fn delete_at_threads_the_frozen_timestamp() {
        let cmd = ResourceCommand::delete_at(
            ResourceKey::namespaced("", "v1", "ConfigMap", "default", "fz"),
            None,
            Reason::Operator,
            Some("2026-06-08T00:00:00Z".into()),
        );
        match cmd {
            ResourceCommand::Delete {
                deletion_timestamp, ..
            } => assert_eq!(deletion_timestamp.as_deref(), Some("2026-06-08T00:00:00Z")),
            other => panic!("expected Delete, got {other:?}"),
        }
    }

    /// T3.6: the default delete carries the proposer's clock, read once at
    /// construction, and stays unconditional.
    #[test]
    fn delete_always_carries_the_proposers_clock() {
        let before = engenho_types::time::now_rfc3339_utc();
        let cmd = ResourceCommand::delete(
            ResourceKey::namespaced("", "v1", "Pod", "default", "gc"),
            Reason::GarbageCollector,
        );
        let after = engenho_types::time::now_rfc3339_utc();
        match cmd {
            ResourceCommand::Delete {
                deletion_timestamp,
                expected,
                ..
            } => {
                let ts = deletion_timestamp.expect("delete() carries a clock");
                // Fixed-width RFC3339 Zulu strings order chronologically.
                assert!(
                    before <= ts && ts <= after,
                    "the instant read at construction: {before} <= {ts} <= {after}"
                );
                assert_eq!(expected, None, "delete() stays unconditional");
            }
            other => panic!("expected Delete, got {other:?}"),
        }
    }
}

/// One predicate in a [`ResourceCommand::Txn`].
///
/// Deliberately NOT etcd's full compare grammar. etcd can compare on
/// `VERSION`, `CREATE`, `MOD` and `VALUE`; kube-apiserver only ever emits
/// `MOD` (and existence, expressed as `MOD == 0`). Modelling the two forms
/// that are actually used keeps the unused ones UNREPRESENTABLE rather than
/// stubbed — a stubbed compare that silently returns `true` would take the
/// wrong branch and corrupt state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "cmp", rename_all = "snake_case")]
pub enum TxnCompare {
    /// The key's live `mod_revision` equals `revision`.
    ModRevisionEq {
        key: ResourceKey,
        revision: Revision,
    },
    /// The key does not exist. etcd spells this `MOD(key) == 0`, and it is
    /// the compare kube-apiserver uses for every create.
    NotExists { key: ResourceKey },
}

/// One operation inside a transaction branch.
///
/// A branch cannot contain a nested `Txn`: etcd allows it, kube-apiserver
/// never emits it, and permitting it would make the revision-per-command
/// invariant recursive for no consumer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TxnOp {
    Put {
        key: ResourceKey,
        value: ResourceValue,
    },
    Delete {
        key: ResourceKey,
        /// Frozen at the boundary, exactly as [`ResourceCommand::Delete`]
        /// requires — the clock is not a replicated input.
        deletion_timestamp: Option<String>,
    },
}

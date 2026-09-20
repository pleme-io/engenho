//! What the etcd façade's own prose promises, pinned to what it does.
//!
//! ★ THREE CLAIMS THAT WERE FALSE OR STALE (etcd-04). The façade header in
//! `engenho-runtime` said that serving reads is what makes `snapshot save`
//! and every backup tool work. It is not: `Maintenance.Snapshot` refuses,
//! deliberately, because `etcdctl snapshot save` writes whatever bytes it
//! receives and reports success — so a façade that streamed anything not
//! restorable would hand an operator a backup discovered to be worthless
//! only during a disaster. The `db_size` comment beside it called the
//! trait's doc false in the PRESENT tense after etcd-03 had already
//! corrected that doc and made a zero size unrepresentable, so a reader
//! went looking for a live defect that no longer existed. And this crate's
//! manifest description named Velero among the tools the façade answers
//! for — Velero's etcd path is exactly the snapshot that is refused.
//!
//! ★ WHY THE BEHAVIOUR ASSERTION IS HERE AND NOT IN A SEPARATE FILE. A
//! phrase tripwire on its own is weak in one specific way: it outlives the
//! fact that justified it. If `Maintenance.Snapshot` ever starts serving a
//! genuine restorable image, the retracted sentences become TRUE and the
//! tripwire would go on forbidding them forever. So the same test asserts
//! the refusal. Whoever makes snapshot work fails `snapshot_save_is_refused`
//! first, and has to come back here and retire the rows.
//!
//! Tier: a phrase tripwire (a reworded claim still passes it) plus one
//! behavioural assertion — not a type. Binding every doc claim to the code
//! it describes is T5.10's work.

use std::path::PathBuf;

use engenho_etcd::pb::etcdserverpb::SnapshotRequest;
use engenho_etcd::pb::etcdserverpb::maintenance_server::Maintenance;
use engenho_etcd::server::{
    DbSize, EtcdRevision, EtcdStatusStore, MaintenanceSvc, ServerIdentity, StoreGone,
};
use tonic::Request;

/// One retracted claim: where it lived, what must not come back, and the
/// phrase proving the corrected text is still the text being read.
struct Retracted {
    /// Path relative to this crate's manifest directory.
    file: &'static str,
    /// The sentence that must not come back.
    claim: &'static str,
    /// A phrase from the corrected text (the positive control): it fails
    /// if the file was moved, emptied or rewritten, rather than passing
    /// because the retracted sentence is merely "absent".
    corrected: &'static str,
    /// What would have to become true in code before the claim could
    /// honestly return.
    until: &'static str,
}

const RETRACTED: &[Retracted] = &[
    Retracted {
        file: "../engenho-runtime/src/etcd_facade.rs",
        claim: "and every backup tool work",
        corrected: "`Maintenance.Snapshot` answers `Unimplemented`",
        until: "Maintenance.Snapshot streams a genuine restorable etcd image",
    },
    Retracted {
        file: "../engenho-runtime/src/etcd_facade.rs",
        claim: "The trait's doc says `None` becomes 0",
        corrected: "The trait's doc used to say `None` becomes 0",
        until: "EtcdStatusStore::db_size documents a None that is sent as 0 again, \
                which DbSize's NonZeroU64 now prevents",
    },
    Retracted {
        file: "Cargo.toml",
        claim: "Velero",
        corrected: "serves KV reads, Watch and Maintenance.Status over engenho's own store",
        until: "the façade serves a backup path Velero can actually restore from",
    },
];

#[test]
fn retracted_facade_claims_stay_retracted() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for row in RETRACTED {
        let path = root.join(row.file);
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("{}: cannot read ({e})", path.display()));
        assert!(
            text.contains(row.corrected),
            "{}: the corrected text is gone (expected {:?}); this row no longer \
             checks the file it names",
            row.file,
            row.corrected,
        );
        assert!(
            !text.contains(row.claim),
            "{}: retracted claim {:?} is back; it stays false until {}",
            row.file,
            row.claim,
            row.until,
        );
    }
}

/// A store that answers, so the refusal under test is `Snapshot`'s own and
/// not a `StoreGone` standing in for it.
struct LiveEnoughStore;

#[tonic::async_trait]
impl EtcdRevision for LiveEnoughStore {
    async fn revision(&self) -> Result<i64, StoreGone> {
        Ok(7)
    }
}

#[tonic::async_trait]
impl EtcdStatusStore for LiveEnoughStore {
    async fn applied_index(&self) -> Result<u64, StoreGone> {
        Ok(7)
    }

    async fn db_size(&self) -> Result<Option<DbSize>, StoreGone> {
        Ok(DbSize::measured(4096))
    }

    async fn is_leader(&self) -> Result<bool, StoreGone> {
        Ok(true)
    }
}

/// The code fact the rows above were retracted for.
#[tokio::test]
async fn snapshot_save_is_refused_so_no_doc_may_promise_a_backup() {
    let svc = MaintenanceSvc {
        store: LiveEnoughStore,
        identity: ServerIdentity::default(),
    };
    let refusal = svc
        .snapshot(Request::new(SnapshotRequest::default()))
        .await
        .err()
        .expect("Maintenance.Snapshot must refuse: a fake backup is worse than none");
    assert_eq!(
        refusal.code(),
        tonic::Code::Unimplemented,
        "the refusal must be typed Unimplemented, not a transport-shaped error: {refusal}",
    );
}

use engenho_types::state_class::StateClass;
use engenho_types::written::WrittenPart;
use proptest::prelude::*;
use serde_json::{Value, json};

use crate::command::{PatchType, Reason, ResourceCommand, TxnOp};
use crate::resource::ResourceKey;
use crate::revision::{Change, ChangeKind};
use crate::state::ResourceCatalog;

fn keys() -> [ResourceKey; 5] {
    let namespaced = |group: &str, kind: &str, ns: &str, name: &str| {
        ResourceKey::namespaced(group, "v1", kind, ns, name)
    };
    [
        namespaced("apps", "Deployment", "default", "web"),
        namespaced("coordination.k8s.io", "Lease", "kube-node-lease", "n1"),
        namespaced("coordination.k8s.io", "Lease", "kube-system", "leader"),
        namespaced("example.com", "Thing", "default", "t"),
        ResourceKey::cluster_scoped("", "v1", "Node", "n1"),
    ]
}

fn body(n: u8) -> Value {
    json!({
        "metadata": {"labels": {"l": (n % 2).to_string()}},
        "spec": {"asked": n / 2 % 2},
        "status": {"seen": n / 4 % 2, "collisionCount": n / 8 % 2}
    })
}

fn command() -> impl Strategy<Value = ResourceCommand> {
    let key = || (0usize..5).prop_map(|i| keys()[i].clone());
    let put = |(key, n)| ResourceCommand::put(key, body(n), Reason::Operator);
    prop_oneof![
        3 => (key(), 0u8..16).prop_map(put),
        2 => (key(), 0u8..16).prop_map(|(key, n)| ResourceCommand::Patch {
            key,
            patch: json!({"status": body(n)["status"]}),
            patch_type: PatchType::Merge,
            apply: None,
            expected: None,
            reason: Reason::Controller,
        }),
        1 => key().prop_map(|key| ResourceCommand::delete(key, Reason::Operator)),
        1 => (key(), key(), 0u8..16).prop_map(|(put, gone, n)| ResourceCommand::Txn {
            compares: vec![],
            success: vec![
                TxnOp::Put { key: put, value: body(n) },
                TxnOp::Delete { key: gone, deletion_timestamp: None },
            ],
            failure: vec![],
            reason: Reason::Operator,
        }),
    ]
}

fn covers(parts: &[WrittenPart], path: &str) -> bool {
    parts.iter().any(|p| path.starts_with(&p.path))
}

fn assert_named(change: &Change) {
    let parts = change.written();
    assert!(!parts.is_empty(), "{change:?} names nothing");
    let whole = parts.iter().any(|p| p.path.is_empty());
    match (&change.prior, change.kind) {
        (Some(old), ChangeKind::Put) => {
            for path in [
                "/metadata/labels",
                "/spec/asked",
                "/status/seen",
                "/status/collisionCount",
            ] {
                let changed = old.pointer(path) != change.value.pointer(path);
                assert!(!changed || covers(&parts, path), "{path} is not named");
                assert!(changed || whole || !covers(&parts, path) || !path.starts_with("/status"));
            }
        }
        _ => assert!(whole, "a birth or an end is the whole object"),
    }
    let node_lease = change.key.namespace.as_deref() == Some("kube-node-lease");
    let known = matches!(change.key.kind.as_str(), "Deployment" | "Node");
    for part in &parts {
        let light = part.class == StateClass::Observed;
        let told_again = known
            && part.path.starts_with("/status")
            && !(change.key.kind == "Deployment" && part.path.ends_with("collisionCount"));
        assert_eq!(
            light,
            node_lease || told_again,
            "{part:?} of {:?}",
            change.key
        );
    }
}

proptest! {
    #[test]
    fn every_write_names_the_class_of_each_part_it_writes(
        commands in proptest::collection::vec(command(), 1..40),
    ) {
        let mut catalog = ResourceCatalog::default();
        for (at, command) in commands.iter().enumerate() {
            let outcome = catalog.apply(command, 1, at as u64 + 1);
            for change in outcome.changes() {
                assert_named(change);
            }
        }
    }
}

//! The revisions of a `DaemonSet`'s or a `StatefulSet`'s template, kept as
//! `ControllerRevision` objects: what `kubectl rollout history` lists, what
//! `undo` goes back to, and what a pod below a partition is still made from.

use std::collections::BTreeSet;

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{ListScope, StoreMesh, resource::ResourceKey};
use serde_json::{Value, json};

use crate::meta::ObjectMeta;
use crate::owner::{OwnerReference, is_owned_by};
use crate::rollout::{CONTROLLER_REVISION_HASH_LABEL, TemplateRevision};

/// What a revision of `parent`'s template is called.
#[must_use]
pub fn name_of(parent: &str, revision: &TemplateRevision) -> String {
    [parent, "-", revision.as_str()].concat()
}

fn number(revision: &Value) -> i64 {
    revision["revision"].as_i64().unwrap_or(0)
}

/// The revisions `parent` has, oldest first.
pub async fn of(store: &StoreMesh, namespace: &str, parent: &str) -> Vec<(ResourceKey, Value)> {
    let scope = ListScope::new("apps", "v1", "ControllerRevision", Some(namespace));
    let mut kept = store
        .list_where(scope, |revision| is_owned_by(revision, parent))
        .await;
    kept.sort_by_key(|(key, revision)| (number(revision), key.name.clone()));
    kept
}

/// The template a revision holds.
#[must_use]
pub fn template_in(revision: &Value) -> Option<Value> {
    let mut template = revision.pointer("/data/spec/template")?.clone();
    template.as_object_mut()?.remove("$patch");
    Some(template)
}

/// A client finds the revision of a template by comparing the two byte for
/// byte, and Go writes no field that is null.
fn leave_out_nulls(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.retain(|_, field| !field.is_null());
            fields.values_mut().for_each(leave_out_nulls);
        }
        Value::Array(items) => items.iter_mut().for_each(leave_out_nulls),
        _ => {}
    }
}

/// What has to be written so that `revision` is the newest that is kept, and
/// so that no more than `revisionHistoryLimit` others are, those in `used`
/// aside.
#[must_use]
pub fn settle(
    parent: &Value,
    owner: &OwnerReference,
    revision: &TemplateRevision,
    kept: &[(ResourceKey, Value)],
    used: &BTreeSet<String>,
) -> Vec<ResourceCommand> {
    let (Some(name), Some(namespace)) = (parent.name(), parent.namespace()) else {
        return Vec::new();
    };
    let name = name_of(name, revision);
    let newest = kept.iter().map(|(_, r)| number(r)).max().unwrap_or(0);
    let mut out = Vec::new();
    match kept.iter().find(|(key, _)| key.name == name) {
        Some((_, held)) if number(held) == newest => {}
        Some((key, _)) => out.push(ResourceCommand::patch(
            key.clone(),
            json!({ "revision": newest + 1 }),
            Reason::Controller,
        )),
        None => {
            let mut template = parent["spec"]["template"].clone();
            leave_out_nulls(&mut template);
            template["$patch"] = json!("replace");
            let mut labels = parent["spec"]["template"]["metadata"]["labels"].clone();
            if !labels.is_object() {
                labels = json!({});
            }
            labels[CONTROLLER_REVISION_HASH_LABEL] = json!(revision.as_str());
            out.push(ResourceCommand::Put {
                key: ResourceKey::namespaced("apps", "v1", "ControllerRevision", namespace, &name),
                value: json!({
                    "apiVersion": "apps/v1",
                    "kind": "ControllerRevision",
                    "metadata": {
                        "name": name,
                        "namespace": namespace,
                        "labels": labels,
                        "ownerReferences": [owner.to_value()],
                    },
                    "data": { "spec": { "template": template } },
                    "revision": newest + 1,
                }),
                expected: None,
                reason: Reason::Controller,
            });
        }
    }
    let limit = parent["spec"]["revisionHistoryLimit"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(10);
    let idle: Vec<_> = kept
        .iter()
        .filter(|(key, _)| key.name != name && !used.contains(&key.name))
        .collect();
    let over = idle.len().saturating_sub(limit);
    out.extend(
        idle.into_iter()
            .take(over)
            .map(|(key, _)| ResourceCommand::delete(key.clone(), Reason::Controller)),
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(image: &str) -> Value {
        json!({ "metadata": { "name": "web", "namespace": "n", "uid": "u" }, "spec": {
            "revisionHistoryLimit": 1,
            "template": { "metadata": { "labels": { "app": "web" } },
                "spec": { "containers": [{ "name": "c", "image": image }] } } } })
    }

    fn written(command: &ResourceCommand) -> (ResourceKey, Value) {
        match command {
            ResourceCommand::Put { key, value, .. } => (key.clone(), value.clone()),
            other => panic!("not a put: {other:?}"),
        }
    }

    #[test]
    fn a_template_is_kept_once_and_is_the_newest_again_when_gone_back_to() {
        let owner = crate::owner::owner_ref_for(&set("a:1"), "apps/v1", "DaemonSet").unwrap();
        let settled = |of: &Value, kept: &[(ResourceKey, Value)]| {
            let revision = TemplateRevision::of(of).unwrap();
            settle(of, &owner, &revision, kept, &BTreeSet::new())
        };
        let mut said = set("a:1");
        said["spec"]["template"]["metadata"]["creationTimestamp"] = Value::Null;
        let first = written(&settled(&said, &[])[0]);
        assert_eq!(first.1["revision"], 1);
        assert_eq!(
            template_in(&first.1).unwrap(),
            set("a:1")["spec"]["template"]
        );
        let mut kept = vec![first];
        assert!(settled(&set("a:1"), &kept).is_empty());
        kept.push(written(&settled(&set("a:2"), &kept)[0]));
        assert_eq!(kept[1].1["revision"], 2);
        let back = settled(&set("a:1"), &kept);
        assert!(matches!(&back[0], ResourceCommand::Patch { patch, .. } if patch["revision"] == 3));
        let third = settled(&set("a:3"), &kept);
        assert_eq!(third.len(), 2, "one is written and the oldest goes");
        assert!(matches!(&third[1], ResourceCommand::Delete { key, .. } if *key == kept[0].0));
    }
}

//! What an API server behind engenho finds in the cluster when it starts:
//! how to know that engenho calls, and leave to ask about its callers.

use std::collections::BTreeMap;
use std::sync::Arc;

use engenho_apiserver::aggregated::REMOTE_HEADERS;
use engenho_apiserver::{Aggregator, FRONT_PROXY_NAME, issue_front_proxy};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{ResourceKey, StoreMesh};
use engenho_types::generated_v1_34::core_v1::ConfigMap;
use engenho_types::generated_v1_34::rbac_v1::{ClusterRole, PolicyRule, Role};
use engenho_types::meta::ObjectMeta;

use crate::boot_config::BootConfig;
use crate::error::RuntimeError;

const WHERE: &str = "kube-system";
const PUBLISHED: &str = "extension-apiserver-authentication";
const READER: &str = "extension-apiserver-authentication-reader";
const DELEGATOR: &str = "system:auth-delegator";

/// What sends requests on, and what has to be in the cluster for it.
pub(crate) fn prepare(
    boot: &BootConfig,
    store: &Arc<StoreMesh>,
) -> Result<(Arc<Aggregator>, Vec<(ResourceKey, serde_json::Value)>), RuntimeError> {
    let refused = |e: engenho_apiserver::PkiError| RuntimeError::Server(e.into());
    let ca = crate::membership::cluster_ca(boot).map_err(refused)?;
    let front = issue_front_proxy(&ca).map_err(refused)?;
    let pem = [front.client.key_pem.as_str(), &front.client.cert_pem].concat();
    let aggregator = Aggregator::new(store.clone(), &pem)
        .map_err(|why| refused(engenho_apiserver::PkiError::ClientVerifier(why)))?;
    let published = published(ca.cert_pem(), &front.ca_cert_pem)
        .map_err(|e| RuntimeError::Server(crate::runtime::seed_serialize_err(PUBLISHED, &e)))?;
    Ok((Arc::new(aggregator), published))
}

/// Put them there, over what an earlier boot put.
pub(crate) async fn publish(
    store: &StoreMesh,
    published: Vec<(ResourceKey, serde_json::Value)>,
) -> Result<(), RuntimeError> {
    for (key, mut value) in published {
        crate::runtime::stamp_creation_timestamp_value(&mut value);
        store
            .propose(ResourceCommand::Put {
                key,
                value,
                expected: None,
                reason: Reason::Operator,
            })
            .await?;
    }
    Ok(())
}

fn published(
    client_ca: &str,
    front_proxy_ca: &str,
) -> Result<Vec<(ResourceKey, serde_json::Value)>, serde_json::Error> {
    let mut data = BTreeMap::from([
        ("client-ca-file".to_string(), client_ca.to_string()),
        (
            "requestheader-client-ca-file".to_string(),
            front_proxy_ca.to_string(),
        ),
        (
            "requestheader-allowed-names".to_string(),
            serde_json::to_string(&[FRONT_PROXY_NAME])?,
        ),
    ]);
    for (key, header) in REMOTE_HEADERS {
        data.insert(key.to_string(), serde_json::to_string(&[header])?);
    }
    let named = |name: &str, namespace: Option<&str>| ObjectMeta {
        name: name.to_string(),
        namespace: namespace.map(str::to_string),
        ..ObjectMeta::default()
    };
    let rule = |group: &str, resource: &str, verbs: &[&str]| PolicyRule {
        api_groups: vec![group.to_string()],
        resources: vec![resource.to_string()],
        verbs: verbs.iter().map(|v| (*v).to_string()).collect(),
        ..PolicyRule::default()
    };
    let rbac = |kind, namespace: Option<&str>, name| ResourceKey {
        namespace: namespace.map(str::to_string),
        ..ResourceKey::cluster_scoped("rbac.authorization.k8s.io", "v1", kind, name)
    };
    Ok(vec![
        (
            ResourceKey::namespaced("", "v1", "ConfigMap", WHERE, PUBLISHED),
            serde_json::to_value(ConfigMap {
                metadata: named(PUBLISHED, Some(WHERE)),
                data,
                ..ConfigMap::default()
            })?,
        ),
        (
            rbac("Role", Some(WHERE), READER),
            serde_json::to_value(Role {
                metadata: named(READER, Some(WHERE)),
                rules: vec![PolicyRule {
                    resource_names: vec![PUBLISHED.to_string()],
                    ..rule("", "configmaps", &["get", "list", "watch"])
                }],
            })?,
        ),
        (
            rbac("ClusterRole", None, DELEGATOR),
            serde_json::to_value(ClusterRole {
                metadata: named(DELEGATOR, None),
                rules: vec![
                    rule("authentication.k8s.io", "tokenreviews", &["create"]),
                    rule("authorization.k8s.io", "subjectaccessreviews", &["create"]),
                ],
                ..ClusterRole::default()
            })?,
        ),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_reads_who_asked_from_what_is_published() {
        let all = published("cluster", "front").unwrap();
        let data = &all[0].1["data"];
        assert_eq!(data["client-ca-file"], "cluster");
        assert_eq!(data["requestheader-client-ca-file"], "front");
        assert_eq!(
            data["requestheader-allowed-names"],
            r#"["front-proxy-client"]"#
        );
        assert_eq!(
            data["requestheader-username-headers"],
            r#"["X-Remote-User"]"#
        );
        assert_eq!(all[1].0.namespace.as_deref(), Some(WHERE));
        assert_eq!(all[1].1["rules"][0]["resourceNames"][0], PUBLISHED);
    }
}

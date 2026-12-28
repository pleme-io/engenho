//! The admission webhooks, wired to this system: the configurations come from
//! the store, the calls go out over HTTPS. What is asked and what is done with
//! the answers is [`engenho_controllers::admission_webhook`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use engenho_controllers::MutatingWebhookPlugin;
use engenho_controllers::admission::Half;
use engenho_controllers::admission_policy::PolicyPlugin;
use engenho_controllers::admission_webhook::{
    Asks, Destination, Pluralizer, StoreServiceResolver, WebhookCaller, WebhookConfigSource,
};
use engenho_controllers::crd_conversion::{CustomKind, KindVersions, api_version};
use engenho_controllers::label_selector::labels_of;
use engenho_store::{ResourceKey, StoreMesh};
use engenho_types::generated_v1_34::RESOURCE_CATALOG;

use crate::handler::inject_type_meta;
use crate::outbound_client::OutboundClient;

const GROUP: &str = "admissionregistration.k8s.io";
const NAME_LABEL: &str = "kubernetes.io/metadata.name";

/// Reads the configurations on every request, so one that was just applied
/// is asked about the next write.
pub struct StoreWebhookConfigSource {
    store: Arc<StoreMesh>,
}

impl StoreWebhookConfigSource {
    /// New source over `store`.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>) -> Self {
        Self { store }
    }

    async fn every(&self, group: &str, kind: &str) -> Vec<Value> {
        let version = RESOURCE_CATALOG
            .iter()
            .find(|d| d.group == group && d.kind == kind)
            .map_or("v1", |d| d.version);
        self.store
            .list(group, version, kind, None)
            .await
            .into_iter()
            .map(|(_, v)| v)
            .collect()
    }

    async fn definition(&self, group: &str, kind: &str) -> Option<Value> {
        self.every("apiextensions.k8s.io", "CustomResourceDefinition")
            .await
            .into_iter()
            .find(|crd| {
                crd.pointer("/spec/group").and_then(Value::as_str) == Some(group)
                    && crd.pointer("/spec/names/kind").and_then(Value::as_str) == Some(kind)
            })
    }
}

#[async_trait]
impl WebhookConfigSource for StoreWebhookConfigSource {
    async fn mutating_configs(&self) -> Vec<Value> {
        self.every(GROUP, "MutatingWebhookConfiguration").await
    }

    async fn validating_configs(&self) -> Vec<Value> {
        self.every(GROUP, "ValidatingWebhookConfiguration").await
    }

    async fn namespace_labels(&self, namespace: &str) -> Option<BTreeMap<String, String>> {
        let key = ResourceKey::cluster_scoped("", "v1", "Namespace", namespace);
        let mut labels = labels_of(&self.store.get(&key).await?);
        labels
            .entry(NAME_LABEL.to_string())
            .or_insert_with(|| namespace.to_string());
        Some(labels)
    }

    async fn policies(&self, kind: &str) -> (Vec<Value>, Vec<Value>) {
        let policies = self.every(GROUP, kind).await;
        if policies.is_empty() {
            return (policies, Vec::new());
        }
        let bindings = self.every(GROUP, &[kind, "Binding"].concat()).await;
        (policies, bindings)
    }

    async fn schema(&self, group: &str, version: &str, kind: &str) -> Option<Value> {
        self.definition(group, kind)
            .await?
            .pointer("/spec/versions")?
            .as_array()?
            .iter()
            .find(|v| v.get("name").and_then(Value::as_str) == Some(version))?
            .pointer("/schema/openAPIV3Schema")
            .cloned()
    }

    async fn namespace(&self, namespace: &str) -> Option<Value> {
        let key = ResourceKey::cluster_scoped("", "v1", "Namespace", namespace);
        let stored = self.store.get(&key).await?;
        Some(inject_type_meta(&stored, "v1".into(), "Namespace"))
    }

    async fn every_object(
        &self,
        group: &str,
        version: &str,
        kind: &str,
    ) -> Option<(bool, Vec<Value>)> {
        let built_in = RESOURCE_CATALOG
            .iter()
            .find(|d| d.group == group && d.version == version && d.kind == kind);
        let (namespaced, kept_under) = match built_in {
            Some(kind) => (kind.namespaced, version.to_string()),
            None => {
                let crd = self.definition(group, kind).await?;
                let served = CustomKind::of(&crd)?.versions;
                if !served.iter().any(|v| v == version) {
                    return None;
                }
                (
                    crd.pointer("/spec/scope").and_then(Value::as_str) == Some("Namespaced"),
                    KindVersions::of(&crd).map_or(version.to_string(), |v| v.kept_under),
                )
            }
        };
        let api_version = api_version(group, &kept_under);
        let all = self
            .store
            .list(group, &kept_under, kind, None)
            .await
            .iter()
            .map(|(_, object)| inject_type_meta(object, api_version.clone(), kind))
            .collect();
        Some((namespaced, all))
    }

    async fn custom_kind(&self, group: &str, kind: &str) -> Option<CustomKind> {
        self.definition(group, kind)
            .await
            .as_ref()
            .and_then(CustomKind::of)
    }
}

#[async_trait]
impl WebhookCaller for OutboundClient {
    async fn call(
        &self,
        to: &Destination,
        ca_bundle: Option<&str>,
        timeout_seconds: u32,
        review_request: &Value,
    ) -> Result<Value, String> {
        let within = Duration::from_secs(u64::from(timeout_seconds.max(1)));
        self.post(to, ca_bundle, within, review_request).await
    }
}

/// The plural of a built-in kind, from the generated catalog.
#[must_use]
pub fn catalog_pluralizer() -> Pluralizer {
    Box::new(|group, version, kind| {
        RESOURCE_CATALOG
            .iter()
            .find(|d| d.group == group && d.version == version && d.kind == kind)
            .map(|d| d.plural.to_string())
    })
}

/// The webhooks installed in `store`, asked over HTTPS. It goes last in its
/// chain.
#[must_use]
pub fn installed_webhooks(store: &Arc<StoreMesh>, asks: Asks) -> MutatingWebhookPlugin {
    MutatingWebhookPlugin::new(
        Arc::new(StoreWebhookConfigSource::new(store.clone())),
        Arc::new(OutboundClient::default()),
        catalog_pluralizer(),
    )
    .with_resolver(Arc::new(StoreServiceResolver::new(store.clone())))
    .with_asks(asks)
}

/// The policies in force in `store`: those that change what is written, or
/// those that judge it.
#[must_use]
pub fn policies_in_force(store: &Arc<StoreMesh>, half: Half, asks: Asks) -> PolicyPlugin {
    PolicyPlugin::new(Arc::new(installed_webhooks(store, Asks::Off)), half, asks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pluralizer_uses_catalog() {
        let p = catalog_pluralizer();
        assert_eq!(p("", "v1", "Pod").as_deref(), Some("pods"));
        assert_eq!(p("", "v1", "Endpoints").as_deref(), Some("endpoints"));
        assert_eq!(p("nope.io", "v1", "Nope"), None);
    }
}

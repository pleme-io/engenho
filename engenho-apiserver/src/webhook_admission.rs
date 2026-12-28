//! The admission webhooks, wired to this system: the configurations come from
//! the store, the calls go out over HTTPS. What is asked and what is done with
//! the answers is [`engenho_controllers::admission_webhook`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use engenho_controllers::MutatingWebhookPlugin;
use engenho_controllers::admission_webhook::{
    Asks, Destination, Pluralizer, StoreServiceResolver, WebhookCaller, WebhookConfigSource,
};
use engenho_controllers::label_selector::labels_of;
use engenho_store::{ResourceKey, StoreMesh};
use engenho_types::generated_v1_34::RESOURCE_CATALOG;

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
        self.store
            .list(group, "v1", kind, None)
            .await
            .into_iter()
            .map(|(_, v)| v)
            .collect()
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

    async fn custom_plural(&self, group: &str, kind: &str) -> Option<String> {
        self.every("apiextensions.k8s.io", "CustomResourceDefinition")
            .await
            .iter()
            .filter_map(|crd| crd.get("spec"))
            .find(|spec| {
                spec.get("group").and_then(Value::as_str) == Some(group)
                    && spec.pointer("/names/kind").and_then(Value::as_str) == Some(kind)
            })?
            .pointer("/names/plural")?
            .as_str()
            .map(str::to_string)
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

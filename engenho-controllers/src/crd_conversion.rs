//! One custom kind served in several versions, as one set of objects.
//!
//! An object is kept once, in the CRD's storage version, and converted to
//! the version it is asked for in. Its store key has a version too, and that
//! one is only an address: the kind's [`KEPT_UNDER`], chosen once and written
//! on the CRD. A CRD that changes its storage version therefore moves
//! nothing, and no watch is told of a deletion that did not happen. What an
//! object is written in is what its own `apiVersion` says.
//!
//! `strategy: None` relabels and does nothing else. `strategy: Webhook` asks
//! the webhook, and one that cannot be asked fails the request: a relabel
//! instead would hand a client fields in the shape of another version.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use engenho_store::command::{Reason, ResourceCommand, ResourceOp, TxnCompare, TxnOp};
use engenho_store::{ResourceKey, StoreMesh, mint_uid};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tracing::{info, warn};

use crate::admission_webhook::WebhookCaller;
use crate::outbound::{Destination, ServiceRef, ServiceResolver};

/// The CRD annotation naming the version its objects' store keys carry.
pub const KEPT_UNDER: &str = "engenho.pleme.io/kept-under";

/// How long a conversion webhook has, as upstream's.
const ANSWERS_WITHIN_SECONDS: u32 = 30;

/// The objects already said to have another at home by their name.
pub type Told = BTreeSet<String>;

const GROUP: &str = "apiextensions.k8s.io";

/// How a CRD says its versions convert.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Strategy {
    /// The versions have one shape; only `apiVersion` changes.
    Relabel,
    /// A webhook converts.
    Webhook(Hook),
    /// A built-in kind with a second name.
    Twin(crate::twin::Twin),
}

/// `spec.conversion.webhook.clientConfig`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[allow(missing_docs)]
pub struct Hook {
    pub url: Option<String>,
    pub service: Option<ServiceRef>,
    pub ca_bundle: Option<String>,
}

/// A kind whose versions are one set of objects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KindVersions {
    /// The version in every store key of the kind.
    pub kept_under: String,
    /// The group of the key, where it is not the one it is served in.
    pub kept_group: Option<String>,
    /// The version an object is written in.
    pub stored: String,
    #[allow(missing_docs)]
    pub strategy: Strategy,
}

/// Why an object could not be converted.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("conversion webhook for {kind} failed: {why}")]
#[allow(missing_docs)]
pub struct ConversionError {
    pub kind: String,
    pub why: String,
}

fn text<'a>(at: &'a Value, pointer: &str) -> Option<&'a str> {
    at.pointer(pointer).and_then(Value::as_str)
}

/// The versions a CRD declares, served or not.
fn declared(crd: &Value) -> Vec<&str> {
    crd.pointer("/spec/versions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|v| v.get("name")?.as_str())
        .collect()
}

/// The one version marked `storage`. `None` for a CRD with none or several.
#[must_use]
pub fn storage_version(crd: &Value) -> Option<&str> {
    let mut marked = crd
        .pointer("/spec/versions")
        .and_then(Value::as_array)?
        .iter()
        .filter(|v| v.get("storage").and_then(Value::as_bool) == Some(true))
        .filter_map(|v| v.get("name")?.as_str());
    marked.next().filter(|_| marked.next().is_none())
}

fn strategy(crd: &Value) -> Strategy {
    if text(crd, "/spec/conversion/strategy") != Some("Webhook") {
        return Strategy::Relabel;
    }
    let client = crd.pointer("/spec/conversion/webhook/clientConfig");
    let of = |key: &str| Some(client?.get(key)?.as_str()?.to_string());
    Strategy::Webhook(Hook {
        url: of("url"),
        service: client
            .and_then(|c| c.get("service"))
            .and_then(ServiceRef::read),
        ca_bundle: of("caBundle"),
    })
}

/// What a CRD says of its kind that a request for one of its objects needs.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub struct CustomKind {
    pub plural: String,
    /// The versions it is served in.
    pub versions: Vec<String>,
    pub strategy: Strategy,
}

impl CustomKind {
    #[allow(missing_docs)]
    #[must_use]
    pub fn of(crd: &Value) -> Option<Self> {
        Some(Self {
            plural: text(crd, "/spec/names/plural")?.to_string(),
            versions: crd
                .pointer("/spec/versions")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|v| v.get("served").and_then(Value::as_bool) == Some(true))
                .filter_map(|v| Some(v.get("name")?.as_str()?.to_string()))
                .collect(),
            strategy: strategy(crd),
        })
    }
}

impl KindVersions {
    /// `None` while the CRD does not say where its objects are kept, or says
    /// they are where a CRD with one version keeps them anyway.
    #[must_use]
    pub fn of(crd: &Value) -> Option<Self> {
        let kept_under = crd
            .pointer("/metadata/annotations")?
            .get(KEPT_UNDER)?
            .as_str()?;
        if declared(crd) == [kept_under] {
            return None;
        }
        Some(Self {
            kept_group: None,
            kept_under: kept_under.to_string(),
            stored: storage_version(crd)?.to_string(),
            strategy: strategy(crd),
        })
    }
}

struct Nobody;

const NOBODY: &str = "this kind has no conversion webhook";

#[async_trait::async_trait]
impl WebhookCaller for Nobody {
    async fn call(
        &self,
        _to: &Destination,
        _ca_bundle: Option<&str>,
        _within: u32,
        _body: &Value,
    ) -> Result<Value, String> {
        Err(NOBODY.into())
    }
}

#[async_trait::async_trait]
impl ServiceResolver for Nobody {
    async fn address(&self, _wanted: &ServiceRef) -> Result<std::net::SocketAddr, String> {
        Err(NOBODY.into())
    }
}

/// Converts objects of custom kinds.
pub struct Converter {
    caller: Arc<dyn WebhookCaller>,
    resolver: Arc<dyn ServiceResolver>,
}

impl Converter {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(caller: Arc<dyn WebhookCaller>, resolver: Arc<dyn ServiceResolver>) -> Self {
        Self { caller, resolver }
    }

    /// One that calls nobody, for kinds that are converted here.
    #[must_use]
    pub fn at_home() -> Self {
        Self::new(Arc::new(Nobody), Arc::new(Nobody))
    }

    /// `objects` in `api_version`, in the order they came. One that is there
    /// already is not sent anywhere.
    ///
    /// # Errors
    /// The webhook gave no answer that can be used.
    pub async fn convert(
        &self,
        strategy: &Strategy,
        api_version: &str,
        mut objects: Vec<Value>,
    ) -> Result<Vec<Value>, ConversionError> {
        let others: Vec<usize> = objects
            .iter()
            .enumerate()
            .filter(|(_, o)| text(o, "/apiVersion") != Some(api_version))
            .map(|(i, _)| i)
            .collect();
        let hook = match strategy {
            _ if others.is_empty() => return Ok(objects),
            Strategy::Relabel => {
                for at in others {
                    if let Some(object) = objects[at].as_object_mut() {
                        object.insert("apiVersion".into(), api_version.into());
                    }
                }
                return Ok(objects);
            }
            Strategy::Twin(twin) => {
                return Ok(objects
                    .into_iter()
                    .map(|object| twin.told_in(api_version, object))
                    .collect());
            }
            Strategy::Webhook(hook) => hook,
        };
        let asked: Vec<Value> = others.iter().map(|at| objects[*at].clone()).collect();
        let kind = [
            text(&asked[0], "/apiVersion").unwrap_or_default(),
            ", Kind=",
            text(&asked[0], "/kind").unwrap_or_default(),
        ]
        .concat();
        let converted = self
            .ask(hook, api_version, &asked)
            .await
            .map_err(|why| ConversionError { kind, why })?;
        for (at, object) in others.into_iter().zip(converted) {
            objects[at] = object;
        }
        Ok(objects)
    }

    async fn ask(
        &self,
        hook: &Hook,
        api_version: &str,
        asked: &[Value],
    ) -> Result<Vec<Value>, String> {
        let to = match (&hook.url, &hook.service) {
            (Some(url), _) => Destination::url(url),
            (None, Some(service)) => {
                Destination::service(service, self.resolver.address(service).await?)
            }
            (None, None) => return Err("its clientConfig names no url and no service".into()),
        };
        let uid = mint_uid(
            &asked
                .iter()
                .filter_map(|o| text(o, "/metadata/uid"))
                .chain([api_version])
                .collect::<Vec<_>>()
                .join(" "),
            engenho_store::Revision::default(),
        );
        let review = json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "ConversionReview",
            "request": { "uid": uid, "desiredAPIVersion": api_version, "objects": asked },
        });
        let answer = self
            .caller
            .call(
                &to,
                hook.ca_bundle.as_deref(),
                ANSWERS_WITHIN_SECONDS,
                &review,
            )
            .await?;
        read(&answer, &uid, api_version, asked)
    }
}

/// What the webhook answered, held to upstream's rules: every object, in
/// order, in the version asked for, and still the same object. It may change
/// labels and annotations and nothing else in `metadata`.
fn read(
    answer: &Value,
    uid: &str,
    api_version: &str,
    asked: &[Value],
) -> Result<Vec<Value>, String> {
    let response = answer
        .get("response")
        .ok_or("it answered without a response")?;
    if text(response, "/uid") != Some(uid) {
        return Err("it answered another request".into());
    }
    if text(response, "/result/status") != Some("Success") {
        return Err(text(response, "/result/message")
            .unwrap_or("it refused and did not say why")
            .to_string());
    }
    let converted = response
        .get("convertedObjects")
        .and_then(Value::as_array)
        .filter(|converted| converted.len() == asked.len())
        .ok_or("it did not answer with as many objects as it was sent")?;
    asked
        .iter()
        .zip(converted)
        .map(|(was, is)| {
            if text(is, "/apiVersion") != Some(api_version) {
                return Err(["it did not convert to ", api_version].concat());
            }
            if is.get("kind") != was.get("kind") {
                return Err("it changed the kind".to_string());
            }
            for field in ["name", "namespace", "uid"] {
                if is.pointer(&["/metadata/", field].concat())
                    != was.pointer(&["/metadata/", field].concat())
                {
                    return Err(["it changed metadata.", field].concat());
                }
            }
            let mut kept = is.clone();
            let mut metadata = was.get("metadata").cloned().unwrap_or_else(|| json!({}));
            if let Some(metadata) = metadata.as_object_mut() {
                for field in ["labels", "annotations"] {
                    metadata.remove(field);
                    if let Some(new) = is.pointer(&["/metadata/", field].concat()) {
                        metadata.insert(field.to_string(), new.clone());
                    }
                }
            }
            kept["metadata"] = metadata;
            Ok(kept)
        })
        .collect()
}

/// Bring every CRD's objects under one version, and answer the CRDs as they
/// then are.
///
/// Older releases kept an object under the version it was written through, so
/// one kind could be two sets. The home is the version that already holds the
/// objects, and the storage version when several do or none does; what is
/// elsewhere is moved whole, in one transaction. Two objects of one name
/// cannot become one: the one that is home is served and the other is kept
/// where it is and named in the log.
pub async fn bring_together(store: &StoreMesh, crds: &mut [(ResourceKey, Value)], told: &mut Told) {
    for (crd_key, crd) in crds {
        let versions: Vec<String> = declared(crd).into_iter().map(str::to_string).collect();
        let (Some(group), Some(kind), Some(stored)) = (
            text(crd, "/spec/group").map(str::to_string),
            text(crd, "/spec/names/kind").map(str::to_string),
            storage_version(crd).map(str::to_string),
        ) else {
            continue;
        };
        let said = crd
            .pointer("/metadata/annotations")
            .and_then(|a| a.get(KEPT_UNDER))
            .and_then(Value::as_str)
            .map(str::to_string);
        if versions.len() < 2 && said.is_none() {
            continue;
        }
        let mut held: BTreeMap<&String, Vec<(ResourceKey, Value)>> = BTreeMap::new();
        for version in &versions {
            let objects = store.list(&group, version, &kind, None).await;
            if !objects.is_empty() {
                held.insert(version, objects);
            }
        }
        let home = said.clone().unwrap_or_else(|| {
            let mut holders = held.keys();
            match (holders.next(), holders.next()) {
                (Some(one), None) => (*one).clone(),
                _ => stored,
            }
        });
        if said.is_none() {
            match say_home(store, crd_key, crd, &home).await {
                Ok(said) => *crd = said,
                Err(why) => {
                    warn!(crd = %crd_key.name, %why, "a custom kind's versions stay apart for now");
                    continue;
                }
            }
        }
        for (version, objects) in held {
            if *version == home {
                continue;
            }
            for (key, object) in objects {
                match rehome(store, &key, object, &home).await {
                    Ok(true) => {
                        info!(object = %key.label(), under = %home, "moved to where its kind is kept");
                    }
                    Ok(false) if !told.insert(key.label()) => {}
                    Ok(false) => {
                        warn!(object = %key.label(), under = %home, "not served: another object has its name");
                    }
                    Err(why) => {
                        warn!(object = %key.label(), %why, "not moved to where its kind is kept");
                    }
                }
            }
        }
    }
}

async fn say_home(
    store: &StoreMesh,
    key: &ResourceKey,
    crd: &Value,
    home: &str,
) -> Result<Value, String> {
    let read = text(crd, "/metadata/resourceVersion")
        .and_then(|rv| rv.parse().ok())
        .map(engenho_store::Revision);
    let result = store
        .propose(ResourceCommand::patch_cas(
            key.clone(),
            json!({ "metadata": { "annotations": { KEPT_UNDER: home } } }),
            read,
            Reason::Controller,
        ))
        .await
        .map_err(|e| e.to_string())?;
    if result.op == ResourceOp::Conflict {
        return Err("the CRD changed meanwhile".into());
    }
    store
        .get(key)
        .await
        .ok_or_else(|| "the CRD is gone".to_string())
}

/// `Ok(false)` when the name is taken at home.
async fn rehome(
    store: &StoreMesh,
    key: &ResourceKey,
    mut object: Value,
    home: &str,
) -> Result<bool, String> {
    let revision = text(&object, "/metadata/resourceVersion")
        .and_then(|rv| rv.parse().ok())
        .map(engenho_store::Revision)
        .ok_or("it has no revision")?;
    if let Some(object) = object.as_object_mut() {
        object
            .entry("apiVersion")
            .or_insert_with(|| api_version(&key.group, &key.version).into());
        object
            .entry("kind")
            .or_insert_with(|| key.kind.clone().into());
    }
    let to = ResourceKey {
        version: home.to_string(),
        ..key.clone()
    };
    if store.get(&to).await.is_some() {
        return Ok(false);
    }
    let mut free = object.clone();
    if let Some(metadata) = free.get_mut("metadata").and_then(Value::as_object_mut) {
        metadata.remove("finalizers");
        metadata.remove("deletionTimestamp");
    }
    let result = store
        .propose(ResourceCommand::Txn {
            compares: vec![
                TxnCompare::NotExists { key: to.clone() },
                TxnCompare::ModRevisionEq {
                    key: key.clone(),
                    revision,
                },
            ],
            success: vec![
                TxnOp::Put {
                    key: to.clone(),
                    value: object,
                },
                TxnOp::Put {
                    key: key.clone(),
                    value: free,
                },
                TxnOp::Delete {
                    key: key.clone(),
                    deletion_timestamp: None,
                },
            ],
            failure: Vec::new(),
            reason: Reason::Controller,
        })
        .await
        .map_err(|e| e.to_string())?;
    if result.op == ResourceOp::NoOp {
        return Err("it changed meanwhile".into());
    }
    Ok(true)
}

/// `group/version`, or the version alone for the core group.
#[must_use]
pub fn api_version(group: &str, version: &str) -> String {
    if group.is_empty() {
        version.to_string()
    } else {
        [group, "/", version].concat()
    }
}

/// Where CRDs are kept.
pub(crate) async fn stored_crds(store: &StoreMesh) -> Vec<(ResourceKey, Value)> {
    store
        .list(GROUP, "v1", "CustomResourceDefinition", None)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbound::MockServiceResolver;
    use async_trait::async_trait;
    use engenho_store::{InProcessRouter, default_config};
    use std::sync::Mutex;
    use std::time::Duration;

    fn crd(versions: Value) -> Value {
        json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": { "name": "widgets.example.com" },
            "spec": {
                "group": "example.com", "scope": "Namespaced",
                "names": { "plural": "widgets", "kind": "Widget" },
                "versions": versions,
            }
        })
    }

    fn two() -> Value {
        json!([
            { "name": "v1beta1", "served": true, "storage": false },
            { "name": "v1", "served": true, "storage": true }
        ])
    }

    fn widget(version: &str, name: &str) -> Value {
        json!({
            "apiVersion": api_version("example.com", version), "kind": "Widget",
            "metadata": {
                "name": name, "namespace": "default", "uid": name,
                "labels": { "was": "there" }, "finalizers": ["example.com/hold"]
            },
            "spec": { "size": 1 }
        })
    }

    /// Answers with what `answer` makes of the request.
    struct Hooked<F> {
        answer: F,
        seen: Mutex<Vec<Value>>,
    }

    #[async_trait]
    impl<F: Fn(&Value) -> Value + Send + Sync> WebhookCaller for Hooked<F> {
        async fn call(
            &self,
            _: &Destination,
            _: Option<&str>,
            _: u32,
            review: &Value,
        ) -> Result<Value, String> {
            self.seen.lock().unwrap().push(review.clone());
            Ok((self.answer)(&review["request"]))
        }
    }

    fn webhook() -> Strategy {
        Strategy::Webhook(Hook {
            url: Some("https://convert.example/".into()),
            ..Hook::default()
        })
    }

    async fn converted(
        answer: impl Fn(&Value) -> Value + Send + Sync + 'static,
        objects: Vec<Value>,
    ) -> (Result<Vec<Value>, ConversionError>, Vec<Value>) {
        let hook = Arc::new(Hooked {
            answer,
            seen: Mutex::default(),
        });
        let converter = Converter::new(hook.clone(), Arc::new(MockServiceResolver::new()));
        let done = converter
            .convert(&webhook(), "example.com/v1", objects)
            .await;
        let seen = hook.seen.lock().unwrap().clone();
        (done, seen)
    }

    fn honest(request: &Value) -> Value {
        let objects: Vec<Value> = request["objects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| {
                let mut o = o.clone();
                o["apiVersion"] = request["desiredAPIVersion"].clone();
                o["spec"] = json!({ "extent": o["spec"]["size"] });
                o["metadata"]["labels"] = json!({ "now": "here" });
                o["metadata"]["finalizers"] = json!([]);
                o
            })
            .collect();
        json!({ "response": {
            "uid": request["uid"], "result": { "status": "Success" }, "convertedObjects": objects
        } })
    }

    #[tokio::test]
    async fn only_what_is_in_another_version_is_sent_and_comes_back_in_its_place() {
        let (done, seen) = converted(
            honest,
            vec![
                widget("v1beta1", "a"),
                widget("v1", "b"),
                widget("v1beta1", "c"),
            ],
        )
        .await;
        let done = done.unwrap();
        let names: Vec<_> = done.iter().map(|o| o["metadata"]["name"].clone()).collect();
        assert_eq!(names, ["a", "b", "c"]);
        assert_eq!(done[0]["spec"], json!({ "extent": 1 }));
        assert_eq!(done[1]["spec"], json!({ "size": 1 }));
        assert_eq!(done[0]["metadata"]["labels"], json!({ "now": "here" }));
        assert_eq!(
            done[0]["metadata"]["finalizers"],
            json!(["example.com/hold"]),
            "a webhook moves labels and annotations and nothing else"
        );
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["request"]["objects"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn an_answer_that_is_not_the_same_objects_converted_is_refused() {
        type Spoil = fn(&mut Value);
        let spoils: [(Spoil, &str); 8] = [
            (|r| r["response"]["uid"] = json!("other"), "another request"),
            (
                |r| {
                    r["response"]["result"] =
                        json!({ "status": "Failed", "message": "no such field" })
                },
                "no such field",
            ),
            (|r| r["response"]["result"] = json!({}), "did not say why"),
            (
                |r| r["response"]["convertedObjects"] = json!([]),
                "as many objects",
            ),
            (
                |r| r["response"]["convertedObjects"][0]["apiVersion"] = json!("example.com/v2"),
                "did not convert to example.com/v1",
            ),
            (
                |r| r["response"]["convertedObjects"][0]["kind"] = json!("Gadget"),
                "changed the kind",
            ),
            (
                |r| r["response"]["convertedObjects"][0]["metadata"]["name"] = json!("z"),
                "changed metadata.name",
            ),
            (|r| *r = json!({}), "without a response"),
        ];
        for (spoil, says) in spoils {
            let (done, _) = converted(
                move |request| {
                    let mut answer = honest(request);
                    spoil(&mut answer);
                    answer
                },
                vec![widget("v1beta1", "a")],
            )
            .await;
            let refused = done.unwrap_err().to_string();
            assert!(refused.contains(says), "{says}: {refused}");
            assert!(refused.contains("example.com/v1beta1, Kind=Widget"));
        }
    }

    #[test]
    fn a_kind_is_one_set_once_its_crd_says_where_it_is_kept() {
        let mut crd = crd(two());
        assert_eq!(KindVersions::of(&crd), None);
        crd["metadata"]["annotations"] = json!({ KEPT_UNDER: "v1beta1" });
        let versions = KindVersions::of(&crd).unwrap();
        assert_eq!(
            (versions.kept_under.as_str(), versions.stored.as_str()),
            ("v1beta1", "v1")
        );
        assert_eq!(versions.strategy, Strategy::Relabel);
        crd["spec"]["versions"] = json!([{ "name": "v1", "served": true, "storage": true }]);
        assert!(
            KindVersions::of(&crd).is_some(),
            "a version that is gone may still be the address"
        );
        crd["metadata"]["annotations"] = json!({ KEPT_UNDER: "v1" });
        assert_eq!(KindVersions::of(&crd), None);
    }

    #[test]
    fn one_storage_version_or_none() {
        assert_eq!(storage_version(&crd(two())), Some("v1"));
        let marked =
            |a, b| crd(json!([{ "name": "a", "storage": a }, { "name": "b", "storage": b }]));
        assert_eq!(storage_version(&marked(true, true)), None);
        assert_eq!(storage_version(&marked(false, false)), None);
    }

    async fn store() -> StoreMesh {
        let store = StoreMesh::start(
            1,
            "in-process://1".into(),
            InProcessRouter::new(),
            default_config("versions-as-one").unwrap(),
        )
        .await
        .unwrap();
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(5)).await);
        store
    }

    async fn keep(store: &StoreMesh, version: &str, name: &str) {
        store
            .propose(ResourceCommand::put(
                ResourceKey::namespaced("example.com", version, "Widget", "default", name),
                widget(version, name),
                Reason::Operator,
            ))
            .await
            .unwrap();
    }

    async fn together(store: &StoreMesh, versions: Value) -> String {
        store
            .propose(ResourceCommand::put(
                ResourceKey::cluster_scoped(
                    GROUP,
                    "v1",
                    "CustomResourceDefinition",
                    "widgets.example.com",
                ),
                crd(versions),
                Reason::Operator,
            ))
            .await
            .unwrap();
        let mut crds = stored_crds(store).await;
        bring_together(store, &mut crds, &mut Told::new()).await;
        crds[0].1["metadata"]["annotations"][KEPT_UNDER]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }

    #[tokio::test]
    async fn a_kind_stays_where_its_objects_already_are() {
        let store = store().await;
        keep(&store, "v1beta1", "a").await;
        assert_eq!(together(&store, two()).await, "v1beta1");
        assert_eq!(
            store
                .list("example.com", "v1beta1", "Widget", None)
                .await
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn a_kind_with_one_version_is_left_alone() {
        let store = store().await;
        let one = json!([{ "name": "v1", "served": true, "storage": true }]);
        assert_eq!(together(&store, one).await, "");
    }

    #[tokio::test]
    async fn two_sets_become_one_and_nothing_is_lost() {
        let store = store().await;
        keep(&store, "v1beta1", "old").await;
        keep(&store, "v1beta1", "both").await;
        keep(&store, "v1", "both").await;
        assert_eq!(together(&store, two()).await, "v1");
        let names = |objects: Vec<(ResourceKey, Value)>| {
            objects
                .into_iter()
                .map(|(k, v)| (k.name, text(&v, "/apiVersion").unwrap().to_string()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names(store.list("example.com", "v1", "Widget", None).await),
            [
                ("both".to_string(), "example.com/v1".to_string()),
                ("old".to_string(), "example.com/v1beta1".to_string())
            ]
        );
        assert_eq!(
            names(store.list("example.com", "v1beta1", "Widget", None).await),
            [("both".to_string(), "example.com/v1beta1".to_string())],
            "the one whose name is taken is kept where it is"
        );
        let moved = store
            .get(&ResourceKey::namespaced(
                "example.com",
                "v1",
                "Widget",
                "default",
                "old",
            ))
            .await
            .unwrap();
        assert_eq!(moved["metadata"]["uid"], "old", "it is the same object");
        assert_eq!(moved["metadata"]["finalizers"], json!(["example.com/hold"]));
    }
}

//! Attaching: a disk is at one machine at a time, and follows its pod.
//!
//! A `VolumeAttachment` says which machine a volume is at. This controller
//! writes one for every machine a pod with the volume is bound to, has the
//! driver attach it, and takes it away once the machine has let the volume go.
//! A volume that one machine may hold is given to the next only after the
//! driver has taken it from the last.
//!
//! The machine says on the attachment that it mounts the volume ([`MOUNTED`]),
//! before it does, at the revision it read. So an attachment without the mark
//! is mounted nowhere, and may go at once.
//!
//! Where a driver brings its own attacher, engenho leaves the calls to that:
//! it makes them only for a driver on this machine that says it attaches.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{ResourceKey, StoreMesh};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::controller::{Controller, ReconcileOutcome, ReconcileReport};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::event_recorder::{EventSink, NullEventSink, Reason as EventReason, record_pod_event};
use crate::meta::ObjectMeta;
use crate::pvc_protection::is_shut_down;
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::status::resource_version_of;

pub const STORAGE: &str = "storage.k8s.io";
/// On an attachment: its machine mounts the volume, or is about to.
pub const MOUNTED: &str = "engenho.io/mounted";
/// Holds an attachment until the driver has taken the volume from the machine.
pub const ATTACHED_BY_ENGENHO: &str = "engenho.io/attached";
/// What the driver calls the machine and the volume, for the day the machine
/// or the volume is gone and the disk has still to be taken back.
const NODE_ID: &str = "csi.alpha.kubernetes.io/node-id";
const HANDLE: &str = "engenho.io/volume-handle";
/// A person says a machine is off and stays off.
const OUT_OF_SERVICE: &str = "node.kubernetes.io/out-of-service";

/// How long a machine that mounts a volume no pod needs may keep it.
pub const LET_GO_WITHIN: Duration = Duration::from_secs(360);

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttachRequest {
    pub driver: String,
    pub volume_handle: String,
    /// What the driver calls the machine.
    pub node_id: String,
    pub fs_type: Option<String>,
    pub read_only: bool,
    pub many_nodes: bool,
    pub volume_attributes: BTreeMap<String, String>,
}

/// The two calls that move a disk.
#[async_trait]
pub trait VolumeAttacher: Send + Sync {
    /// Whether a driver of this name is here and attaches.
    async fn attaches(&self, driver: &str) -> bool;

    /// What the driver hands on to the machine that will mount the volume.
    ///
    /// # Errors
    /// Why the driver refused.
    async fn attach(&self, req: &AttachRequest) -> Result<BTreeMap<String, String>, String>;

    /// # Errors
    /// Why the driver refused.
    async fn detach(&self, driver: &str, volume_handle: &str, node_id: &str) -> Result<(), String>;
}

/// The attachment of a volume to a machine: one for each pair, and both sides
/// can name it.
#[must_use]
pub fn attachment(driver: &str, volume_handle: &str, node: &str) -> ResourceKey {
    let of = [volume_handle, driver, node].concat();
    let name = ["csi-", blake3::hash(of.as_bytes()).to_hex().as_str()].concat();
    ResourceKey::cluster_scoped(STORAGE, "v1", "VolumeAttachment", name)
}

/// Whether volumes of a driver are attached before they are mounted, as its
/// `CSIDriver` says it.
#[must_use]
pub fn attach_required(csi_driver: Option<&Value>) -> bool {
    csi_driver.is_some_and(|driver| driver["spec"]["attachRequired"].as_bool() != Some(false))
}

#[must_use]
pub fn is_mounted(attachment: &Value) -> bool {
    attachment["metadata"]["annotations"][MOUNTED].is_string()
}

/// A volume that has to be at a machine, and a pod that says so.
struct Wanted<'a> {
    pv: &'a Value,
    pod: &'a ResourceKey,
    pod_uid: Option<&'a str>,
}

fn claim_of(pod: &str, volume: &Value) -> Option<String> {
    if let Some(claim) = volume["persistentVolumeClaim"]["claimName"].as_str() {
        return Some(claim.to_owned());
    }
    let name = volume["name"].as_str()?;
    (!volume["ephemeral"].is_null()).then(|| [pod, "-", name].concat())
}

fn needs_its_volumes(pod: &Value) -> bool {
    let ended = matches!(
        pod["status"]["phase"].as_str(),
        Some("Succeeded" | "Failed")
    );
    !ended && !is_shut_down(pod)
}

fn may_be_at_many(pv: &Value) -> bool {
    pv["spec"]["accessModes"].as_array().is_some_and(|modes| {
        modes
            .iter()
            .any(|mode| matches!(mode.as_str(), Some("ReadWriteMany" | "ReadOnlyMany")))
    })
}

pub struct AttachController {
    store: Arc<StoreMesh>,
    attacher: Arc<dyn VolumeAttacher>,
    events: Arc<dyn EventSink>,
    let_go_within: Duration,
    unneeded_since: Mutex<HashMap<String, Instant>>,
}

struct Seen {
    volumes: BTreeMap<String, Value>,
    drivers: BTreeMap<String, Value>,
    nodes: BTreeMap<String, Value>,
    csi_nodes: BTreeMap<String, Value>,
}

impl AttachController {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, attacher: Arc<dyn VolumeAttacher>) -> Self {
        Self {
            store,
            attacher,
            events: Arc::new(NullEventSink),
            let_go_within: LET_GO_WITHIN,
            unneeded_since: Mutex::default(),
        }
    }

    #[must_use]
    pub fn with_event_sink(mut self, events: Arc<dyn EventSink>) -> Self {
        self.events = events;
        self
    }

    #[must_use]
    pub const fn letting_go_within(mut self, within: Duration) -> Self {
        self.let_go_within = within;
        self
    }

    async fn edit(
        &self,
        key: &ResourceKey,
        was: &Value,
        patch: Value,
    ) -> Result<Effect, ControllerError> {
        let applied = self
            .store
            .propose(ResourceCommand::patch_cas(
                key.clone(),
                patch,
                resource_version_of(was),
                Reason::Controller,
            ))
            .await?;
        Ok(Effect::of(applied.op))
    }

    /// Write that `wanted` has to be at `node`, unless it is still elsewhere.
    async fn ask_for(
        &self,
        key: &ResourceKey,
        node: &str,
        wanted: &Wanted<'_>,
        there: &[(ResourceKey, Value)],
    ) -> Result<Effect, ControllerError> {
        let pv = &wanted.pv["metadata"]["name"];
        let elsewhere = there.iter().find(|(_, other)| {
            other["spec"]["source"]["persistentVolumeName"] == *pv
                && other["spec"]["nodeName"] != node
        });
        if let Some((_, other)) = elsewhere.filter(|_| !may_be_at_many(wanted.pv)) {
            let at = other["spec"]["nodeName"].as_str().unwrap_or_default();
            let volume = pv.as_str().unwrap_or_default();
            record_pod_event(
                self.events.as_ref(),
                wanted.pod.namespace.as_deref().unwrap_or_default(),
                &wanted.pod.name,
                wanted.pod_uid,
                EventReason::FailedAttachVolume,
                format!("Multi-Attach: volume {volume} is still at {at}, and one machine at a time holds it"),
                "attachdetach-controller",
                &engenho_types::time::now_rfc3339_utc(),
            )
            .await;
            return Ok(Effect::Unchanged);
        }
        let applied = self
            .store
            .propose(ResourceCommand::Put {
                key: key.clone(),
                value: json!({
                    "apiVersion": "storage.k8s.io/v1",
                    "kind": "VolumeAttachment",
                    "metadata": {
                        "name": key.name,
                        "annotations": { HANDLE: wanted.pv["spec"]["csi"]["volumeHandle"] },
                    },
                    "spec": {
                        "attacher": wanted.pv["spec"]["csi"]["driver"],
                        "nodeName": node,
                        "source": { "persistentVolumeName": pv },
                    },
                    "status": { "attached": false },
                }),
                expected: None,
                reason: Reason::Controller,
            })
            .await?;
        Ok(Effect::of(applied.op))
    }

    /// Have the driver attach what is asked for and not there yet.
    async fn attach(
        &self,
        key: &ResourceKey,
        asked: &Value,
        wanted: &Wanted<'_>,
        seen: &Seen,
    ) -> Result<Effect, ControllerError> {
        let csi = &wanted.pv["spec"]["csi"];
        let (Some(driver), Some(handle), Some(node)) = (
            csi["driver"].as_str(),
            csi["volumeHandle"].as_str(),
            asked["spec"]["nodeName"].as_str(),
        ) else {
            return Ok(Effect::Unchanged);
        };
        if asked["status"]["attached"] == true || !self.attacher.attaches(driver).await {
            return Ok(Effect::Unchanged);
        }
        let drivers = seen
            .csi_nodes
            .get(node)
            .and_then(|n| n["spec"]["drivers"].as_array());
        let Some(node_id) = drivers
            .into_iter()
            .flatten()
            .find(|d| d["name"] == driver)
            .and_then(|d| d["nodeID"].as_str())
        else {
            return Ok(Effect::Unchanged);
        };
        if !asked.has_finalizer(ATTACHED_BY_ENGENHO) {
            let mut finalizers = asked["metadata"]["finalizers"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            finalizers.push(ATTACHED_BY_ENGENHO.into());
            let holds = json!({ "metadata": {
                "finalizers": finalizers,
                "annotations": { NODE_ID: node_id },
            }});
            return self.edit(key, asked, holds).await;
        }
        let req = AttachRequest {
            driver: driver.to_owned(),
            volume_handle: handle.to_owned(),
            node_id: node_id.to_owned(),
            fs_type: csi["fsType"].as_str().map(ToOwned::to_owned),
            read_only: csi["readOnly"].as_bool().unwrap_or_default(),
            many_nodes: may_be_at_many(wanted.pv),
            volume_attributes: csi["volumeAttributes"]
                .as_object()
                .into_iter()
                .flatten()
                .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                .collect(),
        };
        let status = match self.attacher.attach(&req).await {
            Ok(said) => {
                json!({ "attached": true, "attachmentMetadata": said, "attachError": null })
            }
            Err(why) if asked["status"]["attachError"]["message"] == why.as_str() => {
                return Ok(Effect::Unchanged);
            }
            Err(why) => {
                tracing::warn!(volume = handle, node, error = %why, "the driver did not attach");
                json!({ "attached": false, "attachError": {
                    "message": why, "time": engenho_types::time::now_rfc3339_utc(),
                }})
            }
        };
        self.edit(key, asked, json!({ "status": status })).await
    }

    /// Whether the machine is done with a volume that no pod there needs.
    fn is_let_go(&self, key: &ResourceKey, held: &Value, seen: &Seen) -> bool {
        let mut since = self
            .unneeded_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let since = *since.entry(key.name.clone()).or_insert_with(Instant::now);
        let off = held["spec"]["nodeName"]
            .as_str()
            .and_then(|node| seen.nodes.get(node))
            .and_then(|node| node["spec"]["taints"].as_array())
            .is_some_and(|taints| taints.iter().any(|t| t["key"] == OUT_OF_SERVICE));
        !is_mounted(held) || off || since.elapsed() >= self.let_go_within
    }

    /// Take a volume from a machine: first the attachment is on its way out,
    /// so nobody mounts it, then the driver, then the attachment.
    async fn detach(
        &self,
        key: &ResourceKey,
        held: &Value,
        seen: &Seen,
    ) -> Result<Effect, ControllerError> {
        if !held.is_terminating() {
            if !self.is_let_go(key, held, seen) {
                return Ok(Effect::Unchanged);
            }
            let applied = self
                .store
                .propose(ResourceCommand::delete_at(
                    key.clone(),
                    resource_version_of(held),
                    Reason::Controller,
                    Some(engenho_types::time::now_rfc3339_utc()),
                ))
                .await?;
            return Ok(Effect::of(applied.op));
        }
        let driver = held["spec"]["attacher"].as_str().unwrap_or_default();
        if !held.has_finalizer(ATTACHED_BY_ENGENHO) || !self.attacher.attaches(driver).await {
            return Ok(Effect::Unchanged);
        }
        let noted = &held["metadata"]["annotations"];
        let (Some(handle), Some(node_id)) = (noted[HANDLE].as_str(), noted[NODE_ID].as_str())
        else {
            return Ok(Effect::Unchanged);
        };
        if let Err(why) = self.attacher.detach(driver, handle, node_id).await {
            if held["status"]["detachError"]["message"] == why.as_str() {
                return Ok(Effect::Unchanged);
            }
            tracing::warn!(volume = handle, error = %why, "the driver did not detach");
            let status = json!({ "status": { "detachError": {
                "message": why, "time": engenho_types::time::now_rfc3339_utc(),
            }}});
            return self.edit(key, held, status).await;
        }
        let others: Vec<&Value> = held["metadata"]["finalizers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|f| *f != ATTACHED_BY_ENGENHO)
            .collect();
        self.edit(key, held, json!({ "metadata": { "finalizers": others } }))
            .await
    }
}

fn by_name(listed: Vec<(ResourceKey, Value)>) -> BTreeMap<String, Value> {
    listed.into_iter().map(|(k, v)| (k.name, v)).collect()
}

impl DeclaresReads for AttachController {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("", "v1", "Pod"),
            gvk("", "v1", "Node"),
            gvk("", "v1", "PersistentVolumeClaim"),
            gvk("", "v1", "PersistentVolume"),
            gvk("storage.k8s.io", "v1", "CSIDriver"),
            gvk("storage.k8s.io", "v1", "CSINode"),
            gvk("storage.k8s.io", "v1", "VolumeAttachment"),
        ])
    }
}

#[async_trait]
impl Controller for AttachController {
    fn name(&self) -> &'static str {
        "volume-attach"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();
        let store = &self.store;
        let there = store
            .list("storage.k8s.io", "v1", "VolumeAttachment", None)
            .await;
        let drivers = by_name(store.list("storage.k8s.io", "v1", "CSIDriver", None).await);
        if there.is_empty() && !drivers.values().any(|d| attach_required(Some(d))) {
            return Ok(report.into());
        }
        let seen = Seen {
            drivers,
            volumes: by_name(store.list("", "v1", "PersistentVolume", None).await),
            nodes: by_name(store.list("", "v1", "Node", None).await),
            csi_nodes: by_name(store.list("storage.k8s.io", "v1", "CSINode", None).await),
        };
        let claims: HashMap<(String, String), Value> = store
            .list("", "v1", "PersistentVolumeClaim", None)
            .await
            .into_iter()
            .map(|(k, v)| ((k.namespace.unwrap_or_default(), k.name), v))
            .collect();
        // After the attachments: a pod that came since holds what it needs.
        let pods = store.list("", "v1", "Pod", None).await;

        let mut wanted: BTreeMap<ResourceKey, (String, Wanted<'_>)> = BTreeMap::new();
        for (pod, value) in pods.iter().filter(|(_, pod)| needs_its_volumes(pod)) {
            let Some(node) = value["spec"]["nodeName"].as_str().filter(|n| !n.is_empty()) else {
                continue;
            };
            let volumes = value["spec"]["volumes"].as_array().into_iter().flatten();
            for claim in volumes.filter_map(|volume| claim_of(&pod.name, volume)) {
                let namespace = pod.namespace.clone().unwrap_or_default();
                let Some(pv) = claims
                    .get(&(namespace, claim))
                    .and_then(|claim| claim["spec"]["volumeName"].as_str())
                    .and_then(|pv| seen.volumes.get(pv))
                else {
                    continue;
                };
                let csi = &pv["spec"]["csi"];
                let (Some(driver), Some(handle)) =
                    (csi["driver"].as_str(), csi["volumeHandle"].as_str())
                else {
                    continue;
                };
                if attach_required(seen.drivers.get(driver)) {
                    let pod_uid = value["metadata"]["uid"].as_str();
                    wanted
                        .entry(attachment(driver, handle, node))
                        .or_insert_with(|| (node.to_owned(), Wanted { pv, pod, pod_uid }));
                }
            }
        }

        let mut asked: BTreeSet<ResourceKey> = BTreeSet::new();
        for (key, held) in &there {
            report.objects_examined += 1;
            asked.insert(key.clone());
            let effect = match wanted.get(key).filter(|_| !held.is_terminating()) {
                Some((_, wanted)) => {
                    self.unneeded_since
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&key.name);
                    self.attach(key, held, wanted, &seen).await?
                }
                None => self.detach(key, held, &seen).await?,
            };
            report.record(effect);
        }
        self.unneeded_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|name, _| there.iter().any(|(key, _)| key.name == *name));
        let mut there = there;
        for (key, (node, volume)) in &wanted {
            if asked.contains(key) {
                continue;
            }
            report.objects_examined += 1;
            let effect = self.ask_for(key, node, volume, &there).await?;
            if matches!(effect, Effect::Written(_)) {
                // Two pods that want one volume at two machines: the first has it.
                there.push((
                    key.clone(),
                    json!({ "spec": {
                        "nodeName": node,
                        "source": { "persistentVolumeName": volume.pv["metadata"]["name"] },
                    }}),
                ));
            }
            report.record(effect);
        }
        Ok(report.into())
    }
}

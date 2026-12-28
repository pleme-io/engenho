//! API groups another server serves: what an `APIService` says, and whether
//! that server answers.
//!
//! The apiserver sends the group's requests there; this is the half that
//! reads the object and says on it whether they will arrive.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use engenho_store::StoreMesh;
use engenho_store::command::{Reason, ResourceCommand};
use engenho_types::generated_v1_34::RESOURCE_CATALOG;
use serde_json::{Value, json};

use crate::controller::ReconcileReport;
use crate::effect::Effect;
use crate::outbound::ServiceRef;
use crate::served_capability::AVAILABLE_CONDITION;

/// The groups engenho answers itself without storing anything in them.
const ANSWERED_HERE: [&str; 2] = ["authentication.k8s.io", "authorization.k8s.io"];

/// How long a server that answered is not asked again for.
const ASKED_AGAIN_AFTER: Duration = Duration::from_secs(10);

/// A version of a group that a Service of this cluster serves.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub struct Remote {
    pub group: String,
    pub version: String,
    pub service: ServiceRef,
    /// The authorities its certificate must come from: PEM, in base64.
    pub ca_bundle: Option<String>,
    /// `insecureSkipTLSVerify`: whatever certificate it shows is taken.
    pub any_certificate: bool,
}

impl Remote {
    /// The server an `APIService` names. `None` for one that names no
    /// Service, one whose name is not its `<version>.<group>`, and one for a
    /// version engenho serves itself: that would hand somebody else's server
    /// the cluster's own kinds.
    #[must_use]
    pub fn of(api_service: &Value) -> Option<Self> {
        let text = |at: &str| api_service.pointer(at).and_then(Value::as_str);
        let (group, version) = (text("/spec/group")?, text("/spec/version")?);
        if text("/metadata/name")? != name_of(group, version) || served_here(group, version) {
            return None;
        }
        Some(Self {
            group: group.to_string(),
            version: version.to_string(),
            service: ServiceRef::read(api_service.pointer("/spec/service")?)?,
            ca_bundle: text("/spec/caBundle").map(str::to_string),
            any_certificate: api_service
                .pointer("/spec/insecureSkipTLSVerify")
                .and_then(Value::as_bool)
                .unwrap_or_default(),
        })
    }
}

/// The name of the `APIService` for a version of a group.
#[must_use]
pub fn name_of(group: &str, version: &str) -> String {
    [version, ".", group].concat()
}

/// Whether `group/version` is engenho's own.
#[must_use]
pub fn served_here(group: &str, version: &str) -> bool {
    ANSWERED_HERE.contains(&group)
        || RESOURCE_CATALOG
            .iter()
            .any(|kind| kind.group == group && kind.version == version)
}

/// Asks a server for the resources of the version it serves.
#[async_trait]
pub trait AskRemote: Send + Sync {
    /// Its `APIResourceList`.
    ///
    /// # Errors
    /// Why there is none.
    async fn resources(&self, remote: &Remote) -> Result<Value, String>;
}

/// What an `APIService`'s `Available` condition says.
#[derive(Debug, PartialEq, Eq)]
struct Verdict {
    available: bool,
    reason: &'static str,
    message: String,
}

impl Verdict {
    fn is_on(&self, object: &Value) -> bool {
        let conditions = object
            .pointer("/status/conditions")
            .and_then(Value::as_array);
        let [only] = conditions.map(Vec::as_slice).unwrap_or_default() else {
            return false;
        };
        only["type"] == AVAILABLE_CONDITION
            && only["status"] == self.status()
            && only["reason"] == self.reason
    }

    fn status(&self) -> &'static str {
        if self.available { "True" } else { "False" }
    }

    fn put_on(&self, object: &Value, now: &str) -> Value {
        let since = object
            .pointer("/status/conditions")
            .and_then(Value::as_array)
            .and_then(|all| {
                all.iter()
                    .find(|c| c["type"] == AVAILABLE_CONDITION && c["status"] == self.status())
            })
            .and_then(|c| c["lastTransitionTime"].as_str())
            .unwrap_or(now);
        let mut object = object.clone();
        object["status"] = json!({ "conditions": [{
            "type": AVAILABLE_CONDITION,
            "status": self.status(),
            "reason": self.reason,
            "message": self.message,
            "lastTransitionTime": since,
        }] });
        object
    }
}

/// Which servers answered lately, so that a busy cluster's endpoint changes
/// do not each ask every one of them.
#[derive(Default)]
pub struct Answered(Mutex<BTreeMap<String, (Remote, Instant)>>);

impl Answered {
    fn lately(&self, name: &str, remote: &Remote) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .is_some_and(|(asked, at)| asked == remote && at.elapsed() < ASKED_AGAIN_AFTER)
    }

    fn note(&self, name: &str, remote: &Remote, answered: bool) {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if answered {
            all.insert(name.to_string(), (remote.clone(), Instant::now()));
        } else {
            all.remove(name);
        }
    }
}

async fn judge(api_service: &Value, ask: &dyn AskRemote, answered: &Answered) -> Verdict {
    let no = |reason, message: String| Verdict {
        available: false,
        reason,
        message,
    };
    let Some(remote) = Remote::of(api_service) else {
        if api_service
            .pointer("/spec/service")
            .is_none_or(Value::is_null)
        {
            return Verdict {
                available: true,
                reason: "Local",
                message: "Local APIServices are always available".into(),
            };
        }
        return no(
            "NotRouted",
            "no request goes to this Service: engenho serves this version of the group itself, \
             or the object is not named <version>.<group>"
                .into(),
        );
    };
    let name = name_of(&remote.group, &remote.version);
    let passed = || Verdict {
        available: true,
        reason: "Passed",
        message: "all checks passed".into(),
    };
    if answered.lately(&name, &remote) {
        return passed();
    }
    let said = ask.resources(&remote).await;
    answered.note(&name, &remote, said.is_ok());
    match said {
        Ok(_) => passed(),
        Err(why) => no("FailedDiscoveryCheck", why),
    }
}

/// Say on every `APIService` whether the group it names can be reached.
pub async fn say_which_are_reached(
    store: &StoreMesh,
    ask: &dyn AskRemote,
    answered: &Answered,
    report: &mut ReconcileReport,
) {
    let now = engenho_types::time::now_rfc3339_utc();
    let all = store
        .list("apiregistration.k8s.io", "v1", "APIService", None)
        .await;
    report.objects_examined += all.len();
    for (key, object) in all {
        let verdict = judge(&object, ask, answered).await;
        if verdict.is_on(&object) {
            report.objects_skipped += 1;
            continue;
        }
        if !verdict.available {
            tracing::warn!(
                api_service = %key.name,
                reason = verdict.reason,
                "a group served by another server cannot be reached: {}",
                verdict.message
            );
        }
        let said = store
            .propose(ResourceCommand::Put {
                value: verdict.put_on(&object, &now),
                expected: object
                    .pointer("/metadata/resourceVersion")
                    .and_then(Value::as_str)
                    .and_then(|v| v.parse().ok())
                    .map(engenho_store::Revision),
                key,
                reason: Reason::Controller,
            })
            .await;
        match said {
            Ok(applied) => report.record(Effect::of(applied.op)),
            Err(_) => report.objects_skipped += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api_service(group: &str, version: &str) -> Value {
        json!({
            "metadata": { "name": name_of(group, version) },
            "spec": {
                "group": group, "version": version, "caBundle": "Zm9v",
                "service": { "namespace": "kube-system", "name": "metrics" }
            }
        })
    }

    struct Says(Result<Value, String>);

    #[async_trait]
    impl AskRemote for Says {
        async fn resources(&self, _: &Remote) -> Result<Value, String> {
            self.0.clone()
        }
    }

    #[test]
    fn a_group_of_our_own_is_never_another_servers() {
        assert!(Remote::of(&api_service("metrics.example", "v1")).is_some());
        for (group, version) in [
            ("apps", "v1"),
            ("rbac.authorization.k8s.io", "v1"),
            ("authorization.k8s.io", "v1"),
            ("authentication.k8s.io", "v1beta1"),
        ] {
            assert_eq!(Remote::of(&api_service(group, version)), None, "{group}");
        }
    }

    #[test]
    fn an_object_named_for_another_group_names_no_server() {
        let mut named = api_service("metrics.example", "v1");
        named["metadata"]["name"] = json!("v1.other.example");
        assert_eq!(Remote::of(&named), None);
        named["metadata"]["name"] = json!("v1.metrics.example");
        named["spec"]["service"] = Value::Null;
        assert_eq!(Remote::of(&named), None);
    }

    #[tokio::test]
    async fn what_is_said_follows_the_server_and_is_said_once() {
        let object = api_service("metrics.example", "v1");
        let answered = Answered::default();
        let down = judge(&object, &Says(Err("no endpoint".into())), &answered).await;
        assert_eq!(
            (down.available, down.reason),
            (false, "FailedDiscoveryCheck")
        );
        let told = down.put_on(&object, "2026-01-01T00:00:00Z");
        assert!(down.is_on(&told));

        let up = judge(&told, &Says(Ok(Value::Null)), &answered).await;
        assert!(up.available && !up.is_on(&told));
        let told = up.put_on(&told, "2026-01-02T00:00:00Z");
        assert_eq!(
            told["status"]["conditions"][0]["lastTransitionTime"],
            "2026-01-02T00:00:00Z"
        );
        let later = up.put_on(&told, "2026-01-03T00:00:00Z");
        assert_eq!(later, told, "it has been so since the day it changed");
    }

    #[tokio::test]
    async fn a_server_that_answered_is_left_alone_until_it_is_named_anew() {
        let object = api_service("metrics.example", "v1");
        let answered = Answered::default();
        let gone = Says(Err("gone".into()));
        assert!(
            judge(&object, &Says(Ok(Value::Null)), &answered)
                .await
                .available
        );
        assert!(judge(&object, &gone, &answered).await.available);
        let mut moved = object;
        moved["spec"]["service"]["name"] = json!("other");
        assert!(!judge(&moved, &gone, &answered).await.available);
    }

    #[tokio::test]
    async fn an_object_that_names_no_service_is_local() {
        let mut object = api_service("apps", "v1");
        let gone = Says(Err("gone".into()));
        let answered = Answered::default();
        assert_eq!(judge(&object, &gone, &answered).await.reason, "NotRouted");
        object["spec"]["service"] = Value::Null;
        assert_eq!(judge(&object, &gone, &answered).await.reason, "Local");
    }
}

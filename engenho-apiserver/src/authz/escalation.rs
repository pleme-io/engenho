//! Nobody hands out rights it does not have.
//!
//! A role is written only by who holds every right in it, or the verb
//! `escalate` on it; a binding only by who holds every right of the role it
//! names, or the verb `bind` on that role. Without this, the right to write
//! roles is the right to everything.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use engenho_controllers::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half,
    Refusal,
};
use engenho_controllers::admission_webhook::Asks;
use engenho_types::auth::UserInfo;
use engenho_types::generated_v1_34::rbac_v1::{PolicyRule, RoleRef};
use serde::Deserialize;
use serde_json::Value;

use super::{Attributes, Authorizer, GROUP_MASTERS, RbacStoreEnv, non_resource_url_matches};

const GROUP: &str = "rbac.authorization.k8s.io";

fn everything() -> [PolicyRule; 2] {
    let all = || vec!["*".to_string()];
    [
        PolicyRule {
            verbs: all(),
            api_groups: all(),
            resources: all(),
            ..PolicyRule::default()
        },
        PolicyRule {
            verbs: all(),
            non_resource_urls: all(),
            ..PolicyRule::default()
        },
    ]
}

fn holds(held: &[String], wanted: &[String]) -> bool {
    held.iter().any(|h| h == "*") || wanted.iter().all(|w| held.contains(w))
}

fn holds_resource(held: &[String], wanted: &str) -> bool {
    held.iter().any(|h| {
        h == "*"
            || h == wanted
            || wanted
                .split_once('/')
                .is_some_and(|(_, part)| h.strip_prefix("*/") == Some(part))
    })
}

fn covers(held: &PolicyRule, one: &PolicyRule) -> bool {
    holds(&held.verbs, &one.verbs)
        && holds(&held.api_groups, &one.api_groups)
        && one
            .resources
            .iter()
            .all(|r| holds_resource(&held.resources, r))
        && one.non_resource_urls.iter().all(|url| {
            held.non_resource_urls
                .iter()
                .any(|pattern| non_resource_url_matches(pattern, url))
        })
        && (held.resource_names.is_empty()
            || (!one.resource_names.is_empty()
                && one
                    .resource_names
                    .iter()
                    .all(|n| held.resource_names.contains(n))))
}

/// The single rights a rule is made of.
fn apart(rule: &PolicyRule) -> Vec<PolicyRule> {
    let mut all = Vec::new();
    for verb in &rule.verbs {
        for url in &rule.non_resource_urls {
            all.push(PolicyRule {
                verbs: vec![verb.clone()],
                non_resource_urls: vec![url.clone()],
                ..PolicyRule::default()
            });
        }
        for group in &rule.api_groups {
            for resource in &rule.resources {
                let one = PolicyRule {
                    verbs: vec![verb.clone()],
                    api_groups: vec![group.clone()],
                    resources: vec![resource.clone()],
                    ..PolicyRule::default()
                };
                if rule.resource_names.is_empty() {
                    all.push(one);
                } else {
                    all.extend(rule.resource_names.iter().map(|name| PolicyRule {
                        resource_names: vec![name.clone()],
                        ..one.clone()
                    }));
                }
            }
        }
    }
    all
}

/// The rights of `wanted` that are in none of `held`.
#[must_use]
pub fn lacking(held: &[PolicyRule], wanted: &[PolicyRule]) -> Vec<PolicyRule> {
    wanted
        .iter()
        .flat_map(apart)
        .filter(|one| !held.iter().any(|h| covers(h, one)))
        .collect()
}

fn said(rule: &PolicyRule) -> String {
    let list = |name: &str, of: &[String]| {
        let quoted: Vec<String> = of.iter().map(|v| ["\"", v, "\""].concat()).collect();
        (!of.is_empty()).then(|| [name, ":[", &quoted.join(" "), "]"].concat())
    };
    let parts: Vec<String> = [
        list("APIGroups", &rule.api_groups),
        list("Resources", &rule.resources),
        list("ResourceNames", &rule.resource_names),
        list("NonResourceURLs", &rule.non_resource_urls),
        list("Verbs", &rule.verbs),
    ]
    .into_iter()
    .flatten()
    .collect();
    ["{", &parts.join(", "), "}"].concat()
}

fn field<T: Default + for<'a> Deserialize<'a>>(of: &Value, name: &str) -> Result<T, String> {
    match of.get(name) {
        None | Some(Value::Null) => Ok(T::default()),
        Some(v) => {
            serde_json::from_value(v.clone()).map_err(|e| [name, ": ", &e.to_string()].concat())
        }
    }
}

/// `object` without what the collection of its owner changes.
fn kept(object: &Value) -> Value {
    let mut object = object.clone();
    if let Some(meta) = object.get_mut("metadata").and_then(Value::as_object_mut) {
        for name in [
            "ownerReferences",
            "finalizers",
            "managedFields",
            "resourceVersion",
            "generation",
        ] {
            meta.remove(name);
        }
    }
    object
}

/// Asked of every write of a role or a binding, whoever makes it.
pub struct EscalationPlugin<E> {
    authorizer: Arc<dyn Authorizer>,
    roles: E,
    asks: Asks,
    logged: Mutex<BTreeSet<String>>,
}

impl<E: RbacStoreEnv> EscalationPlugin<E> {
    /// `authorizer` says what somebody may, `roles` what a role holds.
    #[must_use]
    pub fn new(authorizer: Arc<dyn Authorizer>, roles: E, asks: Asks) -> Self {
        Self {
            authorizer,
            roles,
            asks,
            logged: Mutex::default(),
        }
    }

    async fn may(
        &self,
        user: &UserInfo,
        verb: &str,
        plural: &str,
        name: &str,
        ns: Option<&str>,
    ) -> bool {
        let asked = Attributes {
            user: user.clone(),
            verb: verb.into(),
            group: GROUP.into(),
            version: "v1".into(),
            resource: plural.into(),
            subresource: None,
            namespace: ns.map(str::to_string),
            name: Some(name.to_string()),
            non_resource_url: None,
        };
        self.authorizer.authorize(&asked).await.is_allow()
    }

    async fn lacks(
        &self,
        user: &UserInfo,
        ns: Option<&str>,
        wanted: &[PolicyRule],
    ) -> Option<String> {
        let held = self.authorizer.rules_for(user, ns).await;
        let held: Vec<PolicyRule> = held
            .resource_rules
            .into_iter()
            .chain(held.non_resource_rules)
            .collect();
        let missing = lacking(&held, wanted);
        (!missing.is_empty()).then(|| {
            let rules: Vec<String> = missing.iter().map(said).collect();
            [
                "user \"",
                &user.username,
                "\" (groups=[",
                &user
                    .groups
                    .iter()
                    .map(|g| ["\"", g, "\""].concat())
                    .collect::<Vec<_>>()
                    .join(" "),
                "]) is attempting to grant RBAC permissions not currently held:\n",
                &rules.join("\n"),
            ]
            .concat()
        })
    }

    /// Why the write is refused, if it is.
    async fn broken(
        &self,
        request: &AdmissionRequest,
        written: &Value,
    ) -> Result<Option<String>, String> {
        let user = &request.user_info;
        let ns = request.key.namespace.as_deref();
        let role = match request.key.kind.as_str() {
            "Role" => Some("roles"),
            "ClusterRole" => Some("clusterroles"),
            _ => None,
        };
        if let Some(plural) = role {
            if self
                .may(user, "escalate", plural, &request.key.name, ns)
                .await
            {
                return Ok(None);
            }
            let joined = |of: &Value| of.get("aggregationRule").filter(|v| !v.is_null()).cloned();
            let before = request.current.as_ref().and_then(joined);
            if joined(written).is_some_and(|now| Some(now) != before)
                && self.lacks(user, ns, &everything()).await.is_some()
            {
                return Ok(Some(
                    "must have cluster-admin privileges to use the aggregationRule".into(),
                ));
            }
            return Ok(self
                .lacks(user, ns, &field::<Vec<PolicyRule>>(written, "rules")?)
                .await);
        }
        let to: RoleRef =
            serde_json::from_value(written.get("roleRef").cloned().unwrap_or_default())
                .map_err(|e| ["roleRef: ", &e.to_string()].concat())?;
        let (plural, within) = match to.kind.as_str() {
            "ClusterRole" => ("clusterroles", None),
            _ => ("roles", ns),
        };
        if self.may(user, "bind", plural, &to.name, ns).await {
            return Ok(None);
        }
        let rules = match within {
            Some(ns) => self.roles.get_role(ns, &to.name).await.map(|r| r.rules),
            None => self.roles.get_cluster_role(&to.name).await.map(|r| r.rules),
        };
        let Some(rules) = rules else {
            return Ok(Some(
                [plural, ".", GROUP, " \"", &to.name, "\" not found"].concat(),
            ));
        };
        Ok(self.lacks(user, ns, &rules).await)
    }
}

#[async_trait]
impl<E: RbacStoreEnv> AdmissionWebhook for EscalationPlugin<E> {
    fn name(&self) -> &'static str {
        "rbac-escalation"
    }

    fn half(&self) -> Half {
        Half::Judge
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let ours = request.key.group == GROUP
            && matches!(
                request.action,
                AdmissionAction::Put | AdmissionAction::Patch
            );
        let (true, Some(written)) = (ours && self.asks != Asks::Off, &request.value) else {
            return Ok(AdmissionDecision::Allow);
        };
        if request.user_info.groups.iter().any(|g| g == GROUP_MASTERS)
            || request
                .current
                .as_ref()
                .is_some_and(|current| kept(current) == kept(written))
        {
            return Ok(AdmissionDecision::Allow);
        }
        let why = match self.broken(request, written).await {
            Ok(None) => return Ok(AdmissionDecision::Allow),
            Ok(Some(why)) | Err(why) => why,
        };
        let plural = [request.key.kind.to_lowercase().as_str(), "s.", GROUP].concat();
        let why = [&plural, " \"", &request.key.name, "\" is forbidden: ", &why].concat();
        if self.asks == Asks::Audit {
            let once = [
                &request.user_info.username,
                " ",
                &plural,
                " ",
                &request.key.name,
            ]
            .concat();
            if self
                .logged
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(once)
            {
                tracing::warn!(would = %why, "under runtime.rbac_escalation: enforce");
            }
            return Ok(AdmissionDecision::Allow);
        }
        Ok(AdmissionDecision::Refused(Refusal::Forbidden, why))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(verbs: &[&str], groups: &[&str], resources: &[&str], names: &[&str]) -> PolicyRule {
        let own = |of: &[&str]| of.iter().map(ToString::to_string).collect::<Vec<_>>();
        PolicyRule {
            verbs: own(verbs),
            api_groups: own(groups),
            resources: own(resources),
            resource_names: own(names),
            ..PolicyRule::default()
        }
    }

    #[test]
    fn a_right_is_held_only_when_every_part_of_it_is() {
        let held = [
            rule(&["get", "list"], &[""], &["pods", "*/status"], &[]),
            rule(&["get"], &[""], &["secrets"], &["one"]),
        ];
        let lacks = |r: PolicyRule| !lacking(&held, &[r]).is_empty();
        assert!(!lacks(rule(&["get"], &[""], &["pods"], &[])));
        assert!(!lacks(rule(&["get"], &[""], &["pods"], &["web"])));
        assert!(!lacks(rule(&["get"], &[""], &["services/status"], &[])));
        assert!(!lacks(rule(&["get"], &[""], &["secrets"], &["one"])));
        assert!(lacks(rule(&["get"], &[""], &["secrets"], &[])));
        assert!(lacks(rule(&["get"], &[""], &["secrets"], &["one", "two"])));
        assert!(lacks(rule(&["delete"], &[""], &["pods"], &[])));
        assert!(lacks(rule(&["get"], &["apps"], &["pods"], &[])));
        assert!(lacks(rule(&["*"], &[""], &["pods"], &[])));
        assert!(lacks(rule(&["get"], &[""], &["pods/log"], &[])));
        assert!(lacking(&everything(), &[rule(&["*"], &["*"], &["*"], &[])]).is_empty());
    }

    #[test]
    fn rights_over_two_rules_add_up() {
        let held = [
            rule(&["get"], &[""], &["pods"], &[]),
            rule(&["list"], &[""], &["pods"], &[]),
        ];
        assert!(lacking(&held, &[rule(&["get", "list"], &[""], &["pods"], &[])]).is_empty());
    }
}

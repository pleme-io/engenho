//! What the stored schemas and levels say, and whose request it is.

use std::hash::{DefaultHasher, Hash as _, Hasher as _};

use engenho_store::resource::ResourceKey;
use engenho_types::auth::UserInfo;
use serde_json::Value;

use super::given;
use crate::authz::non_resource_url_matches;
use crate::coords::{RequestInfo, RequestTarget};

/// One level, as its `PriorityLevelConfiguration` says it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Level {
    pub name: String,
    pub uid: String,
    pub exempt: bool,
    pub shares: u32,
    /// How much of its seats others may use, in hundredths.
    pub lendable: u32,
    /// How much more than its seats it may use, in hundredths; `None` for all
    /// there is.
    pub borrows: Option<u32>,
    pub full: Full,
}

/// What becomes of a request its level has no seat for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Full {
    Refuse,
    Wait {
        lines: usize,
        hand: usize,
        each: usize,
    },
}

/// One `FlowSchema` whose level exists.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Schema {
    pub name: String,
    pub uid: String,
    level: usize,
    precedence: i64,
    by: By,
    rules: Value,
}

/// What tells one flow of a schema from another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum By {
    User,
    Namespace,
    Nothing,
}

#[derive(Debug, PartialEq)]
pub(super) struct Plan {
    pub levels: Vec<Level>,
    /// In the order they are tried.
    schemas: Vec<Schema>,
}

/// Where one request belongs.
pub(super) struct Turn<'a> {
    pub schema: &'a Schema,
    pub level: &'a Level,
    pub flow: u64,
}

fn text<'a>(of: &'a Value, at: &str) -> &'a str {
    of.pointer(at).and_then(Value::as_str).unwrap_or_default()
}

fn number(of: &Value, at: &str) -> Option<u32> {
    u32::try_from(of.pointer(at)?.as_u64()?).ok()
}

fn each<'a>(of: &'a Value, at: &str) -> impl Iterator<Item = &'a Value> {
    of.pointer(at)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

/// Whether the list at `at` names `one`, or everything.
fn names(of: &Value, at: &str, one: &str) -> bool {
    each(of, at)
        .filter_map(Value::as_str)
        .any(|named| named == "*" || named == one)
}

fn level(object: &Value) -> Level {
    let exempt = text(object, "/spec/type") == "Exempt";
    let limited = object.pointer("/spec/limited").unwrap_or(&Value::Null);
    let lines = |at: &str, otherwise: usize| {
        number(limited, &["/limitResponse/queuing/", at].concat())
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(otherwise)
            .max(1)
    };
    Level {
        name: text(object, "/metadata/name").to_string(),
        uid: text(object, "/metadata/uid").to_string(),
        exempt,
        shares: number(limited, "/nominalConcurrencyShares").unwrap_or(30),
        lendable: number(limited, "/lendablePercent").unwrap_or(0),
        borrows: number(limited, "/borrowingLimitPercent"),
        full: if text(limited, "/limitResponse/type") == "Queue" {
            Full::Wait {
                lines: lines("queues", 64),
                hand: lines("handSize", 8),
                each: lines("queueLengthLimit", 50),
            }
        } else {
            Full::Refuse
        },
    }
}

fn is_about(rule: &Value, info: &RequestInfo, user: &UserInfo) -> bool {
    let who = each(rule, "/subjects").any(|subject| match text(subject, "/kind") {
        "User" => {
            matches!(text(subject, "/user/name"), name if name == "*" || name == user.username)
        }
        "Group" => {
            let name = text(subject, "/group/name");
            name == "*" || user.groups.iter().any(|group| group == name)
        }
        "ServiceAccount" => {
            let name = text(subject, "/serviceAccount/name");
            let of = [
                "system:serviceaccount:",
                text(subject, "/serviceAccount/namespace"),
                ":",
            ]
            .concat();
            user.username
                .strip_prefix(&of)
                .is_some_and(|account| name == "*" || name == account)
        }
        _ => false,
    });
    who && match info.target() {
        RequestTarget::Resource(at) => {
            let resource = match &at.subresource {
                Some(part) => [&at.plural, "/", part].concat(),
                None => at.plural.clone(),
            };
            each(rule, "/resourceRules").any(|rule| {
                names(rule, "/verbs", info.verb())
                    && names(rule, "/apiGroups", at.group_key())
                    && names(rule, "/resources", &resource)
                    && match &at.namespace {
                        Some(namespace) => names(rule, "/namespaces", namespace),
                        None => rule.get("clusterScope") == Some(&Value::Bool(true)),
                    }
            })
        }
        RequestTarget::NonResource(path) => each(rule, "/nonResourceRules").any(|rule| {
            names(rule, "/verbs", info.verb())
                && each(rule, "/nonResourceURLs")
                    .filter_map(Value::as_str)
                    .any(|url| non_resource_url_matches(url, path))
        }),
    }
}

impl Plan {
    /// The two that must exist are always there: a request always belongs
    /// somewhere.
    pub(super) fn read(schemas: &[(ResourceKey, Value)], levels: &[(ResourceKey, Value)]) -> Self {
        let with_mandatory = |stored: &[(ResourceKey, Value)], given: Vec<Value>| {
            let mut all: Vec<Value> = stored.iter().map(|(_, object)| object.clone()).collect();
            for one in given {
                let name = text(&one, "/metadata/name");
                if !all.iter().any(|has| text(has, "/metadata/name") == name) {
                    all.push(one);
                }
            }
            all
        };
        let levels: Vec<Level> = with_mandatory(levels, given::mandatory_levels())
            .iter()
            .map(level)
            .collect();
        let mut schemas: Vec<Schema> = with_mandatory(schemas, given::mandatory_schemas())
            .iter()
            .filter_map(|object| {
                let wants = text(object, "/spec/priorityLevelConfiguration/name");
                Some(Schema {
                    name: text(object, "/metadata/name").to_string(),
                    uid: text(object, "/metadata/uid").to_string(),
                    level: levels.iter().position(|level| level.name == wants)?,
                    precedence: object
                        .pointer("/spec/matchingPrecedence")
                        .and_then(Value::as_i64)
                        .unwrap_or(1000),
                    by: match text(object, "/spec/distinguisherMethod/type") {
                        "ByUser" => By::User,
                        "ByNamespace" => By::Namespace,
                        _ => By::Nothing,
                    },
                    rules: object.pointer("/spec/rules").cloned().unwrap_or_default(),
                })
            })
            .collect();
        schemas.sort_by(|a, b| (a.precedence, &a.name).cmp(&(b.precedence, &b.name)));
        Self { levels, schemas }
    }

    pub(super) fn turn<'a>(&'a self, info: &RequestInfo, user: &UserInfo) -> Turn<'a> {
        let schema = self
            .schemas
            .iter()
            .find(|schema| each(&schema.rules, "").any(|rule| is_about(rule, info, user)))
            .or_else(|| self.schemas.iter().find(|s| s.name == given::CATCH_ALL))
            .unwrap_or(&self.schemas[0]);
        let mut flow = DefaultHasher::new();
        schema.name.hash(&mut flow);
        match schema.by {
            By::User => user.username.hash(&mut flow),
            By::Namespace => {
                if let RequestTarget::Resource(at) = info.target() {
                    at.namespace.hash(&mut flow);
                }
            }
            By::Nothing => {}
        }
        Turn {
            schema,
            level: &self.levels[schema.level],
            flow: flow.finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(objects: Vec<Value>) -> Vec<(ResourceKey, Value)> {
        let key = ResourceKey::cluster_scoped("", "", "", String::new());
        objects.into_iter().map(|o| (key.clone(), o)).collect()
    }

    fn user(name: &str, groups: &[&str]) -> UserInfo {
        UserInfo {
            username: name.into(),
            groups: groups.iter().map(ToString::to_string).collect(),
            ..UserInfo::default()
        }
    }

    #[test]
    fn a_request_belongs_where_upstream_puts_it() {
        let plan = Plan::read(&stored(given::schemas()), &stored(given::levels()));
        let known = "system:authenticated";
        let leases = "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/n";
        for (name, groups, method, path, schema, level) in [
            (
                "admin",
                &["system:masters", known][..],
                "GET",
                "/api/v1/pods",
                "exempt",
                "exempt",
            ),
            ("a", &[known], "GET", "/healthz", "probes", "exempt"),
            (
                "system:node:n",
                &["system:nodes", known],
                "PUT",
                leases,
                "system-node-high",
                "node-high",
            ),
            (
                "system:node:n",
                &["system:nodes", known],
                "GET",
                "/api/v1/pods",
                "system-nodes",
                "system",
            ),
            (
                "system:serviceaccount:kube-system:dns",
                &["system:serviceaccounts", known],
                "GET",
                "/api/v1/services",
                "kube-system-service-accounts",
                "workload-high",
            ),
            (
                "system:serviceaccount:shop:web",
                &["system:serviceaccounts", known],
                "GET",
                "/api/v1/services",
                "service-accounts",
                "workload-low",
            ),
            (
                "system:serviceaccount:shop:web",
                &["system:serviceaccounts", known],
                "PUT",
                "/apis/coordination.k8s.io/v1/namespaces/shop/leases/web",
                "workload-leader-election",
                "leader-election",
            ),
            (
                "somebody",
                &[known],
                "GET",
                "/api/v1/namespaces/shop/pods",
                "global-default",
                "global-default",
            ),
            (
                "stray",
                &[],
                "GET",
                "/api/v1/pods",
                "catch-all",
                "catch-all",
            ),
        ] {
            let info = RequestInfo::from_method_path(method, path, false);
            let turn = plan.turn(&info, &user(name, groups));
            assert_eq!(
                (turn.schema.name.as_str(), turn.level.name.as_str()),
                (schema, level),
                "{name} {path}"
            );
        }
    }

    #[test]
    fn with_nothing_stored_a_request_still_belongs_somewhere() {
        let plan = Plan::read(&[], &[]);
        let info = RequestInfo::from_method_path("GET", "/api/v1/pods", false);
        let one = plan.turn(&info, &user("a", &["system:authenticated"]));
        let other = plan.turn(&info, &user("b", &["system:authenticated"]));
        assert_eq!(one.level.name, "catch-all");
        assert_eq!(one.level.full, Full::Refuse);
        assert_ne!(one.flow, other.flow);
    }
}

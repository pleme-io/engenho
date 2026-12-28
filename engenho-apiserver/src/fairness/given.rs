//! The schemas and levels a cluster starts with: upstream's, which are what
//! programs and people expect to find.

use serde_json::{Value, json};

#[allow(missing_docs)]
pub const GROUP: &str = "flowcontrol.apiserver.k8s.io";
#[allow(missing_docs)]
pub const FLOW_SCHEMA: &str = "FlowSchema";
#[allow(missing_docs)]
pub const PRIORITY_LEVEL: &str = "PriorityLevelConfiguration";

/// The schema and the level of whatever nothing else is about.
pub(super) const CATCH_ALL: &str = "catch-all";

const API_VERSION: &str = "flowcontrol.apiserver.k8s.io/v1";

fn exempt_level() -> Value {
    json!({
        "apiVersion": API_VERSION, "kind": PRIORITY_LEVEL,
        "metadata": { "name": "exempt" },
        "spec": {
            "type": "Exempt",
            "exempt": { "nominalConcurrencyShares": 0, "lendablePercent": 0 }
        }
    })
}

fn limited(name: &str, shares: u32, lendable: u32, response: Value) -> Value {
    json!({
        "apiVersion": API_VERSION, "kind": PRIORITY_LEVEL,
        "metadata": { "name": name },
        "spec": {
            "type": "Limited",
            "limited": {
                "nominalConcurrencyShares": shares,
                "lendablePercent": lendable,
                "limitResponse": response
            }
        }
    })
}

fn queued(name: &str, shares: u32, lendable: u32, queues: u32, hand: u32) -> Value {
    limited(
        name,
        shares,
        lendable,
        json!({
            "type": "Queue",
            "queuing": { "queues": queues, "handSize": hand, "queueLengthLimit": 50 }
        }),
    )
}

/// The levels without which no request would belong anywhere.
#[must_use]
pub fn mandatory_levels() -> Vec<Value> {
    vec![
        exempt_level(),
        limited(CATCH_ALL, 5, 0, json!({ "type": "Reject" })),
    ]
}

#[allow(missing_docs)]
#[must_use]
pub fn levels() -> Vec<Value> {
    let mut all = mandatory_levels();
    all.extend([
        queued("system", 30, 33, 64, 6),
        queued("node-high", 40, 25, 64, 6),
        queued("leader-election", 10, 0, 16, 4),
        queued("workload-high", 40, 50, 128, 6),
        queued("workload-low", 100, 90, 128, 6),
        queued("global-default", 20, 50, 128, 6),
    ]);
    all
}

fn schema(name: &str, level: &str, precedence: u32, by: Option<&str>, rules: Value) -> Value {
    let mut object = json!({
        "apiVersion": API_VERSION, "kind": FLOW_SCHEMA,
        "metadata": { "name": name },
        "spec": {
            "priorityLevelConfiguration": { "name": level },
            "matchingPrecedence": precedence,
            "rules": rules
        }
    });
    if let Some(by) = by {
        object["spec"]["distinguisherMethod"] = json!({ "type": by });
    }
    object
}

fn group(name: &str) -> Value {
    json!({ "kind": "Group", "group": { "name": name } })
}

fn user(name: &str) -> Value {
    json!({ "kind": "User", "user": { "name": name } })
}

fn account(namespace: &str, name: &str) -> Value {
    json!({
        "kind": "ServiceAccount",
        "serviceAccount": { "namespace": namespace, "name": name }
    })
}

fn everything(subjects: Value) -> Value {
    json!([{
        "subjects": subjects,
        "resourceRules": [{
            "verbs": ["*"], "apiGroups": ["*"], "resources": ["*"],
            "namespaces": ["*"], "clusterScope": true
        }],
        "nonResourceRules": [{ "verbs": ["*"], "nonResourceURLs": ["*"] }]
    }])
}

fn some(subjects: Value, rules: Value) -> Value {
    json!([{ "subjects": subjects, "resourceRules": rules }])
}

/// The schemas that go with [`mandatory_levels`].
#[must_use]
pub fn mandatory_schemas() -> Vec<Value> {
    vec![
        schema(
            "exempt",
            "exempt",
            1,
            None,
            everything(json!([group("system:masters")])),
        ),
        schema(
            CATCH_ALL,
            CATCH_ALL,
            10_000,
            Some("ByUser"),
            everything(json!([
                group("system:unauthenticated"),
                group("system:authenticated")
            ])),
        ),
    ]
}

#[allow(missing_docs)]
#[must_use]
pub fn schemas() -> Vec<Value> {
    let anybody = json!([
        group("system:unauthenticated"),
        group("system:authenticated")
    ]);
    let take_a_lease = json!([{
        "verbs": ["get", "create", "update"],
        "apiGroups": ["coordination.k8s.io"], "resources": ["leases"],
        "namespaces": ["*"]
    }]);
    let mut all = mandatory_schemas();
    all.extend([
        schema(
            "probes",
            "exempt",
            2,
            None,
            json!([{
                "subjects": anybody,
                "nonResourceRules": [{
                    "verbs": ["get"], "nonResourceURLs": ["/healthz", "/readyz", "/livez"]
                }]
            }]),
        ),
        schema(
            "system-leader-election",
            "leader-election",
            100,
            Some("ByUser"),
            some(
                json!([
                    user("system:kube-controller-manager"),
                    user("system:kube-scheduler"),
                    account("kube-system", "*")
                ]),
                take_a_lease.clone(),
            ),
        ),
        schema(
            "endpoint-controller",
            "workload-high",
            150,
            Some("ByUser"),
            some(
                json!([
                    user("system:kube-controller-manager"),
                    account("kube-system", "endpoint-controller"),
                    account("kube-system", "endpointslicemirroring-controller")
                ]),
                json!([{
                    "verbs": ["get", "create", "update"],
                    "apiGroups": [""], "resources": ["endpoints"], "namespaces": ["*"]
                }]),
            ),
        ),
        schema(
            "workload-leader-election",
            "leader-election",
            200,
            Some("ByUser"),
            some(json!([group("system:serviceaccounts")]), take_a_lease),
        ),
        schema(
            "system-node-high",
            "node-high",
            400,
            Some("ByUser"),
            some(
                json!([group("system:nodes")]),
                json!([
                    {
                        "verbs": ["*"], "apiGroups": [""],
                        "resources": ["nodes", "nodes/status"],
                        "namespaces": ["*"], "clusterScope": true
                    },
                    {
                        "verbs": ["*"], "apiGroups": ["coordination.k8s.io"],
                        "resources": ["leases"], "namespaces": ["*"]
                    }
                ]),
            ),
        ),
        schema(
            "system-nodes",
            "system",
            500,
            Some("ByUser"),
            everything(json!([group("system:nodes")])),
        ),
        schema(
            "kube-controller-manager",
            "workload-high",
            800,
            Some("ByNamespace"),
            everything(json!([user("system:kube-controller-manager")])),
        ),
        schema(
            "kube-scheduler",
            "workload-high",
            800,
            Some("ByNamespace"),
            everything(json!([user("system:kube-scheduler")])),
        ),
        schema(
            "kube-system-service-accounts",
            "workload-high",
            900,
            Some("ByNamespace"),
            everything(json!([account("kube-system", "*")])),
        ),
        schema(
            "service-accounts",
            "workload-low",
            9000,
            Some("ByUser"),
            everything(json!([group("system:serviceaccounts")])),
        ),
        schema(
            "global-default",
            "global-default",
            9900,
            Some("ByUser"),
            everything(anybody),
        ),
    ]);
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_schema_names_a_level_that_is_given() {
        let levels: Vec<Value> = levels()
            .iter()
            .map(|level| level["metadata"]["name"].clone())
            .collect();
        assert_eq!(levels.len(), 8);
        for schema in schemas() {
            let wants = &schema["spec"]["priorityLevelConfiguration"]["name"];
            assert!(levels.contains(wants), "{schema}");
        }
        assert_eq!(schemas().len(), 13);
    }
}

//! `ValidatingAdmissionPolicy`: what is refused, written as expressions and
//! judged here, with nothing called.
//!
//! A policy says which requests it is about and what must be true of them; a
//! `ValidatingAdmissionPolicyBinding` puts it in force, over all of them or a
//! part, with a parameter object or none. A policy nobody bound judges
//! nothing.
//!
//! An expression that fails, a parameter that is not there and a condition
//! with no answer refuse the request, unless the policy says
//! `failurePolicy: Ignore`.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;

use crate::admission::{
    AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half, Refusal,
};
use crate::admission_webhook::{
    Asks, MutatingWebhookPlugin, Occasion, Reach, RuleWithOperations, build_admission_review,
    exempt, first, parse_rules,
};
use crate::expression::{Condition, ExpressionError, Scope, Seen};
use crate::label_selector::{LabelSelector, labels_of};
use crate::warned;

/// `matchConstraints` of a policy, `matchResources` of a binding.
#[derive(Clone, Debug)]
struct Constraints {
    rules: Option<Vec<RuleWithOperations>>,
    excluded: Vec<RuleWithOperations>,
    exact: bool,
    namespaces: Option<LabelSelector>,
    objects: Option<LabelSelector>,
}

impl Constraints {
    fn read(of: &Value) -> Self {
        Self {
            rules: Some(parse_rules(of, "resourceRules")).filter(|rules| !rules.is_empty()),
            excluded: parse_rules(of, "excludeResourceRules"),
            exact: text(of, "matchPolicy") == Some("Exact"),
            namespaces: of.get("namespaceSelector").map(LabelSelector::read),
            objects: of.get("objectSelector").map(LabelSelector::read),
        }
    }

    fn reach(&self) -> Reach<'_> {
        Reach {
            rules: self.rules.as_deref(),
            excluded: &self.excluded,
            exact: self.exact,
            namespaces: self.namespaces.as_ref(),
            objects: self.objects.as_ref(),
        }
    }
}

fn text<'a>(of: &'a Value, field: &str) -> Option<&'a str> {
    of.get(field).and_then(Value::as_str)
}

fn rows<'a>(of: &'a Value, field: &str) -> impl Iterator<Item = &'a Value> {
    of.get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

#[derive(Clone, Debug)]
struct Validation {
    expression: String,
    message: Option<String>,
    message_expression: Option<String>,
    refusal: Refusal,
}

#[derive(Clone, Debug)]
struct Policy {
    name: String,
    about: Constraints,
    /// `apiVersion` and `kind` of its parameter objects.
    params: Option<(String, String)>,
    conditions: Vec<Condition>,
    variables: Vec<Condition>,
    validations: Vec<Validation>,
    /// `failurePolicy` is not `Ignore`.
    strict: bool,
}

impl Policy {
    fn read(policy: &Value) -> Option<Self> {
        let spec = policy.get("spec")?;
        let owned = |of: &Value, field: &str| text(of, field).map(str::to_string);
        Some(Self {
            name: named(policy)?,
            about: Constraints::read(spec.get("matchConstraints")?),
            params: spec
                .get("paramKind")
                .and_then(|kind| Some((owned(kind, "apiVersion")?, owned(kind, "kind")?))),
            conditions: Condition::listed(spec, "matchConditions"),
            variables: Condition::listed(spec, "variables"),
            validations: rows(spec, "validations")
                .map(|one| Validation {
                    expression: owned(one, "expression").unwrap_or_default(),
                    message: owned(one, "message"),
                    message_expression: owned(one, "messageExpression"),
                    refusal: match text(one, "reason") {
                        Some("Unauthorized") => Refusal::Unauthorized,
                        Some("Forbidden") => Refusal::Forbidden,
                        Some("RequestEntityTooLarge") => Refusal::TooLarge,
                        _ => Refusal::Invalid,
                    },
                })
                .collect(),
            strict: text(spec, "failurePolicy") != Some("Ignore"),
        })
    }
}

fn named(object: &Value) -> Option<String> {
    Some(object.pointer("/metadata/name")?.as_str()?.to_string())
}

#[derive(Clone, Debug)]
struct Binding {
    name: String,
    policy: String,
    about: Option<Constraints>,
    params: Option<Value>,
    denies: bool,
    warns: bool,
    audits: bool,
}

impl Binding {
    fn read(binding: &Value) -> Option<Self> {
        let spec = binding.get("spec")?;
        let does = |action: &str| rows(spec, "validationActions").any(|a| a == action);
        Some(Self {
            name: named(binding)?,
            policy: text(spec, "policyName")?.to_string(),
            about: spec.get("matchResources").map(Constraints::read),
            params: spec.get("paramRef").cloned(),
            denies: does("Deny"),
            warns: does("Warn"),
            audits: does("Audit"),
        })
    }
}

/// Why a policy does not hold.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Broken {
    refusal: Refusal,
    said: String,
}

impl Broken {
    fn unanswered(said: String) -> Self {
        Self {
            refusal: Refusal::Invalid,
            said,
        }
    }
}

/// What the expressions of one policy are shown.
struct Shown<'a> {
    object: &'a Value,
    old: &'a Value,
    request: &'a Value,
    namespace: &'a Value,
}

/// What is broken of `policy`, with one parameter object or none.
fn judge(policy: &Policy, shown: &Shown<'_>, param: Option<&Value>) -> Vec<Broken> {
    match weigh(policy, shown, param) {
        Ok(broken) => broken,
        Err(_) if !policy.strict => Vec::new(),
        Err(why) => vec![Broken::unanswered(why.to_string())],
    }
}

fn weigh(
    policy: &Policy,
    shown: &Shown<'_>,
    param: Option<&Value>,
) -> Result<Vec<Broken>, ExpressionError> {
    let mut scope = Scope::of(&[
        ("object", shown.object),
        ("oldObject", shown.old),
        ("request", shown.request),
        ("namespaceObject", shown.namespace),
        ("params", param.unwrap_or(&Value::Null)),
    ])?;
    if !Condition::all_hold(&policy.conditions, &scope)? {
        return Ok(Vec::new());
    }
    let mut variables: Vec<(String, Seen)> = Vec::new();
    let mut failed: Vec<(String, String)> = Vec::new();
    scope.name("variables", Seen::fields(&variables));
    for variable in &policy.variables {
        match scope.value(&variable.expression) {
            Ok(value) => {
                variables.push((variable.name.clone(), value));
                scope.name("variables", Seen::fields(&variables));
            }
            Err(e) => failed.push((["variables.", &variable.name].concat(), e.to_string())),
        }
    }
    let mut broken = Vec::new();
    for one in &policy.validations {
        match scope.holds(&one.expression) {
            Ok(true) => {}
            Ok(false) => broken.push(Broken {
                refusal: one.refusal,
                said: one
                    .message_expression
                    .as_ref()
                    .and_then(|said| scope.text(said).ok())
                    .map(|said| said.trim().to_string())
                    .filter(|said| !said.is_empty() && !said.contains('\n'))
                    .or_else(|| one.message.clone().filter(|m| !m.is_empty()))
                    .unwrap_or_else(|| ["failed expression: ", one.expression.trim()].concat()),
            }),
            Err(_) if !policy.strict => {}
            Err(e) => {
                let e = e.to_string();
                let why = failed
                    .iter()
                    .find(|(name, _)| one.expression.contains(name.as_str()))
                    .map_or(e.as_str(), |(_, why)| why);
                broken.push(Broken::unanswered(
                    [
                        "expression '",
                        &one.expression,
                        "' resulted in error: ",
                        why,
                    ]
                    .concat(),
                ));
            }
        }
    }
    Ok(broken)
}

/// Holds what is written to the policies in force. It goes last in its chain,
/// after whatever may still change the object.
pub struct PolicyPlugin {
    ground: Arc<MutatingWebhookPlugin>,
    asks: Asks,
    said: Mutex<BTreeSet<String>>,
}

impl PolicyPlugin {
    /// `ground` knows the kinds, the namespaces and what is stored.
    #[must_use]
    pub fn new(ground: Arc<MutatingWebhookPlugin>, asks: Asks) -> Self {
        Self {
            ground,
            asks,
            said: Mutex::default(),
        }
    }

    /// The parameter objects of a binding. `None` is a policy judged without
    /// one.
    async fn params(
        &self,
        policy: &Policy,
        binding: &Binding,
        request: &AdmissionRequest,
    ) -> Result<Vec<Option<Value>>, String> {
        let (Some((api_version, kind)), Some(by)) = (&policy.params, &binding.params) else {
            return Ok(vec![None]);
        };
        let (namespaced, all) = self.ground.every(api_version, kind).await?.ok_or_else(|| {
            [
                "failed to find resource referenced by paramKind: '",
                api_version,
                ", Kind=",
                kind,
                "'",
            ]
            .concat()
        })?;
        let within = match (namespaced, text(by, "namespace")) {
            (false, Some(_)) => {
                return Err("paramRef.namespace must not be provided for a cluster-scoped `paramKind`".into());
            }
            (false, None) => None,
            (true, Some(namespace)) => Some(namespace),
            (true, None) => Some(request.key.namespace.as_deref().ok_or(
                "cannot use namespaced paramRef in policy binding that matches cluster-scoped resources",
            )?),
        };
        let name = text(by, "name").filter(|name| !name.is_empty());
        let selector = by.get("selector").map(LabelSelector::read);
        let found: Vec<Option<Value>> = all
            .into_iter()
            .filter(|o| {
                within.is_none()
                    || o.pointer("/metadata/namespace").and_then(Value::as_str) == within
            })
            .filter(|o| match (name, &selector) {
                (Some(name), _) => {
                    o.pointer("/metadata/name").and_then(Value::as_str) == Some(name)
                }
                (None, Some(selector)) => selector.matches(&labels_of(o)),
                (None, None) => false,
            })
            .map(Some)
            .collect();
        if found.is_empty() && text(by, "parameterNotFoundAction") != Some("Allow") {
            return Err(
                "no params found for policy binding with `Deny` parameterNotFoundAction".into(),
            );
        }
        Ok(found)
    }

    /// What `policy` says of the request. `Err` ends it whatever the policy
    /// asks for when something fails: that is about the kind.
    async fn under(
        &self,
        policy: &Policy,
        bindings: &[Binding],
        request: &AdmissionRequest,
        on: &Occasion,
    ) -> Result<Option<(Refusal, String)>, AdmissionDecision> {
        let object = request.value.as_ref();
        let Some(version) = on.asked_in(&policy.about.reach(), request, object) else {
            return Ok(None);
        };
        let bindings: Vec<&Binding> = bindings
            .iter()
            .filter(|b| b.policy == policy.name)
            .filter(|b| {
                b.about
                    .as_ref()
                    .is_none_or(|about| on.asked_in(&about.reach(), request, object).is_some())
            })
            .collect();
        if bindings.is_empty() {
            return Ok(None);
        }
        let mut asked = request.clone();
        for side in [&mut asked.value, &mut asked.current] {
            *side = self
                .ground
                .shown(&policy.name, request, on, side.as_ref(), &version)
                .await
                .map_err(|e| AdmissionDecision::Unanswered(e.to_string()))?;
        }
        asked.key.version = version;
        let mut review = build_admission_review(&asked, &on.resource, &on.version, "");
        let mut asked = review["request"].take();
        let mut taken = |field: &str| {
            asked
                .as_object_mut()
                .and_then(|fields| fields.remove(field))
                .unwrap_or(Value::Null)
        };
        let (object, old) = (taken("object"), taken("oldObject"));
        let namespace = match &request.key.namespace {
            Some(namespace) => self.ground.namespace(namespace).await,
            None => Value::Null,
        };
        let shown = Shown {
            object: &object,
            old: &old,
            request: &asked,
            namespace: &namespace,
        };
        let mut refused = None;
        for binding in bindings {
            let whose = |what: &str, said: &str| {
                [
                    what,
                    " '",
                    &policy.name,
                    "' with binding '",
                    &binding.name,
                    "'",
                    said,
                ]
                .concat()
            };
            let params = match self.params(policy, binding, request).await {
                Ok(params) => params,
                Err(why) => {
                    if policy.strict {
                        let said =
                            [" denied request: failed to configure binding: ", &why].concat();
                        refused.get_or_insert_with(|| {
                            (Refusal::Invalid, whose("ValidatingAdmissionPolicy", &said))
                        });
                    }
                    continue;
                }
            };
            for broken in params
                .iter()
                .flat_map(|param| judge(policy, &shown, param.as_ref()))
            {
                if binding.warns && self.asks == Asks::Enforce {
                    let said = [": ", &broken.said].concat();
                    warned::warn(whose(
                        "Validation failed for ValidatingAdmissionPolicy",
                        &said,
                    ));
                }
                if binding.audits {
                    tracing::info!(policy = %policy.name, binding = %binding.name, object = %request.key.label(), who = %request.user_info.username, said = %broken.said, "a policy does not hold");
                }
                if binding.denies {
                    let said = [" denied request: ", &broken.said].concat();
                    refused.get_or_insert_with(|| {
                        (broken.refusal, whose("ValidatingAdmissionPolicy", &said))
                    });
                }
            }
        }
        Ok(refused)
    }
}

#[async_trait]
impl AdmissionWebhook for PolicyPlugin {
    fn name(&self) -> &'static str {
        "admission-policies"
    }

    fn half(&self) -> Half {
        Half::Judge
    }

    fn judges_parts(&self) -> bool {
        true
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        if self.asks == Asks::Off || exempt(&request.key) {
            return Ok(AdmissionDecision::Allow);
        }
        let (policies, bindings) = self.ground.policies().await;
        let bindings: Vec<Binding> = bindings.iter().filter_map(Binding::read).collect();
        if policies.is_empty() || bindings.is_empty() {
            return Ok(AdmissionDecision::Allow);
        }
        let Some(on) = self.ground.occasion(request).await else {
            return Ok(AdmissionDecision::Allow);
        };
        for policy in policies.iter().filter_map(Policy::read) {
            let refused = match self.under(&policy, &bindings, request, &on).await {
                Ok(None) => continue,
                Ok(Some((refusal, said))) => {
                    let said = [
                        &on.named,
                        " \"",
                        &request.key.name,
                        "\" is forbidden: ",
                        &said,
                    ]
                    .concat();
                    AdmissionDecision::Refused(refusal, said)
                }
                Err(unanswered) => unanswered,
            };
            if self.asks == Asks::Enforce {
                return Ok(refused);
            }
            if first(&self.said, &[&policy.name, on.operation, &on.named]) {
                tracing::warn!(policy = %policy.name, object = %request.key.label(), would = ?refused, "under runtime.admission_policies: enforce");
            }
        }
        Ok(AdmissionDecision::Allow)
    }
}

/// The expressions of a policy that cannot be read, each with where it is.
#[must_use]
pub fn unreadable(policy: &Value) -> Vec<(String, String)> {
    let mut wrong = Vec::new();
    for (list, fields) in [
        ("matchConditions", &["expression"][..]),
        ("variables", &["expression"][..]),
        ("validations", &["expression", "messageExpression"][..]),
        ("auditAnnotations", &["valueExpression"][..]),
    ] {
        for (at, row) in rows(policy.get("spec").unwrap_or(&Value::Null), list).enumerate() {
            for field in fields {
                if let Some(Err(e)) = text(row, field).map(crate::expression::readable) {
                    let at = ["spec.", list, "[", &at.to_string(), "].", field].concat();
                    wrong.push((at, e.to_string()));
                }
            }
        }
    }
    wrong
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn policy(spec: Value) -> Policy {
        let mut spec = spec;
        spec["matchConstraints"] = json!({});
        Policy::read(&json!({ "metadata": { "name": "p" }, "spec": spec })).unwrap()
    }

    fn said(spec: Value, object: &Value, param: Option<&Value>) -> Vec<String> {
        let shown = Shown {
            object,
            old: &Value::Null,
            request: &json!({ "operation": "CREATE" }),
            namespace: &json!({ "metadata": { "labels": { "env": "prod" } } }),
        };
        judge(&policy(spec), &shown, param)
            .into_iter()
            .map(|b| b.said)
            .collect()
    }

    #[test]
    fn a_policy_says_what_is_broken_in_its_own_words() {
        let object = json!({ "spec": { "replicas": 7 } });
        let validations = json!([
            { "expression": "variables.n <= params.data.max.size() + 4",
              "messageExpression": "'at most ' + string(params.data.max.size() + 4)" },
            { "expression": "variables.n < 7", "message": "fewer" },
            { "expression": " variables.n == 1 " },
            { "expression": "namespaceObject.metadata.labels.env == 'prod' && oldObject == null" }
        ]);
        let spec = json!({
            "variables": [
                { "name": "raw", "expression": "object.spec.replicas" },
                { "name": "n", "expression": "variables.raw" }
            ],
            "validations": validations
        });
        let param = json!({ "data": { "max": "x" } });
        assert_eq!(
            said(spec, &object, Some(&param)),
            ["at most 5", "fewer", "failed expression: variables.n == 1"]
        );
    }

    #[test]
    fn what_has_no_answer_refuses_unless_the_policy_says_to_ignore_it() {
        let spec = |ignore: bool, field: &str, rows: Value| {
            let mut spec = json!({ "validations": [{ "expression": "false" }] });
            spec[field] = rows;
            if ignore {
                spec["failurePolicy"] = json!("Ignore");
            }
            spec
        };
        let object = json!({ "spec": {} });
        let missing = json!([{ "name": "a", "expression": "object.spec.none > 1" }]);
        for field in ["matchConditions", "validations"] {
            let strict = said(spec(false, field, missing.clone()), &object, None);
            assert_eq!(strict.len(), 1, "{field}");
            assert!(strict[0].contains("none"), "{strict:?}");
            assert!(said(spec(true, field, missing.clone()), &object, None).is_empty());
        }
        let no = json!([{ "name": "a", "expression": "request.operation == 'DELETE'" }]);
        assert!(said(spec(false, "matchConditions", no), &object, None).is_empty());

        let mut failing = spec(false, "variables", missing);
        failing["validations"] = json!([{ "expression": "variables.a" }, { "expression": "true" }]);
        let strict = said(failing, &object, None);
        assert_eq!(strict.len(), 1);
        assert!(
            strict[0].contains("none"),
            "the variable's own reason: {strict:?}"
        );
    }

    #[test]
    fn a_policy_that_cannot_be_read_says_where() {
        let policy = json!({ "spec": {
            "variables": [{ "name": "a", "expression": "1" }],
            "validations": [{ "expression": "true" }, { "expression": "object.(" }]
        } });
        let wrong = unreadable(&policy);
        assert_eq!(wrong.len(), 1);
        assert_eq!(wrong[0].0, "spec.validations[1].expression");
    }
}

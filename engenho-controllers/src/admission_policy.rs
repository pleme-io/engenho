//! `ValidatingAdmissionPolicy` and `MutatingAdmissionPolicy`: what is refused
//! and what is changed, written as expressions and judged here, with nothing
//! called.
//!
//! A policy says which requests it is about and what must be true of them, or
//! what is to become of them; a binding puts it in force, over all of them or
//! a part, with a parameter object or none. A policy nobody bound does
//! nothing.
//!
//! An expression that fails, a parameter that is not there and a condition
//! with no answer refuse the request, unless the policy says
//! `failurePolicy: Ignore`.
//!
//! A change is an object merged into the one that is written, as a
//! server-side apply merges it, or the operations of a JSON patch. Each sees
//! what the ones before it did. The webhooks are asked after the policies, and
//! a policy is not asked again about what they changed.

use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock, Mutex};

use async_trait::async_trait;
use engenho_store::patch_apply::{
    Gvk, JsonPath, ListMergeStrategy, OpenApiPatchEnv, PatchSchemaEnv, StructuralPatchEnv,
    strategic_merge,
};
use serde_json::Value;

use crate::admission::{
    AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half, Refusal,
};
use crate::admission_webhook::{
    Asks, MutatingWebhookPlugin, Occasion, Reach, RuleWithOperations, build_admission_review,
    exempt, first, json_patched, parse_rules,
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

#[derive(Clone, Debug, PartialEq, Eq)]
enum Change {
    /// It answers an object, to be merged into the one that is written.
    Merge(String),
    /// It answers the operations of a JSON patch.
    Patch(String),
}

impl Change {
    fn read(mutation: &Value) -> Option<Self> {
        let of = |at: &str| {
            let expression = mutation.pointer(at)?.as_str()?;
            Some(expression.to_string())
        };
        match text(mutation, "patchType")? {
            "ApplyConfiguration" => of(MERGES).map(Self::Merge),
            "JSONPatch" => of(PATCHES).map(Self::Patch),
            _ => None,
        }
    }
}

const MERGES: &str = "/applyConfiguration/expression";
const PATCHES: &str = "/jsonPatch/expression";

#[derive(Clone, Debug)]
struct Policy {
    name: String,
    about: Constraints,
    /// `apiVersion` and `kind` of its parameter objects.
    params: Option<(String, String)>,
    conditions: Vec<Condition>,
    variables: Vec<Condition>,
    validations: Vec<Validation>,
    changes: Vec<Change>,
    /// What it wants kept in the record of the API: a key and its expression.
    notes: Vec<(String, String)>,
    /// `reinvocationPolicy` is `IfNeeded`.
    again: bool,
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
            changes: rows(spec, "mutations").filter_map(Change::read).collect(),
            notes: rows(spec, "auditAnnotations")
                .filter_map(|one| Some((owned(one, "key")?, owned(one, "valueExpression")?)))
                .collect(),
            again: text(spec, "reinvocationPolicy") == Some("IfNeeded"),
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

impl Binding {
    /// What is kept in the record of the API about `broken`.
    fn found(&self, policy: &str, broken: &Broken) -> Value {
        let does = [
            (self.denies, "Deny"),
            (self.warns, "Warn"),
            (self.audits, "Audit"),
        ];
        let actions: Vec<&str> = does.iter().filter(|d| d.0).map(|d| d.1).collect();
        serde_json::json!({
            "message": broken.said,
            "policy": policy,
            "binding": self.name,
            "expressionIndex": broken.at,
            "validationActions": actions,
        })
    }
}

/// Why a policy does not hold.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Broken {
    refusal: Refusal,
    said: String,
    /// Which of its validations it is.
    at: usize,
}

impl Broken {
    fn unanswered(said: String, at: usize) -> Self {
        Self {
            refusal: Refusal::Invalid,
            said,
            at,
        }
    }
}

/// What the expressions of one policy are shown.
struct Shown {
    object: Value,
    old: Value,
    request: Value,
    namespace: Value,
    /// The version its object is in.
    version: String,
}

impl Shown {
    fn scope(&self, object: &Value, param: Option<&Value>) -> Result<Scope, ExpressionError> {
        Scope::of(&[
            ("object", object),
            ("oldObject", &self.old),
            ("request", &self.request),
            ("namespaceObject", &self.namespace),
            ("params", param.unwrap_or(&Value::Null)),
        ])
    }
}

/// The variables of a policy, and why some of them have no value.
#[derive(Default)]
struct Composed {
    failed: Vec<(String, String)>,
}

impl Composed {
    /// Name each variable of `policy` in `scope`. One sees those before it.
    fn into(policy: &Policy, scope: &mut Scope) -> Self {
        let mut variables: Vec<(String, Seen)> = Vec::new();
        let mut failed = Vec::new();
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
        Self { failed }
    }

    /// `expression` has no answer: in the words of the variable that has
    /// none, when it is about one.
    fn unanswered(&self, expression: &str, e: &str) -> String {
        let why = self
            .failed
            .iter()
            .find(|(name, _)| expression.contains(name.as_str()))
            .map_or(e, |(_, why)| why);
        ["expression '", expression, "' resulted in error: ", why].concat()
    }
}

/// What a policy says about one request.
#[derive(Default)]
struct Judged {
    broken: Vec<Broken>,
    /// What it wants kept in the record, by its own keys.
    notes: Vec<(String, String)>,
}

/// What is broken of `policy`, with one parameter object or none.
fn judge(policy: &Policy, shown: &Shown, param: Option<&Value>) -> Judged {
    match weigh(policy, shown, param) {
        Ok(judged) => judged,
        Err(_) if !policy.strict => Judged::default(),
        Err(why) => Judged {
            broken: vec![Broken::unanswered(why.to_string(), 0)],
            notes: Vec::new(),
        },
    }
}

fn weigh(policy: &Policy, shown: &Shown, param: Option<&Value>) -> Result<Judged, ExpressionError> {
    let mut scope = shown.scope(&shown.object, param)?;
    if !Condition::all_hold(&policy.conditions, &scope)? {
        return Ok(Judged::default());
    }
    let composed = Composed::into(policy, &mut scope);
    let mut broken = Vec::new();
    for (at, one) in policy.validations.iter().enumerate() {
        match scope.holds(&one.expression) {
            Ok(true) => {}
            Ok(false) => broken.push(Broken {
                at,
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
            Err(e) => broken.push(Broken::unanswered(
                composed.unanswered(&one.expression, &e.to_string()),
                at,
            )),
        }
    }
    let mut notes = Vec::new();
    for (key, expression) in &policy.notes {
        match scope.json(expression) {
            Ok(Value::String(text)) if !text.trim().is_empty() => {
                let kept = text.char_indices().map(|(at, c)| at + c.len_utf8());
                let end = kept.take_while(|end| *end <= NOTE_BYTES).last();
                notes.push((key.clone(), text[..end.unwrap_or_default()].to_string()));
            }
            Err(e) if policy.strict => {
                let why = composed.unanswered(expression, &e.to_string());
                broken.push(Broken::unanswered(why, 0));
            }
            _ => {}
        }
    }
    Ok(Judged { broken, notes })
}

/// How long a note may be, as upstream cuts it.
const NOTE_BYTES: usize = 10 * 1024;

/// Under what the record of the API keeps what a policy that audits found.
pub const FOUND: &str = "validation.policy.admission.k8s.io/validation_failure";

/// What the changes of `policy` make of the object. `None` when its
/// conditions do not hold.
fn change(
    policy: &Policy,
    shown: &Shown,
    param: Option<&Value>,
    kind: &Gvk,
    lists: &dyn PatchSchemaEnv,
) -> Result<Option<Value>, String> {
    let scope = |object: &Value| {
        shown
            .scope(object, param)
            .map(Scope::making)
            .map_err(|e| e.to_string())
    };
    let conditions = Condition::all_hold(&policy.conditions, &scope(&shown.object)?);
    if !conditions.map_err(|e| e.to_string())? {
        return Ok(None);
    }
    let mut object = shown.object.clone();
    for change in &policy.changes {
        let mut scope = scope(&object)?;
        let composed = Composed::into(policy, &mut scope);
        let (Change::Merge(expression) | Change::Patch(expression)) = change;
        let answer = scope
            .json(expression)
            .map_err(|e| composed.unanswered(expression, &e.to_string()))?;
        object = match change {
            Change::Merge(_) => {
                mergeable(&answer, kind, lists, &JsonPath::root())
                    .map_err(|why| ["invalid ApplyConfiguration: ", &why].concat())?;
                strategic_merge(&object, &answer, lists, kind, &JsonPath::root())
            }
            Change::Patch(_) => json_patched(&object, &answer, kind),
        }
        .map_err(|e| e.to_string())?;
    }
    Ok(Some(object))
}

/// Whether `answer` can be merged field by field. A list that is one value to
/// whoever wrote the kind would lose what is in it.
fn mergeable(
    answer: &Value,
    kind: &Gvk,
    lists: &dyn PatchSchemaEnv,
    at: &JsonPath,
) -> Result<(), String> {
    match answer {
        Value::Object(fields) => fields.iter().try_for_each(|(name, field)| {
            if name.starts_with('$') {
                return Err([name, " is not a field"].concat());
            }
            mergeable(field, kind, lists, &at.child(name))
        }),
        Value::Array(_) if lists.merge_strategy(kind, at) == ListMergeStrategy::Replace => Err([
            "may not mutate atomic arrays, maps or structs: ",
            &at.dotted(),
        ]
        .concat()),
        Value::Array(rows) => rows
            .iter()
            .filter(|row| row.is_object())
            .try_for_each(|row| mergeable(row, kind, lists, at)),
        _ if at.segments().is_empty() => Err("it is not an object".into()),
        _ => Ok(()),
    }
}

/// How the lists of the built-in kinds merge.
static LISTS: LazyLock<OpenApiPatchEnv> = LazyLock::new(OpenApiPatchEnv::new);

/// Puts what is written to the policies in force: those that change it, or
/// those that judge it.
pub struct PolicyPlugin {
    ground: Arc<MutatingWebhookPlugin>,
    half: Half,
    asks: Asks,
    said: Mutex<BTreeSet<String>>,
}

impl PolicyPlugin {
    /// `ground` knows the kinds, the namespaces and what is stored.
    #[must_use]
    pub fn new(ground: Arc<MutatingWebhookPlugin>, half: Half, asks: Asks) -> Self {
        Self {
            ground,
            half,
            asks,
            said: Mutex::default(),
        }
    }

    fn kind(&self) -> &'static str {
        match self.half {
            Half::Fill => "MutatingAdmissionPolicy",
            Half::Judge => "ValidatingAdmissionPolicy",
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

    /// What `policy` is shown of the request, with `object` as the object
    /// that is written. `None` when it is not about it.
    async fn shown(
        &self,
        policy: &Policy,
        request: &AdmissionRequest,
        object: Option<&Value>,
        on: &Occasion,
    ) -> Result<Option<Shown>, AdmissionDecision> {
        let Some(version) = on.asked_in(&policy.about.reach(), request, object) else {
            return Ok(None);
        };
        let mut asked = request.clone();
        asked.value = object.cloned();
        for side in [&mut asked.value, &mut asked.current] {
            *side = self
                .ground
                .shown(&policy.name, request, on, side.as_ref(), &version)
                .await
                .map_err(|e| AdmissionDecision::Unanswered(e.to_string()))?;
        }
        asked.key.version.clone_from(&version);
        let mut review = build_admission_review(&asked, &on.resource, &on.version, "");
        let mut request_shown = review["request"].take();
        let mut taken = |field: &str| {
            request_shown
                .as_object_mut()
                .and_then(|fields| fields.remove(field))
                .unwrap_or(Value::Null)
        };
        let (object, old) = (taken("object"), taken("oldObject"));
        Ok(Some(Shown {
            object,
            old,
            request: request_shown,
            namespace: match &request.key.namespace {
                Some(namespace) => self.ground.namespace(namespace).await,
                None => Value::Null,
            },
            version,
        }))
    }

    /// The bindings that put `policy` in force over the request.
    fn in_force<'a>(
        policy: &Policy,
        bindings: &'a [Binding],
        request: &AdmissionRequest,
        object: Option<&Value>,
        on: &Occasion,
    ) -> Vec<&'a Binding> {
        bindings
            .iter()
            .filter(|b| b.policy == policy.name)
            .filter(|b| {
                b.about
                    .as_ref()
                    .is_none_or(|about| on.asked_in(&about.reach(), request, object).is_some())
            })
            .collect()
    }

    fn denied(&self, policy: &Policy, binding: &Binding, why: &str) -> String {
        [
            self.kind(),
            " '",
            &policy.name,
            "' with binding '",
            &binding.name,
            "' denied request: ",
            why,
        ]
        .concat()
    }

    /// The parameter objects of a binding, none when they are not there and
    /// the policy lets that pass.
    async fn params_or_refusal(
        &self,
        policy: &Policy,
        binding: &Binding,
        request: &AdmissionRequest,
    ) -> Result<Vec<Option<Value>>, (Refusal, String)> {
        match self.params(policy, binding, request).await {
            Err(why) if policy.strict => {
                let why = ["failed to configure binding: ", &why].concat();
                Err((Refusal::Invalid, self.denied(policy, binding, &why)))
            }
            params => Ok(params.unwrap_or_default()),
        }
    }

    /// Why `policy` refuses the request, if it does.
    async fn judged(
        &self,
        policy: &Policy,
        bindings: &[Binding],
        request: &AdmissionRequest,
        on: &Occasion,
    ) -> Result<Option<(Refusal, String)>, AdmissionDecision> {
        let object = request.value.as_ref();
        let bindings = Self::in_force(policy, bindings, request, object, on);
        if bindings.is_empty() {
            return Ok(None);
        }
        let Some(shown) = self.shown(policy, request, object, on).await? else {
            return Ok(None);
        };
        let mut refused = None;
        for binding in bindings {
            let params = match self.params_or_refusal(policy, binding, request).await {
                Ok(params) => params,
                Err(refusal) => {
                    refused.get_or_insert(refusal);
                    continue;
                }
            };
            let judged = params.iter().map(|p| judge(policy, &shown, p.as_ref()));
            for broken in judged.flat_map(|judged| {
                if self.asks == Asks::Enforce {
                    for (key, text) in judged.notes {
                        warned::note([&policy.name, "/", &key].concat(), text);
                    }
                }
                judged.broken
            }) {
                if binding.warns && self.asks == Asks::Enforce {
                    warned::warn(
                        [
                            "Validation failed for ValidatingAdmissionPolicy '",
                            &policy.name,
                            "' with binding '",
                            &binding.name,
                            "': ",
                            &broken.said,
                        ]
                        .concat(),
                    );
                }
                if binding.audits && self.asks == Asks::Enforce {
                    warned::note(FOUND, binding.found(&policy.name, &broken).to_string());
                }
                if binding.audits {
                    tracing::info!(policy = %policy.name, binding = %binding.name, object = %request.key.label(), who = %request.user_info.username, said = %broken.said, "a policy does not hold");
                }
                if binding.denies {
                    refused.get_or_insert_with(|| {
                        (broken.refusal, self.denied(policy, binding, &broken.said))
                    });
                }
            }
        }
        Ok(refused)
    }

    /// What `policy` makes of `object`, in the version the request was made
    /// in.
    async fn changed(
        &self,
        policy: &Policy,
        bindings: &[Binding],
        request: &AdmissionRequest,
        on: &Occasion,
        mut object: Value,
    ) -> Result<Value, AdmissionDecision> {
        for binding in Self::in_force(policy, bindings, request, Some(&object), on) {
            let params = self
                .params_or_refusal(policy, binding, request)
                .await
                .map_err(|(refusal, why)| AdmissionDecision::Refused(refusal, why))?;
            for param in &params {
                let Some(shown) = self.shown(policy, request, Some(&object), on).await? else {
                    return Ok(object);
                };
                let mut kind = Gvk::from(&request.key);
                kind.version.clone_from(&shown.version);
                let schema = self.ground.schema(&kind).await;
                let custom = schema.as_ref().map(StructuralPatchEnv);
                let lists: &dyn PatchSchemaEnv = match &custom {
                    Some(custom) => custom,
                    None => &*LISTS,
                };
                match change(policy, &shown, param.as_ref(), &kind, lists) {
                    Ok(Some(new)) if new != shown.object => {
                        let back = self
                            .ground
                            .shown(&policy.name, request, on, Some(&new), &on.version)
                            .await
                            .map_err(|e| AdmissionDecision::Unanswered(e.to_string()))?;
                        object = back.unwrap_or(object);
                    }
                    Err(why) if policy.strict => {
                        let why = self.denied(policy, binding, &why);
                        return Err(AdmissionDecision::Refused(Refusal::Invalid, why));
                    }
                    Ok(_) | Err(_) => {}
                }
            }
        }
        Ok(object)
    }

    /// Every policy in its turn, and once more each that asked for it and saw
    /// an object that was changed after it.
    async fn fill(
        &self,
        policies: &[Policy],
        bindings: &[Binding],
        request: &AdmissionRequest,
        on: &Occasion,
    ) -> Result<AdmissionDecision, AdmissionDecision> {
        let Some(written) = &request.value else {
            return Ok(AdmissionDecision::Allow);
        };
        let mut object = written.clone();
        let mut again = Vec::new();
        for policy in policies {
            object = self.changed(policy, bindings, request, on, object).await?;
            if policy.again {
                again.push((policy, object.clone()));
            }
        }
        for (policy, left) in again {
            if left != object {
                object = self.changed(policy, bindings, request, on, object).await?;
            }
        }
        Ok(if &object == written {
            AdmissionDecision::Allow
        } else {
            AdmissionDecision::Mutate(object)
        })
    }

    async fn judge(
        &self,
        policies: &[Policy],
        bindings: &[Binding],
        request: &AdmissionRequest,
        on: &Occasion,
    ) -> Result<AdmissionDecision, AdmissionDecision> {
        for policy in policies {
            if let Some((refusal, said)) = self.judged(policy, bindings, request, on).await? {
                return Err(AdmissionDecision::Refused(refusal, said));
            }
        }
        Ok(AdmissionDecision::Allow)
    }
}

#[async_trait]
impl AdmissionWebhook for PolicyPlugin {
    fn name(&self) -> &'static str {
        "admission-policies"
    }

    fn half(&self) -> Half {
        self.half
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
        let (policies, bindings) = self.ground.policies(self.kind()).await;
        let bindings: Vec<Binding> = bindings.iter().filter_map(Binding::read).collect();
        let policies: Vec<Policy> = policies.iter().filter_map(Policy::read).collect();
        if policies.is_empty() || bindings.is_empty() {
            return Ok(AdmissionDecision::Allow);
        }
        let Some(on) = self.ground.occasion(request).await else {
            return Ok(AdmissionDecision::Allow);
        };
        if self.asks == Asks::Audit {
            for policy in &policies {
                let one = std::slice::from_ref(policy);
                self.audit(
                    policy,
                    self.decided(one, &bindings, request, &on).await,
                    request,
                    &on,
                );
            }
            return Ok(AdmissionDecision::Allow);
        }
        Ok(self.decided(&policies, &bindings, request, &on).await)
    }
}

impl PolicyPlugin {
    async fn decided(
        &self,
        policies: &[Policy],
        bindings: &[Binding],
        request: &AdmissionRequest,
        on: &Occasion,
    ) -> AdmissionDecision {
        let decided = match self.half {
            Half::Fill => self.fill(policies, bindings, request, on).await,
            Half::Judge => self.judge(policies, bindings, request, on).await,
        };
        match decided {
            Ok(decision) => decision,
            Err(AdmissionDecision::Refused(refusal, said)) => AdmissionDecision::Refused(
                refusal,
                [
                    &on.named,
                    " \"",
                    &request.key.name,
                    "\" is forbidden: ",
                    &said,
                ]
                .concat(),
            ),
            Err(unanswered) => unanswered,
        }
    }

    fn audit(
        &self,
        policy: &Policy,
        would: AdmissionDecision,
        request: &AdmissionRequest,
        on: &Occasion,
    ) {
        let would = match would {
            AdmissionDecision::Allow => return,
            AdmissionDecision::Mutate(_) => "it changes the object".to_string(),
            AdmissionDecision::Deny(said)
            | AdmissionDecision::Refused(_, said)
            | AdmissionDecision::Unanswered(said) => said,
        };
        if first(
            &self.said,
            &[self.kind(), &policy.name, on.operation, &on.named],
        ) {
            tracing::warn!(kind = self.kind(), policy = %policy.name, object = %request.key.label(), %would, "under runtime.admission_policies: enforce");
        }
    }
}

/// The expressions of a policy that cannot be read, each with where it is.
#[must_use]
pub fn unreadable(policy: &Value) -> Vec<(String, String)> {
    let readable = if rows(policy.get("spec").unwrap_or(&Value::Null), "mutations")
        .next()
        .is_some()
    {
        crate::expression::readable_making
    } else {
        crate::expression::readable
    };
    let mut wrong = Vec::new();
    for (list, fields) in [
        ("matchConditions", &["expression"][..]),
        ("variables", &["expression"][..]),
        ("validations", &["expression", "messageExpression"][..]),
        ("auditAnnotations", &["valueExpression"][..]),
        (
            "mutations",
            &["applyConfiguration.expression", "jsonPatch.expression"][..],
        ),
    ] {
        for (at, row) in rows(policy.get("spec").unwrap_or(&Value::Null), list).enumerate() {
            for field in fields {
                let written = field.split('.').try_fold(row, |at, name| at.get(name));
                if let Some(Err(e)) = written.and_then(Value::as_str).map(readable) {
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
            object: object.clone(),
            old: Value::Null,
            request: json!({ "operation": "CREATE" }),
            namespace: json!({ "metadata": { "labels": { "env": "prod" } } }),
            version: "v1".into(),
        };
        judge(&policy(spec), &shown, param)
            .broken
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
    fn a_policy_says_what_the_record_keeps() {
        let shown = Shown {
            object: json!({ "spec": { "replicas": 7 } }),
            old: Value::Null,
            request: json!({ "operation": "CREATE" }),
            namespace: Value::Null,
            version: "v1".into(),
        };
        let spec = json!({
            "auditAnnotations": [
                { "key": "size", "valueExpression": "'replicas ' + string(object.spec.replicas)" },
                { "key": "nothing", "valueExpression": "object.spec.replicas > 9 ? 'many' : null" }
            ]
        });
        let judged = judge(&policy(spec), &shown, None);
        assert!(judged.broken.is_empty());
        assert_eq!(
            judged.notes,
            [("size".to_string(), "replicas 7".to_string())]
        );
        let failing =
            json!({ "auditAnnotations": [{ "key": "a", "valueExpression": "object.none.b" }] });
        assert_eq!(judge(&policy(failing), &shown, None).broken.len(), 1);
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

    fn becomes(mutations: &Value, object: &Value) -> Result<Option<Value>, String> {
        let policy = policy(json!({
            "variables": [{ "name": "first", "expression": "object.spec.containers[0].name" }],
            "mutations": mutations
        }));
        let shown = Shown {
            object: object.clone(),
            old: Value::Null,
            request: json!({ "operation": "CREATE" }),
            namespace: Value::Null,
            version: "v1".into(),
        };
        let kind = Gvk::new("", "v1", "Pod");
        change(&policy, &shown, None, &kind, &*LISTS)
    }

    fn merges(expression: &str) -> Value {
        json!({ "patchType": "ApplyConfiguration",
                "applyConfiguration": { "expression": expression } })
    }

    #[test]
    fn a_change_is_merged_as_an_apply_merges_and_the_next_sees_it() {
        let pod = json!({
            "metadata": { "name": "p", "labels": { "a": "1" } },
            "spec": { "containers": [{ "name": "main", "image": "x" }] }
        });
        let changes = json!([
            merges("Object{ metadata: Object.metadata{ labels: {'b': '2'} }, \
                    spec: Object.spec{ containers: [Object.spec.containers{ \
                      name: variables.first, imagePullPolicy: 'Always' }] } }"),
            { "patchType": "JSONPatch", "jsonPatch": { "expression":
                "[JSONPatch{ op: 'add', \
                   path: '/metadata/labels/' + jsonpatch.escapeKey('x/y'), \
                   value: object.metadata.labels.b + object.spec.containers[0].imagePullPolicy }]"
            } }
        ]);
        assert_eq!(
            becomes(&changes, &pod).unwrap().unwrap(),
            json!({
                "metadata": { "name": "p", "labels": { "a": "1", "b": "2", "x/y": "2Always" } },
                "spec": { "containers": [
                    { "name": "main", "image": "x", "imagePullPolicy": "Always" }
                ] }
            })
        );
    }

    #[test]
    fn a_list_that_is_one_value_is_not_merged_over() {
        let pod = json!({ "spec": { "containers": [{ "name": "main", "command": ["a"] }] } });
        let over = merges(
            "Object{ spec: Object.spec{ containers: [Object.spec.containers{ \
              name: 'main', command: ['b'] }] } }",
        );
        let why = becomes(&json!([over]), &pod).unwrap_err();
        assert!(why.contains("spec.containers.command"), "{why}");
        assert!(becomes(&json!([merges("'text'")]), &pod).is_err());
        assert!(becomes(&json!([merges("{'$patch': 'replace'}")]), &pod).is_err());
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

        let policy = json!({ "spec": { "mutations": [
            merges("Object{ spec: Object.spec{ replicas: 1 } }"),
            { "jsonPatch": { "expression": "[JSONPatch{ operation: 'add' }]" } }
        ] } });
        let wrong = unreadable(&policy);
        assert_eq!(wrong.len(), 1, "{wrong:?}");
        assert_eq!(wrong[0].0, "spec.mutations[1].jsonPatch.expression");
    }
}

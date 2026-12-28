//! The Common Expression Language, as Kubernetes objects carry it: a
//! webhook's match conditions, a custom kind's validation rules, a policy.
//!
//! What is there beside the language itself: `strings`, `sets`, `lists`,
//! `math`, `net` and optional values, as upstream adds them, and `find` and
//! `findAll`. What is not: `authorizer`, `url` and `quantity`. An expression
//! that uses one of those fails when it is evaluated, and whoever wrote it
//! says what a failure means.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use base64::Engine as _;
use cel::extractors::This;
use cel::objects::{Key, Map, OptionalValue};
use cel::{Context, Env, ExecutionError, Program, RuntimeOptions, Value as Cel, extensions};
use serde_json::Value;
use thiserror::Error;

/// Steps a comprehension may take before the expression is given up.
const STEPS: u64 = 1_000_000;

/// How many expressions are kept read.
const KEPT: usize = 1024;

/// Why an expression has no answer.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[allow(missing_docs)]
pub enum ExpressionError {
    #[error("it cannot be read: {0}")]
    Unreadable(String),
    #[error("{0}")]
    Failed(String),
    #[error("it answers {0} and not true or false")]
    NotAnAnswer(String),
}

static LANGUAGE: LazyLock<Option<Arc<Env>>> = LazyLock::new(|| {
    let mut env = Env::stdlib().with_optional_support(true);
    for add in [
        extensions::strings,
        extensions::sets,
        extensions::lists,
        extensions::math,
        extensions::network,
        extensions::bindings,
        extensions::two_var_comprehensions,
    ] {
        env.add_extension(add).ok()?;
    }
    env.set_options(RuntimeOptions::default().with_max_iterations(STEPS));
    Some(Arc::new(env))
});

static READ: LazyLock<Mutex<HashMap<String, Arc<Program>>>> = LazyLock::new(Mutex::default);

fn language() -> Result<Arc<Env>, ExpressionError> {
    LANGUAGE
        .clone()
        .ok_or_else(|| ExpressionError::Unreadable("the language could not be put together".into()))
}

fn read(source: &str) -> Result<Arc<Program>, ExpressionError> {
    let mut kept = READ.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(program) = kept.get(source) {
        return Ok(program.clone());
    }
    let program = language()?
        .compile(source)
        .map(Arc::new)
        .map_err(|e| ExpressionError::Unreadable(e.to_string()))?;
    if kept.len() >= KEPT {
        kept.clear();
    }
    kept.insert(source.to_string(), program.clone());
    Ok(program)
}

/// A JSON value as the language sees it. A whole number is an `int`, as a
/// field of a Kubernetes object is.
fn seen(value: &Value) -> Cel {
    match value {
        Value::Null => Cel::Null,
        Value::Bool(b) => Cel::Bool(*b),
        Value::String(s) => Cel::from(s.as_str()),
        Value::Number(n) => n.as_i64().map_or_else(
            || {
                n.as_u64()
                    .map_or_else(|| Cel::Float(n.as_f64().unwrap_or(f64::NAN)), Cel::UInt)
            },
            Cel::Int,
        ),
        Value::Array(all) => Cel::List(Arc::new(all.iter().map(seen).collect())),
        Value::Object(fields) => Cel::Map(Map {
            map: Arc::new(
                fields
                    .iter()
                    .map(|(name, field)| (Key::from(name.as_str()), seen(field)))
                    .collect(),
            ),
        }),
    }
}

/// The words of the language that cannot be the name of a field.
const WORDS: [&str; 21] = [
    "true",
    "false",
    "null",
    "in",
    "as",
    "break",
    "const",
    "continue",
    "else",
    "for",
    "function",
    "if",
    "import",
    "let",
    "loop",
    "package",
    "namespace",
    "return",
    "var",
    "void",
    "while",
];

/// How a declared field is spelled in an expression.
fn spelled(field: &str) -> String {
    if WORDS.contains(&field) {
        return ["__", field, "__"].concat();
    }
    field
        .replace("__", "__underscores__")
        .replace('.', "__dot__")
        .replace('-', "__dash__")
        .replace('/', "__slash__")
}

/// A value as the language is shown it.
#[derive(Clone, Debug)]
pub struct Seen(Cel);

impl Seen {
    /// A value nobody declared a type for.
    #[must_use]
    pub fn plain(value: &Value) -> Self {
        Self(seen(value))
    }

    /// A value typed by an `openAPIV3Schema`. Of the metadata of a whole
    /// object (`root`) only the name is there.
    #[must_use]
    pub fn shaped(schema: &Value, value: &Value, root: bool) -> Self {
        Self(shaped(schema, value, root))
    }

    /// Values by their names.
    #[must_use]
    pub fn fields(fields: &[(String, Self)]) -> Self {
        Self(Cel::Map(Map {
            map: Arc::new(
                fields
                    .iter()
                    .map(|(name, value)| (Key::from(name.as_str()), value.0.clone()))
                    .collect(),
            ),
        }))
    }

    /// One that may not be there.
    #[must_use]
    pub fn maybe(value: Option<Self>) -> Self {
        Self(Cel::Opaque(Arc::new(
            value.map_or_else(OptionalValue::none, |v| OptionalValue::of(v.0)),
        )))
    }
}

fn shaped(schema: &Value, value: &Value, root: bool) -> Cel {
    let of = |name: &str| schema.get(name).and_then(Value::as_str);
    match value {
        Value::Number(n) if of("type") == Some("number") => {
            Cel::Float(n.as_f64().unwrap_or(f64::NAN))
        }
        Value::String(text) => match of("format") {
            Some("date-time") => chrono::DateTime::parse_from_rfc3339(text)
                .map_or_else(|_| seen(value), Cel::Timestamp),
            Some("duration") => Scope::of(&[("text", value)])
                .and_then(|scope| scope.answer("duration(text)"))
                .unwrap_or_else(|_| seen(value)),
            Some("byte") => base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_or_else(|_| seen(value), Cel::from),
            _ => seen(value),
        },
        Value::Array(all) => {
            let of = schema.get("items").unwrap_or(&Value::Null);
            Cel::List(Arc::new(
                all.iter().map(|one| shaped(of, one, false)).collect(),
            ))
        }
        Value::Object(fields) => {
            let declared = schema.get("properties");
            let other = schema.get("additionalProperties").unwrap_or(&Value::Null);
            let map = fields
                .iter()
                .map(|(name, field)| {
                    if root && name == "metadata" {
                        let named = ["name", "generateName"]
                            .iter()
                            .filter_map(|n| Some(((*n).to_string(), field.get(n)?.clone())))
                            .collect();
                        return (Key::from("metadata"), seen(&Value::Object(named)));
                    }
                    match declared.and_then(|d| d.get(name)) {
                        Some(sub) => (Key::from(spelled(name)), shaped(sub, field, false)),
                        None => (Key::from(name.as_str()), shaped(other, field, false)),
                    }
                })
                .collect();
            Cel::Map(Map { map: Arc::new(map) })
        }
        _ => seen(value),
    }
}

/// Whether `source` can be read.
///
/// # Errors
/// Why it cannot.
pub fn readable(source: &str) -> Result<(), ExpressionError> {
    read(source).map(drop)
}

/// Whether `source` names `name`.
///
/// # Errors
/// It cannot be read.
pub fn uses(source: &str, name: &str) -> Result<bool, ExpressionError> {
    Ok(read(source)?.references().has_variable(name))
}

fn pattern(function: &str, source: &str) -> Result<regex::Regex, ExecutionError> {
    regex::Regex::new(source).map_err(|e| ExecutionError::function_error(function, e))
}

fn find(This(text): This<Arc<String>>, sought: Arc<String>) -> Result<Cel, ExecutionError> {
    let found = pattern("find", &sought)?;
    Ok(Cel::from(
        found.find(&text).map_or("", |found| found.as_str()),
    ))
}

fn find_all(This(text): This<Arc<String>>, sought: Arc<String>) -> Result<Cel, ExecutionError> {
    let found = pattern("findAll", &sought)?;
    Ok(Cel::List(Arc::new(
        found
            .find_iter(&text)
            .map(|one| Cel::from(one.as_str()))
            .collect(),
    )))
}

/// What the names in an expression stand for.
pub struct Scope(Context<'static, 'static>);

impl Scope {
    /// # Errors
    /// The language could not be put together.
    pub fn of(names: &[(&str, &Value)]) -> Result<Self, ExpressionError> {
        Self::seeing(
            names
                .iter()
                .map(|(name, value)| (*name, Seen::plain(value)))
                .collect(),
        )
    }

    /// # Errors
    /// The language could not be put together.
    pub fn seeing(names: Vec<(&str, Seen)>) -> Result<Self, ExpressionError> {
        let mut context = Context::with_env(language()?);
        context
            .add_function("find", find)
            .and_then(|()| context.add_function("findAll", find_all))
            .map_err(|e| ExpressionError::Failed(e.to_string()))?;
        for (name, value) in names {
            context.add_variable_from_value(name, value.0);
        }
        Ok(Self(context))
    }

    /// Let `name` stand for `value` from here on.
    pub fn name(&mut self, name: &str, value: Seen) {
        self.0.add_variable_from_value(name, value.0);
    }

    /// What `source` stands for here.
    ///
    /// # Errors
    /// It cannot be read or it fails.
    pub fn value(&self, source: &str) -> Result<Seen, ExpressionError> {
        self.answer(source).map(Seen)
    }

    fn answer(&self, source: &str) -> Result<Cel, ExpressionError> {
        read(source)?
            .execute(&self.0)
            .map_err(|e| ExpressionError::Failed(e.to_string()))
    }

    /// Whether `source` is true here.
    ///
    /// # Errors
    /// It cannot be read, it fails, or it answers something else.
    pub fn holds(&self, source: &str) -> Result<bool, ExpressionError> {
        match self.answer(source)? {
            Cel::Bool(answer) => Ok(answer),
            other => Err(ExpressionError::NotAnAnswer(other.type_of().to_string())),
        }
    }

    /// The text `source` stands for here.
    ///
    /// # Errors
    /// It cannot be read, it fails, or it answers something else.
    pub fn text(&self, source: &str) -> Result<String, ExpressionError> {
        match self.answer(source)? {
            Cel::String(text) => Ok(text.to_string()),
            other => Err(ExpressionError::NotAnAnswer(other.type_of().to_string())),
        }
    }
}

/// Something somebody wants to be true, under a name.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub struct Condition {
    pub name: String,
    pub expression: String,
}

impl Condition {
    /// The conditions listed under `field` of an object.
    #[must_use]
    pub fn listed(object: &Value, field: &str) -> Vec<Self> {
        let text = |at: &Value, name: &str| {
            at.get(name)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        object
            .get(field)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|one| Self {
                name: text(one, "name"),
                expression: text(one, "expression"),
            })
            .collect()
    }

    /// Whether every one holds. One that is false settles it, whatever went
    /// wrong with the others.
    ///
    /// # Errors
    /// None is false and one has no answer.
    pub fn all_hold(conditions: &[Self], scope: &Scope) -> Result<bool, ExpressionError> {
        let mut wrong = None;
        for condition in conditions {
            match scope.holds(&condition.expression) {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(e) => {
                    wrong.get_or_insert_with(|| {
                        ExpressionError::Failed(
                            ["condition ", &condition.name, ": ", &e.to_string()].concat(),
                        )
                    });
                }
            }
        }
        wrong.map_or(Ok(true), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn scope(object: &Value) -> Scope {
        Scope::of(&[("object", object)]).unwrap()
    }

    /// Expressions out of the upstream documentation and what they answer.
    #[test]
    fn what_upstream_writes_is_answered_as_upstream_answers_it() {
        let object = json!({
            "metadata": { "name": "web", "labels": { "app": "web" } },
            "spec": {
                "replicas": 3, "ratio": 0.5,
                "containers": [
                    { "name": "a", "image": "example.com/a:1" },
                    { "name": "b", "image": "example.com/b:2" }
                ]
            }
        });
        let scope = scope(&object);
        for (source, answer) in [
            ("object.spec.replicas == 3", true),
            ("object.spec.replicas <= 2", false),
            ("object.spec.ratio < 1.0", true),
            (
                "object.spec.containers.all(c, c.image.startsWith('example.com/'))",
                true,
            ),
            ("object.spec.containers.exists(c, c.name == 'z')", false),
            (
                "has(object.metadata.labels) && 'app' in object.metadata.labels",
                true,
            ),
            ("has(object.metadata.annotations)", false),
            ("object.metadata.?annotations['a'].orValue('') == ''", true),
            ("object.metadata.name.matches('^w[a-z]+$')", true),
            ("object.metadata.name.find('e.') == 'eb'", true),
            ("'a1b22'.findAll('[0-9]+') == ['1', '22']", true),
            ("object.metadata.name.upperAscii() == 'WEB'", true),
            ("size(object.spec.containers) == 2", true),
            (
                "sets.contains(['a', 'b', 'c'], object.spec.containers.map(c, c.name))",
                true,
            ),
        ] {
            assert_eq!(scope.holds(source), Ok(answer), "{source}");
        }
        assert_eq!(
            scope.text("'has ' + string(object.spec.replicas)").unwrap(),
            "has 3"
        );
    }

    #[test]
    fn what_has_no_answer_is_never_a_yes() {
        let object = json!({ "spec": {} });
        let scope = scope(&object);
        assert!(matches!(
            scope.holds("object.spec.replicas > 1"),
            Err(ExpressionError::Failed(_))
        ));
        assert!(matches!(
            scope.holds("authorizer.group('').check('get').allowed()"),
            Err(ExpressionError::Failed(_))
        ));
        assert!(matches!(
            scope.holds("object.spec.("),
            Err(ExpressionError::Unreadable(_))
        ));
        assert_eq!(
            scope.holds("1"),
            Err(ExpressionError::NotAnAnswer("int".into()))
        );
        assert!(
            scope
                .holds("lists.range(100000).all(a, lists.range(100000).all(b, a + b >= 0))")
                .is_err(),
            "one that would run for minutes is given up"
        );
    }

    #[test]
    fn a_false_condition_settles_it_and_a_broken_one_does_not() {
        let object = json!({});
        let scope = scope(&object);
        let conditions = |all: &[&str]| -> Vec<Condition> {
            all.iter()
                .map(|e| Condition {
                    name: "one".into(),
                    expression: (*e).into(),
                })
                .collect()
        };
        let judge = |all: &[&str]| Condition::all_hold(&conditions(all), &scope);
        assert_eq!(judge(&[]), Ok(true));
        assert_eq!(judge(&["true", "1 == 1"]), Ok(true));
        assert_eq!(judge(&["object.missing", "false"]), Ok(false));
        assert!(judge(&["object.missing", "true"]).is_err());
    }
}

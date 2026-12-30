//! An apply configuration as it is sent: YAML, of which JSON is a part. A key
//! said twice in one mapping keeps its last value and is reported with the line
//! it is said again on, as upstream reports it.

use std::collections::BTreeSet;
use std::fmt;

use serde::de::{Deserialize, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

/// A key that its mapping already had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Repeated {
    pub line: usize,
    pub key: String,
}

impl fmt::Display for Repeated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "line {}: key {:?} already set in map",
            self.line, self.key
        )
    }
}

/// A value whose mappings may repeat a key: the last one said is kept.
struct Said(Value);

impl<'de> Deserialize<'de> for Said {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        struct Any;
        impl<'de> Visitor<'de> for Any {
            type Value = Said;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a YAML value that JSON can hold")
            }
            fn visit_bool<E: Error>(self, v: bool) -> Result<Said, E> {
                Ok(Said(v.into()))
            }
            fn visit_i64<E: Error>(self, v: i64) -> Result<Said, E> {
                Ok(Said(v.into()))
            }
            fn visit_u64<E: Error>(self, v: u64) -> Result<Said, E> {
                Ok(Said(v.into()))
            }
            fn visit_f64<E: Error>(self, v: f64) -> Result<Said, E> {
                Ok(Said(Number::from_f64(v).map_or(Value::Null, Value::Number)))
            }
            fn visit_str<E: Error>(self, v: &str) -> Result<Said, E> {
                Ok(Said(v.into()))
            }
            fn visit_unit<E: Error>(self) -> Result<Said, E> {
                Ok(Said(Value::Null))
            }
            fn visit_none<E: Error>(self) -> Result<Said, E> {
                Ok(Said(Value::Null))
            }
            fn visit_some<D: Deserializer<'de>>(self, from: D) -> Result<Said, D::Error> {
                Said::deserialize(from)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Said, A::Error> {
                let mut out = Vec::new();
                while let Some(Said(item)) = seq.next_element()? {
                    out.push(item);
                }
                Ok(Said(Value::Array(out)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Said, A::Error> {
                let mut out = Map::new();
                while let Some((Said(key), Said(value))) = map.next_entry()? {
                    let key = match key {
                        Value::String(key) => key,
                        Value::Number(_) | Value::Bool(_) => key.to_string(),
                        _ => return Err(A::Error::custom("a key is no text")),
                    };
                    out.insert(key, value);
                }
                Ok(Said(Value::Object(out)))
            }
        }
        from.deserialize_any(Any)
    }
}

/// `raw` read as YAML, and the keys it says twice.
///
/// # Errors
/// Why it is no YAML.
pub fn read(raw: &[u8]) -> Result<(Value, Vec<Repeated>), String> {
    let Said(value) = serde_norway::from_slice(raw).map_err(|e| e.to_string())?;
    let repeated = std::str::from_utf8(raw).map(repeated).unwrap_or_default();
    Ok((value, repeated))
}

/// The key a line of a block mapping starts with, and what follows it.
fn key_of(line: &str) -> Option<(String, &str)> {
    let (key, rest) = match line.chars().next()? {
        quote @ ('"' | '\'') => {
            let end = line[1..].find(quote)? + 1;
            (&line[1..end], &line[end + 1..])
        }
        '{' | '[' | '#' | '|' | '>' | '&' | '*' | '!' => return None,
        _ => {
            let end = line
                .match_indices(':')
                .map(|(at, _)| at)
                .find(|at| matches!(line.as_bytes().get(at + 1), None | Some(b' ' | b'\t')))?;
            (&line[..end], &line[end..])
        }
    };
    let rest = rest.trim_start().strip_prefix(':')?;
    Some((key.trim_end().to_string(), rest.trim()))
}

/// The keys said twice in a block mapping. Mappings in braces are left out:
/// what is kept of them is the same, only nothing is said about it.
fn repeated(text: &str) -> Vec<Repeated> {
    let mut out = Vec::new();
    let mut open: Vec<(usize, BTreeSet<String>)> = Vec::new();
    let mut literal: Option<usize> = None;
    for (at, line) in text.lines().enumerate() {
        let mut rest = line.trim_start_matches(' ');
        let mut column = line.len() - rest.len();
        if rest.is_empty() || rest.starts_with('#') {
            continue;
        }
        if literal.is_some_and(|under| column > under) {
            continue;
        }
        literal = None;
        while let Some(item) = rest.strip_prefix("- ") {
            // Each item of a list has mappings of its own.
            open.retain(|(indent, _)| *indent <= column);
            let trimmed = item.trim_start_matches(' ');
            column += rest.len() - trimmed.len();
            rest = trimmed;
            open.retain(|(indent, _)| *indent < column);
        }
        open.retain(|(indent, _)| *indent <= column);
        let Some((key, value)) = key_of(rest) else {
            continue;
        };
        if value.starts_with(['|', '>']) {
            literal = Some(column);
        }
        match open.last_mut().filter(|(indent, _)| *indent == column) {
            Some((_, seen)) => {
                if !seen.insert(key.clone()) {
                    out.push(Repeated { line: at + 1, key });
                }
            }
            None => open.push((column, BTreeSet::from([key]))),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_configuration_is_read_and_its_repeated_keys_are_told() {
        let text = "\napiVersion: v1\nkind: A\nspec:\n  unknown: a\n  foo: foo1\n  foo: foo2\n  \
                    ports:\n  - name: x\n    port: 80\n  - name: y\n    port: 81\n";
        let (value, repeated) = read(text.as_bytes()).unwrap();
        assert_eq!(value["spec"]["foo"], "foo2");
        assert_eq!(
            value["spec"]["ports"][1],
            json!({ "name": "y", "port": 81 })
        );
        assert_eq!(repeated.len(), 1);
        assert_eq!(
            repeated[0].to_string(),
            "line 7: key \"foo\" already set in map"
        );
    }

    #[test]
    fn what_only_looks_like_a_repeated_key_is_none() {
        let text = "a:\n  x: 1\nb:\n  x: 2\nc: |\n  x: 1\n  x: 2\nd:\n- x: 1\n- x: 2\n\"a:b\": 1\n";
        assert_eq!(read(text.as_bytes()).unwrap().1, []);
        assert_eq!(
            read(br#"{"a": 1, "b": [1.5, null, true]}"#).unwrap().0["b"][0],
            1.5
        );
        assert!(read(b"a: [").is_err());
    }
}

//! What of an object may become part of a path on a machine.

use std::path::{Component, Path};

/// Whether `name` is one name in a directory: no way up, no way down.
#[must_use]
pub fn is_one_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name != "."
        && name != ".."
        && !name.contains(['/', '\0'])
}

/// Whether `path` names something below the directory it is joined to.
#[must_use]
pub fn stays_inside(path: &str) -> bool {
    let mut parts = Path::new(path).components();
    !path.contains('\0')
        && parts
            .clone()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir))
        && parts.any(|c| matches!(c, Component::Normal(_)))
}

/// Whether `key` may be a key of a `ConfigMap` or a `Secret`: upstream's
/// `IsConfigMapKey`.
#[must_use]
pub fn is_a_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 253
        && key != "."
        && !key.starts_with("..")
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_one_step_and_a_path_never_goes_up() {
        for good in ["data", "a.b", "..data", "a_b"] {
            assert!(is_one_name(good), "{good}");
        }
        for bad in ["", ".", "..", "/etc", "a/b", "../..", "a\0b"] {
            assert!(!is_one_name(bad), "{bad:?}");
        }
        for good in ["a", "a/b", "./a", "a/./b", "..data/x"] {
            assert!(stays_inside(good), "{good}");
        }
        for bad in ["", ".", "..", "/a", "a/../../b", "a/..", "../a", "a\0"] {
            assert!(!stays_inside(bad), "{bad:?}");
        }
        for (key, good) in [
            ("a.b-c_D", true),
            ("", false),
            ("a/b", false),
            ("..", false),
            ("..a", false),
            (".", false),
        ] {
            assert_eq!(is_a_key(key), good, "{key:?}");
        }
    }
}

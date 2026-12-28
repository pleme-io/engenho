//! What a container's `image` says when it names Nix closures.
//!
//! ```text
//! nix:/nix/store/…-app
//! nix:x86_64-linux=/nix/store/…-app,aarch64-darwin=/nix/store/…-app
//! ```
//!
//! The first form is one closure and says nothing about where it runs. The
//! second names a build for each kind of machine. Either may end in the tag a
//! chart appends, which means nothing: a store path is its own version.

/// What marks an image as Nix closures.
pub const SCHEME: &str = "nix:";

/// One closure, and the kind of machine it was built for when the image says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Build<'a> {
    /// A Nix system, such as `aarch64-darwin`.
    pub system: Option<&'a str>,
    /// The closure, as written.
    pub path: &'a str,
}

/// The builds `image` names, or `None` when it is no Nix image.
///
/// Nothing is judged here: a path may be nonsense and a system unheard of.
#[must_use]
pub fn builds(image: &str) -> Option<Vec<Build<'_>>> {
    let named = without_tag(image.strip_prefix(SCHEME)?);
    // A store path may hold `=` and a path inside it `,`, so the short form is
    // never taken apart.
    if named.starts_with('/') {
        return Some(vec![Build {
            system: None,
            path: named,
        }]);
    }
    let each = named.split(',').map(|one| match one.split_once('=') {
        Some((system, path)) => Build {
            system: Some(system),
            path,
        },
        None => Build {
            system: None,
            path: one,
        },
    });
    Some(each.collect())
}

fn without_tag(named: &str) -> &str {
    let is_tag = |tag: &str| {
        !tag.is_empty()
            && tag
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    };
    match named.rsplit_once(':') {
        Some((head, tag)) if is_tag(tag) => head,
        _ => named,
    }
}

/// The Nix name of the machine a node calls `arch` and `os` in its
/// `kubernetes.io/arch` and `kubernetes.io/os` labels.
#[must_use]
pub fn system(arch: &str, os: &str) -> String {
    let arch = match arch {
        "amd64" => "x86_64",
        "arm64" => "aarch64",
        other => other,
    };
    format!("{arch}-{os}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build<'a>(system: Option<&'a str>, path: &'a str) -> Build<'a> {
        Build { system, path }
    }

    #[test]
    fn one_closure_is_never_taken_apart() {
        for path in ["/nix/store/a-b", "/nix/store/a-x=y", "/nix/store/a-b/c,d=e"] {
            for tag in ["", ":latest", ":0.1.0"] {
                let image = format!("nix:{path}{tag}");
                assert_eq!(builds(&image), Some(vec![build(None, path)]), "{image}");
            }
        }
        assert_eq!(builds("ghcr.io/x/y:1"), None);
    }

    #[test]
    fn each_kind_of_machine_has_its_own_build() {
        let image = "nix:x86_64-linux=/nix/store/a-x=y,aarch64-darwin=/nix/store/b:latest";
        let expected = vec![
            build(Some("x86_64-linux"), "/nix/store/a-x=y"),
            build(Some("aarch64-darwin"), "/nix/store/b"),
        ];
        assert_eq!(builds(image), Some(expected));
    }

    #[test]
    fn a_node_label_names_the_nix_system() {
        assert_eq!(system("amd64", "linux"), "x86_64-linux");
        assert_eq!(system("arm64", "darwin"), "aarch64-darwin");
        assert_eq!(system("riscv64", "linux"), "riscv64-linux");
    }
}

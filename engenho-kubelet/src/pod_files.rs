//! The files a node keeps for a pod beside its volumes, as upstream's kubelet
//! does: its `/etc/hosts`, and for each container the file it leaves its last
//! words in.

use std::net::IpAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where they are. They are worth nothing once the machine restarts, and
/// neither is a container that was given them.
pub const KEPT_IN: &str = "/run/engenho/pods";

/// The most that is read of a container's last words, upstream's limit.
const LONGEST: usize = 4096;

const HOSTS_HEAD: &str = "# Kubernetes-managed hosts file.\n";
const HOSTS_OF_THE_NODE: &str = "# Kubernetes-managed hosts file (host network).\n";
const HOSTS_ALWAYS: &str = "127.0.0.1\tlocalhost\n\
    ::1\tlocalhost ip6-localhost ip6-loopback\n\
    fe00::0\tip6-localnet\n\
    fe00::0\tip6-mcastprefix\n\
    fe00::1\tip6-allnodes\n\
    fe00::2\tip6-allrouters\n";

/// One entry of `spec.hostAliases`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[allow(missing_docs)]
pub struct HostAlias {
    pub ip: String,
    pub names: Vec<String>,
}

/// Where a container leaves its last words, and whether the end of its log
/// stands in for them when it failed and left none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[allow(missing_docs)]
pub struct LastWords {
    pub path: String,
    pub or_the_log: bool,
}

impl LastWords {
    /// What `container` declares.
    #[must_use]
    pub fn of(container: &Value) -> Self {
        Self {
            path: container["terminationMessagePath"]
                .as_str()
                .filter(|path| !path.is_empty())
                .unwrap_or("/dev/termination-log")
                .to_string(),
            or_the_log: container["terminationMessagePolicy"] == "FallbackToLogsOnError",
        }
    }
}

/// `spec.hostAliases`.
#[must_use]
pub fn aliases_of(pod: &Value) -> Vec<HostAlias> {
    pod.pointer("/spec/hostAliases")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|alias| HostAlias {
            ip: alias["ip"].as_str().unwrap_or_default().to_string(),
            names: alias["hostnames"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|name| name.as_str().map(String::from))
                .collect(),
        })
        .collect()
}

/// The `/etc/hosts` of a pod: with an address of its own, of itself; on its
/// machine's network, its machine's.
#[must_use]
pub fn hosts(own: Option<(IpAddr, &str)>, of_the_node: &str, aliases: &[HostAlias]) -> String {
    let mut out = match own {
        Some((ip, name)) => [HOSTS_HEAD, HOSTS_ALWAYS, &ip.to_string(), "\t", name, "\n"].concat(),
        None => [HOSTS_OF_THE_NODE, of_the_node].concat(),
    };
    if !aliases.is_empty() {
        out.push_str("\n# Entries added by HostAliases.\n");
        for alias in aliases {
            out.push_str(&alias.ip);
            out.push('\t');
            out.push_str(&alias.names.join("\t"));
            out.push('\n');
        }
    }
    out
}

/// The directory of one pod's files.
#[must_use]
pub fn dir_of(kept_in: &Path, uid: &str) -> PathBuf {
    kept_in.join(uid)
}

/// Write a pod's `/etc/hosts` and say where it is.
///
/// # Errors
/// The node's file system refused it.
pub fn write_hosts(dir: &Path, text: &str) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    let at = dir.join("hosts");
    std::fs::write(&at, text)?;
    Ok(at)
}

/// A new, empty file for a container's last words, which any account of the
/// container may write.
///
/// # Errors
/// The node's file system refused it.
pub fn new_last_words(dir: &Path, container: &str) -> std::io::Result<PathBuf> {
    let dir = dir.join("last-words");
    std::fs::create_dir_all(&dir)?;
    let at = dir.join(container);
    std::fs::write(&at, "")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&at, std::fs::Permissions::from_mode(0o666))?;
    }
    Ok(at)
}

/// What `text` says, cut to the end of what upstream keeps.
#[must_use]
pub fn end_of(text: &str) -> String {
    let mut from = text.len().saturating_sub(LONGEST);
    while !text.is_char_boundary(from) {
        from += 1;
    }
    text[from..].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_pod_finds_itself_and_its_aliases_in_its_hosts() {
        let aliases = aliases_of(&json!({ "spec": { "hostAliases": [
            { "ip": "10.1.1.1", "hostnames": ["foo", "bar"] }] } }));
        let own = hosts(Some(("10.0.0.5".parse().unwrap(), "web")), "", &aliases);
        assert!(own.starts_with("# Kubernetes-managed hosts file.\n127.0.0.1\tlocalhost\n"));
        assert!(own.contains("\n10.0.0.5\tweb\n"));
        assert!(own.ends_with("# Entries added by HostAliases.\n10.1.1.1\tfoo\tbar\n"));
        let on_the_node = hosts(None, "10.9.9.9\tnode\n", &[]);
        assert_eq!(
            on_the_node,
            "# Kubernetes-managed hosts file (host network).\n10.9.9.9\tnode\n"
        );
    }

    #[test]
    fn last_words_are_read_from_where_the_container_says() {
        let said = LastWords::of(&json!({ "terminationMessagePath": "/x",
            "terminationMessagePolicy": "FallbackToLogsOnError" }));
        assert_eq!((said.path.as_str(), said.or_the_log), ("/x", true));
        assert_eq!(LastWords::of(&json!({})).path, "/dev/termination-log");
        assert_eq!(end_of(&"é".repeat(4096)).len(), 4096);
    }
}

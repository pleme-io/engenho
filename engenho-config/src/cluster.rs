//! Cluster identity config.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use shikumi::TieredConfig;

use crate::error::ConfigError;

/// The prefix every per-node cluster name carries.
const CLUSTER_PREFIX: &str = "engenho";

/// How many hex chars of the BLAKE3 digest land in the name.
///
/// 8 hex chars = 32 bits. Collision risk across a fleet of even a few
/// thousand nodes is negligible, and it keeps the name short enough to
/// read in a `kubectl config get-contexts` listing.
const HASH_LEN: usize = 8;

/// The node's hostname, reduced to a token the substrate accepts.
///
/// `validate()` below rejects dots and spaces because the cluster name
/// becomes a NATS subject token, a Helm release name and a label value —
/// so a raw hostname like `cid.local` cannot be used directly.
fn node_token(raw: &str) -> String {
    let t: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    // Collapse runs and trim separators so `cid..local` is `cid-local`,
    // not `cid--local`.
    let mut out = String::with_capacity(t.len());
    let mut prev_dash = true; // leading dashes are dropped
    for c in t.chars() {
        if c == '-' {
            if !prev_dash {
                out.push('-');
            }
            prev_dash = true;
        } else {
            out.push(c);
            prev_dash = false;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() { "node".into() } else { out }
}

/// The deterministic per-node cluster name: `engenho-<node>-<hash8>`.
///
/// ── ★ WHY A HASH WHEN THE HOSTNAME IS ALREADY IN THE NAME ────────────
/// Because `node_token` is LOSSY and therefore not injective. It maps
/// every non-alphanumeric byte to `-` and collapses runs, so
/// `cid.example.com` and `cid-example-com` — two genuinely different
/// hosts — both reduce to `cid-example-com`. The digest is taken over
/// the RAW hostname, so it restores the distinction the sanitizer
/// destroys. Without it, "named after the node" would be a name that
/// two nodes can share.
///
/// Deterministic by construction: same host ⇒ same name, across
/// reboots, reinstalls and rebuilds, with no state to persist. That is
/// what lets kubectl / k9s / flux contexts stay valid without anything
/// tracking them.
#[must_use]
pub fn default_cluster_name() -> String {
    // THE SINGLE HOSTNAME SOURCE — see `crate::discovery::detected_node_name`.
    // Reading the host a second way here would let a node's `Node` object and
    // its cluster name disagree about which machine this is.
    let raw = crate::discovery::detected_node_name().unwrap_or_else(|| "node".into());
    cluster_name_for_host(&raw)
}

/// [`default_cluster_name`] against an explicit hostname — the testable
/// half, kept separate so the naming rule is provable without depending
/// on whatever machine the suite runs on.
#[must_use]
pub fn cluster_name_for_host(raw: &str) -> String {
    let token = node_token(raw);
    let digest = blake3::hash(raw.trim().to_ascii_lowercase().as_bytes());
    let hash = &digest.to_hex()[..HASH_LEN];
    format!("{CLUSTER_PREFIX}-{token}-{hash}")
}

/// Cluster identity — name + region.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    /// Cluster name (e.g. "rio", "engenho-local"). Used as the
    /// teia subject namespace + Helm release name + per-resource
    /// labels.
    pub name: String,
    /// Cloud region or homelab location identifier.
    pub region: String,
    /// Membership of a cluster several nodes share. Absent, the node is its
    /// own cluster: the per-host name, a CA minted under its data dir, raft
    /// node id 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared: Option<SharedCluster>,
}

/// The identity a node holds as one member of a shared cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SharedCluster {
    /// The cluster's name, the same on every member.
    pub name: String,
    /// The cluster CA certificate every member serves under. Absent on a
    /// machine that joins with a claim, which is told it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_path: Option<PathBuf>,
    /// The cluster CA private key. Absent on a machine that joins with a
    /// claim, which never holds it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_key_path: Option<PathBuf>,
    /// A file with one claim, `name.secret`: how a machine joins without the
    /// CA key. It is read once, to join.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_path: Option<PathBuf>,
    /// This node's ed25519 identity key (PKCS#8 PEM), minted there when absent.
    pub identity_key_path: PathBuf,
    /// Mesh addresses of members to join through. Empty, this node forms the
    /// cluster; otherwise a fresh node joins it as a learner.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seeds: Vec<SocketAddr>,
    /// The most members that vote: 1, 3 or 5. Fewer do while there are fewer;
    /// the rest hold the same history and follow.
    #[serde(default = "SharedCluster::default_seats")]
    pub seats: u8,
    /// The machine whose place this one takes, by its node name. It is asked
    /// to go once this one is ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
}

impl SharedCluster {
    /// Three: any one of them may be lost.
    #[must_use]
    pub const fn default_seats() -> u8 {
        3
    }

    /// Validate the block.
    ///
    /// # Errors
    ///
    /// [`ConfigError::InvalidField`] for an invalid name or a path that is
    /// not absolute.
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_name("cluster.shared.name", &self.name)?;
        for (field, path) in [
            ("cluster.shared.ca_cert_path", self.ca_cert_path.as_ref()),
            ("cluster.shared.ca_key_path", self.ca_key_path.as_ref()),
            ("cluster.shared.claim_path", self.claim_path.as_ref()),
            (
                "cluster.shared.identity_key_path",
                Some(&self.identity_key_path),
            ),
        ] {
            path.map_or(Ok(()), |path| absolute(field, path))?;
        }
        let refused = |field: &str, reason: &str| {
            Err(ConfigError::InvalidField {
                field: field.into(),
                reason: reason.into(),
            })
        };
        if ![1, 3, 5].contains(&self.seats) {
            return refused("cluster.shared.seats", "a system has 1, 3 or 5 seats");
        }
        match (&self.ca_cert_path, &self.ca_key_path, &self.claim_path) {
            (Some(_), Some(_), None) => {}
            (None, None, Some(_)) if self.seeds.is_empty() => {
                return refused(
                    "cluster.shared.seeds",
                    "a claim is shown to a member, and no member is named",
                );
            }
            (None, None, Some(_)) => {}
            _ => {
                return refused(
                    "cluster.shared",
                    "a member has ca_cert_path and ca_key_path, or claim_path alone",
                );
            }
        }
        Ok(())
    }
}

fn absolute(field: &str, path: &Path) -> Result<(), ConfigError> {
    if path.is_absolute() {
        Ok(())
    } else {
        Err(ConfigError::InvalidField {
            field: field.into(),
            reason: format!("{} is not an absolute path", path.display()),
        })
    }
}

fn validate_name(field: &str, name: &str) -> Result<(), ConfigError> {
    if name.is_empty() {
        return Err(ConfigError::InvalidField {
            field: field.into(),
            reason: "cluster name cannot be empty".into(),
        });
    }
    if name.contains('.') || name.contains(' ') {
        return Err(ConfigError::InvalidField {
            field: field.into(),
            reason: format!("cluster name '{name}' contains invalid chars (.,space)"),
        });
    }
    Ok(())
}

impl TieredConfig for ClusterConfig {
    fn bare() -> Self {
        Self {
            name: String::new(),
            region: String::new(),
            shared: None,
        }
    }

    fn prescribed_default() -> Self {
        Self {
            // Per-node by DEFAULT — see `default_cluster_name`. Every node
            // gets its own engenho without configuring anything, and two
            // nodes never collide. Override with `ENGENHO__CLUSTER__NAME`
            // or the file tier when a shared name is genuinely wanted.
            name: default_cluster_name(),
            region: "homelab".into(),
            shared: None,
        }
    }

    fn extend(self, base: &Self) -> Self {
        Self {
            name: if self.name.is_empty() {
                base.name.clone()
            } else {
                self.name
            },
            region: if self.region.is_empty() {
                base.region.clone()
            } else {
                self.region
            },
            shared: self.shared.or_else(|| base.shared.clone()),
        }
    }
}

impl ClusterConfig {
    /// Validate the cluster config.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidField`] if name is empty or
    /// contains dots/spaces (the substrate uses cluster name in
    /// NATS subjects which require alphanumeric tokens).
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_name("cluster.name", &self.name)?;
        self.shared.as_ref().map_or(Ok(()), SharedCluster::validate)
    }

    /// The name the cluster answers to: the shared cluster's when this node
    /// is a member of one, else `name`.
    #[must_use]
    pub fn effective_name(&self) -> &str {
        self.shared
            .as_ref()
            .map_or(&self.name, |shared| &shared.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ★ THE GENERATED NAME MUST SURVIVE THE VALIDATOR.
    ///
    /// `validate()` rejects dots and spaces because the name becomes a
    /// NATS subject token, a Helm release name and a label value. A
    /// hostname like `cid.local` or `My Mac` would fail all three, so the
    /// sanitizer is not cosmetic — it is what makes a default derived
    /// from an arbitrary hostname legal at all.
    #[test]
    fn generated_names_validate_for_hostile_hostnames() {
        for raw in [
            "cid",
            "cid.local",
            "CID.Local",
            "my mac.lan",
            "..--..",
            "",
            "host_with_underscores.example.com",
        ] {
            let cfg = ClusterConfig {
                name: cluster_name_for_host(raw),
                region: "homelab".into(),
                shared: None,
            };
            cfg.validate()
                .unwrap_or_else(|e| panic!("{raw:?} produced an invalid name {:?}: {e}", cfg.name));
        }
    }

    /// Same host, same name — across reboots, reinstalls, rebuilds. This
    /// is what lets a kubectl/k9s/flux context stay valid with nothing
    /// persisting it.
    #[test]
    fn naming_is_deterministic() {
        assert_eq!(cluster_name_for_host("cid"), cluster_name_for_host("cid"));
        assert_eq!(
            cluster_name_for_host("cid.local"),
            cluster_name_for_host("CID.Local"),
            "case and host are normalized together, so the name is stable"
        );
    }

    /// ★ THE REASON THE HASH EXISTS, as an executable fact.
    ///
    /// `node_token` is lossy: both of these sanitize to `cid-example-com`.
    /// Without the digest over the RAW hostname, two different machines
    /// would claim the same cluster name — and "named after the node"
    /// would be false precisely when it matters.
    #[test]
    fn hosts_that_sanitize_alike_still_get_distinct_names() {
        let a = cluster_name_for_host("cid.example.com");
        let b = cluster_name_for_host("cid-example-com");
        assert!(a.starts_with("engenho-cid-example-com-"), "{a}");
        assert!(b.starts_with("engenho-cid-example-com-"), "{b}");
        assert_ne!(a, b, "the digest must restore what the sanitizer lost");
    }

    #[test]
    fn node_token_collapses_and_trims_separators() {
        assert_eq!(node_token("cid..local"), "cid-local");
        assert_eq!(node_token("--cid--"), "cid");
        assert_eq!(node_token(""), "node");
    }

    #[test]
    fn prescribed_default_validates() {
        ClusterConfig::prescribed_default().validate().unwrap();
    }

    #[test]
    fn bare_fails_validation() {
        assert!(ClusterConfig::bare().validate().is_err());
    }

    #[test]
    fn name_with_dot_rejected() {
        let cfg = ClusterConfig {
            name: "rio.example".into(),
            region: "x".into(),
            shared: None,
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn extend_fills_empty_fields_from_base() {
        let overlay = ClusterConfig {
            name: "myname".into(),
            region: String::new(),
            shared: None,
        };
        let base = ClusterConfig::prescribed_default();
        let merged = overlay.extend(&base);
        assert_eq!(merged.name, "myname");
        assert_eq!(merged.region, "homelab");
    }
}

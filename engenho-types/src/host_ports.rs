//! The ports of its machine that a pod asks for.

use serde_json::Value;

/// One port of the machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostPort {
    /// The address it is taken on; empty is every one.
    pub ip: String,
    /// `TCP`, `UDP` or `SCTP`.
    pub protocol: String,
    /// The port.
    pub port: i64,
}

impl HostPort {
    /// Whether the two cannot be held at once.
    #[must_use]
    pub fn meets(&self, other: &Self) -> bool {
        let every = |ip: &str| matches!(ip, "" | "0.0.0.0" | "::");
        self.port == other.port
            && self.protocol == other.protocol
            && (self.ip == other.ip || every(&self.ip) || every(&other.ip))
    }
}

/// What the containers of `pod` ask for.
#[must_use]
pub fn wanted(pod: &Value) -> Vec<HostPort> {
    let of = |list: &str| pod["spec"][list].as_array().into_iter().flatten();
    of("containers")
        .chain(of("initContainers"))
        .flat_map(|container| container["ports"].as_array().into_iter().flatten())
        .filter_map(|port| {
            let text = |field: &str| port[field].as_str().unwrap_or_default();
            Some(HostPort {
                ip: text("hostIP").to_owned(),
                protocol: match text("protocol") {
                    "" => "TCP".to_owned(),
                    said => said.to_ascii_uppercase(),
                },
                port: port["hostPort"].as_i64().filter(|n| *n > 0)?,
            })
        })
        .collect()
}

/// Whether any of `these` is taken by one of `those`.
#[must_use]
pub fn clash(these: &[HostPort], those: &[HostPort]) -> bool {
    these.iter().any(|a| those.iter().any(|b| a.meets(b)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_port_is_taken_on_its_address_or_on_all() {
        let of = |ip: &str, protocol: &str| {
            wanted(&json!({ "spec": { "containers": [{ "ports": [
                { "containerPort": 1 },
                { "hostPort": 80, "hostIP": ip, "protocol": protocol }] }] } }))
        };
        assert_eq!(of("", "TCP").len(), 1);
        assert!(clash(&of("127.0.0.1", "TCP"), &of("0.0.0.0", "TCP")));
        assert!(clash(&of("127.0.0.1", "TCP"), &of("127.0.0.1", "TCP")));
        assert!(!clash(&of("127.0.0.1", "TCP"), &of("127.0.0.2", "TCP")));
        assert!(!clash(&of("", "TCP"), &of("", "UDP")));
    }
}

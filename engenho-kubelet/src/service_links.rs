//! The variables that tell a container of the Services of its namespace, as
//! upstream's kubelet sets them unless the pod says `enableServiceLinks: false`.

use std::collections::BTreeMap;

use serde_json::Value;

/// The place in a pod's sources where these are kept.
pub const LINKS: (&str, &str) = ("ServiceLinks", "");

fn as_variable(name: &str) -> String {
    name.to_ascii_uppercase().replace(['-', '.'], "_")
}

/// What `services` tell a container. One with no address tells nothing.
pub fn of<'a>(services: impl Iterator<Item = &'a Value>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for service in services {
        let spec = &service["spec"];
        let (Some(name), Some(ip)) = (
            service["metadata"]["name"].as_str(),
            spec["clusterIP"].as_str(),
        ) else {
            continue;
        };
        if ip.is_empty() || ip == "None" {
            continue;
        }
        let prefix = as_variable(name);
        let mut say = |rest: &str, value: String| {
            out.insert([prefix.as_str(), rest].concat(), value);
        };
        say("_SERVICE_HOST", ip.to_string());
        for (at, port) in spec["ports"].as_array().into_iter().flatten().enumerate() {
            let Some(number) = port["port"].as_u64() else {
                continue;
            };
            let protocol = port["protocol"].as_str().unwrap_or("TCP");
            let lower = protocol.to_ascii_lowercase();
            let address = format!("{lower}://{ip}:{number}");
            if at == 0 {
                say("_SERVICE_PORT", number.to_string());
                say("_PORT", address.clone());
            }
            if let Some(named) = port["name"].as_str().filter(|n| !n.is_empty()) {
                let named = ["_SERVICE_PORT_", &as_variable(named)].concat();
                say(&named, number.to_string());
            }
            let this = format!("_PORT_{number}_{}", protocol.to_ascii_uppercase());
            say(&this, address);
            say(&[&this, "_PROTO"].concat(), lower);
            say(&[&this, "_PORT"].concat(), number.to_string());
            say(&[&this, "_ADDR"].concat(), ip.to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_container_is_told_of_the_services_beside_it() {
        let web = json!({ "metadata": { "name": "redis-main" }, "spec": { "clusterIP": "10.0.0.11",
            "ports": [{ "port": 6379, "name": "db", "protocol": "TCP" }] } });
        let headless = json!({ "metadata": { "name": "h" }, "spec": { "clusterIP": "None" } });
        let told = of([&web, &headless].into_iter());
        assert_eq!(told["REDIS_MAIN_SERVICE_HOST"], "10.0.0.11");
        assert_eq!(told["REDIS_MAIN_SERVICE_PORT"], "6379");
        assert_eq!(told["REDIS_MAIN_SERVICE_PORT_DB"], "6379");
        assert_eq!(told["REDIS_MAIN_PORT"], "tcp://10.0.0.11:6379");
        assert_eq!(told["REDIS_MAIN_PORT_6379_TCP_ADDR"], "10.0.0.11");
        assert!(told.keys().all(|k| k.starts_with("REDIS_MAIN_")));
    }
}

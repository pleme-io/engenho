//! The network of a native pod, made by the CNI plugins of the machine.
//!
//! engenho runs the chain the machine's own configuration names, in a network
//! namespace it made. What the chain said, and what it was asked, stays in a
//! file by the pod's uid: the same plugins, asked the same way, take away what
//! they made, whatever the configuration says by then.

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use engenho_cni::exec::{CniCommand, CniEnv, Sandbox, plan, run_chain, with_prev_result};
use engenho_cni::{CniResult, NetworkConfigList, load_conflist_dir};

use crate::backend::PodIdentity;
use crate::pod_link::LinkError;

const DOING: &str = "have the plugins of the machine link the pod";
const TAKING: &str = "have the plugins of the machine take a pod's link away";

/// What the plugins were asked for a pod, and what they said.
#[derive(serde::Serialize, serde::Deserialize)]
struct Asked {
    network: NetworkConfigList,
    args: BTreeMap<String, String>,
    said: Option<CniResult>,
}

impl Asked {
    fn address(&self) -> Option<Ipv4Addr> {
        self.said.as_ref()?.pod_ip()?.parse().ok()
    }
}

/// The plugins of this machine.
pub struct Plugins {
    /// Where the configuration is; the first file that can be read is it.
    pub configured_in: PathBuf,
    /// Where the plugins are.
    pub found_in: Vec<PathBuf>,
    /// Where what was asked for each pod is kept.
    pub records: PathBuf,
    /// What runs a plugin.
    pub runs: Arc<dyn CniEnv>,
}

fn refused<E: std::fmt::Display>(doing: &'static str) -> impl FnOnce(E) -> LinkError {
    move |why| LinkError::Refused {
        doing,
        why: why.to_string(),
    }
}

impl Plugins {
    fn record(&self, pod: &str) -> PathBuf {
        self.records.join(pod)
    }

    fn read(&self, pod: &str) -> Result<Option<Asked>, LinkError> {
        match std::fs::read(self.record(pod)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(refused(TAKING)),
            Err(why) if why.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(why) => Err(refused(TAKING)(why)),
        }
    }

    fn write(&self, pod: &str, asked: &Asked) -> Result<(), LinkError> {
        let bytes = serde_json::to_vec(asked).map_err(refused(DOING))?;
        std::fs::create_dir_all(&self.records).map_err(refused(DOING))?;
        let beside = self.records.join([".", pod].concat());
        std::fs::write(&beside, bytes).map_err(refused(DOING))?;
        std::fs::rename(&beside, self.record(pod)).map_err(refused(DOING))
    }

    fn network(&self) -> Result<NetworkConfigList, LinkError> {
        let (network, skipped) = load_conflist_dir(&self.configured_in).map_err(refused(DOING))?;
        network.ok_or_else(|| LinkError::NoPlugin {
            place: self.configured_in.display().to_string(),
            skipped: skipped.iter().map(|(_, why)| why.to_string()).collect(),
        })
    }

    fn sandbox(pod: &str, namespace: &Path, args: &BTreeMap<String, String>) -> Sandbox {
        Sandbox {
            container_id: pod.to_owned(),
            netns: namespace.display().to_string(),
            ifname: "eth0".to_owned(),
            args: args.clone(),
        }
    }

    /// The address `pod` was given, if it was.
    #[must_use]
    pub fn address(&self, pod: &str) -> Option<Ipv4Addr> {
        self.read(pod).ok()??.address()
    }

    /// Every pod the plugins were asked for.
    ///
    /// # Errors
    ///
    /// The directory that could not be read.
    pub fn known(&self) -> Result<BTreeSet<String>, LinkError> {
        match std::fs::read_dir(&self.records) {
            Ok(files) => files
                .map(|file| file.map(|file| file.file_name().to_string_lossy().into_owned()))
                .filter(|name| !name.as_ref().is_ok_and(|name| name.starts_with('.')))
                .collect::<Result<_, _>>()
                .map_err(refused(TAKING)),
            Err(why) if why.kind() == std::io::ErrorKind::NotFound => Ok(BTreeSet::new()),
            Err(why) => Err(refused(TAKING)(why)),
        }
    }

    /// Whether there is anything to ask for a pod.
    ///
    /// # Errors
    ///
    /// [`LinkError::NoPlugin`] when no file says how.
    pub fn ready(&self) -> Result<(), LinkError> {
        self.network().map(|_| ())
    }

    /// Have the plugins link `pod`, whose network is `namespace`.
    ///
    /// # Errors
    ///
    /// The plugin that refused, or that no file says how.
    pub async fn add(&self, pod: &PodIdentity, namespace: &Path) -> Result<Ipv4Addr, LinkError> {
        self.del(&pod.uid, None).await?;
        let args = BTreeMap::from(
            [
                ("K8S_POD_NAMESPACE", &pod.namespace),
                ("K8S_POD_NAME", &pod.name),
                ("K8S_POD_UID", &pod.uid),
                ("K8S_POD_INFRA_CONTAINER_ID", &pod.uid),
            ]
            .map(|(key, value)| (key.to_owned(), value.clone())),
        );
        let mut asked = Asked {
            network: self.network()?,
            args,
            said: None,
        };
        self.write(&pod.uid, &asked)?;
        let sandbox = Self::sandbox(&pod.uid, namespace, &asked.args);
        let chain = plan(&asked.network, &sandbox, CniCommand::Add, &self.found_in);
        asked.said = run_chain(&*self.runs, &chain)
            .await
            .map_err(refused(DOING))?;
        let address = asked
            .address()
            .ok_or_else(|| refused(DOING)("they gave it no IPv4 address"))?;
        self.write(&pod.uid, &asked)?;
        Ok(address)
    }

    /// Have the plugins take away what they made for `pod`, if they were ever
    /// asked. `namespace` is its network, while that is there.
    ///
    /// # Errors
    ///
    /// The plugin that refused; what was asked is kept for the next try.
    pub async fn del(&self, pod: &str, namespace: Option<&Path>) -> Result<(), LinkError> {
        let Some(asked) = self.read(pod)? else {
            return Ok(());
        };
        let sandbox = Self::sandbox(pod, namespace.unwrap_or(Path::new("")), &asked.args);
        let mut chain = plan(&asked.network, &sandbox, CniCommand::Del, &self.found_in);
        if let Some(said) = &asked.said {
            for invocation in &mut chain.invocations {
                with_prev_result(invocation, said);
            }
        }
        run_chain(&*self.runs, &chain)
            .await
            .map_err(refused(TAKING))?;
        std::fs::remove_file(self.record(pod)).map_err(refused(TAKING))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engenho_cni::exec::{CniInstall, CniInvocation, ExecError};
    use std::sync::Mutex;

    /// Plugins that write down what they are asked.
    #[derive(Default)]
    struct Told {
        asked: Mutex<Vec<(String, String, String, bool)>>,
        refuses: Mutex<Option<&'static str>>,
    }

    #[async_trait::async_trait]
    impl CniEnv for Told {
        fn install(&self) -> CniInstall {
            CniInstall::Invoked
        }

        async fn invoke(&self, asked: &CniInvocation) -> Result<Vec<u8>, ExecError> {
            let of = |key: &str| asked.env.get(key).cloned().unwrap_or_default();
            let command = of("CNI_COMMAND");
            self.asked.lock().expect("a lock").push((
                command.clone(),
                asked.plugin_type.clone(),
                of("CNI_NETNS"),
                asked.stdin.get("prevResult").is_some(),
            ));
            if *self.refuses.lock().expect("a lock") == Some(command.as_str()) {
                return Err(ExecError::NotInvocable {
                    reason: "told to".into(),
                });
            }
            Ok(if command == "ADD" {
                br#"{"cniVersion":"1.0.0","interfaces":[{"name":"eth0","sandbox":"/n"}],
                     "ips":[{"address":"10.9.0.7/24","interface":0}]}"#
                    .to_vec()
            } else {
                Vec::new()
            })
        }
    }

    fn pod(uid: &str) -> PodIdentity {
        PodIdentity {
            namespace: "shop".into(),
            name: "web".into(),
            uid: uid.into(),
            ..PodIdentity::default()
        }
    }

    fn plugins(dir: &Path, told: &Arc<Told>) -> Plugins {
        let configured_in = dir.join("net.d");
        std::fs::create_dir_all(&configured_in).expect("a directory");
        Plugins {
            configured_in,
            found_in: vec![dir.join("bin")],
            records: dir.join("links"),
            runs: told.clone(),
        }
    }

    fn configure(plugins: &Plugins, chain: &str) {
        let text = [
            r#"{"cniVersion":"1.0.0","name":"n","plugins":["#,
            chain,
            "]}",
        ]
        .concat();
        std::fs::write(plugins.configured_in.join("10-n.conflist"), text).expect("written");
    }

    #[tokio::test]
    async fn the_plugins_that_made_a_link_take_it_away() {
        let dir = tempfile::tempdir().expect("a directory");
        let told = Arc::new(Told::default());
        let plugins = plugins(dir.path(), &told);
        assert!(plugins.known().expect("known").is_empty());

        configure(&plugins, r#"{"type":"bridge"},{"type":"portmap"}"#);
        let address = plugins.add(&pod("a"), Path::new("/n")).await;
        let given = Ipv4Addr::new(10, 9, 0, 7);
        assert_eq!(address.expect("linked"), given);
        assert_eq!(plugins.address("a"), Some(given));
        assert_eq!(plugins.known().expect("known").len(), 1);

        configure(&plugins, r#"{"type":"another"}"#);
        *told.refuses.lock().expect("a lock") = Some("DEL");
        assert!(plugins.del("a", Some(Path::new("/n"))).await.is_err());
        assert_eq!(plugins.address("a"), Some(given), "kept for the next try");
        *told.refuses.lock().expect("a lock") = None;
        plugins.del("a", None).await.expect("taken");
        assert!(plugins.known().expect("known").is_empty());

        let row = |command: &str, plugin: &str, at: &str, prev| {
            (command.to_owned(), plugin.to_owned(), at.to_owned(), prev)
        };
        assert_eq!(
            *told.asked.lock().expect("a lock"),
            [
                row("ADD", "bridge", "/n", false),
                row("ADD", "portmap", "/n", true),
                row("DEL", "portmap", "/n", true),
                row("DEL", "portmap", "", true),
                row("DEL", "bridge", "", true),
            ]
        );
    }

    #[tokio::test]
    async fn a_pod_is_refused_where_no_file_says_how_and_what_failed_is_taken_first() {
        let dir = tempfile::tempdir().expect("a directory");
        let told = Arc::new(Told::default());
        let plugins = plugins(dir.path(), &told);
        let none = plugins.add(&pod("a"), Path::new("/n")).await;
        assert!(matches!(none, Err(LinkError::NoPlugin { .. })), "{none:?}");
        assert!(plugins.known().expect("known").is_empty());

        configure(&plugins, r#"{"type":"bridge"}"#);
        *told.refuses.lock().expect("a lock") = Some("ADD");
        assert!(plugins.add(&pod("a"), Path::new("/n")).await.is_err());
        assert_eq!(plugins.address("a"), None);
        *told.refuses.lock().expect("a lock") = None;
        plugins
            .add(&pod("a"), Path::new("/n"))
            .await
            .expect("linked");
        let commands: Vec<String> = told
            .asked
            .lock()
            .expect("a lock")
            .iter()
            .map(|(command, ..)| command.clone())
            .collect();
        assert_eq!(commands, ["ADD", "DEL", "ADD"]);
    }
}

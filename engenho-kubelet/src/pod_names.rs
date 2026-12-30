//! Whom a native pod with a network of its own asks for a name.
//!
//! Such a pod has a resolv.conf of its own, kept in one file by its uid, and
//! none of the host's sockets that answer names: what they ask leaves from the
//! network of the machine, where nothing holds the pod.

use std::collections::BTreeSet;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};

use crate::backend::ContainerSpec;
use crate::pod_link::PodLink;
use crate::pod_sandbox::{PodDnsConfig, SystemNames, resolver_of};

const RESOLV_CONF: &str = "/etc/resolv.conf";

/// How the pods of this node are told whom to ask.
#[derive(Clone, Debug)]
pub struct PodNames {
    /// Where the files are.
    pub dir: PathBuf,
    /// What answers the names of the system, where something does.
    pub system: Option<SystemNames>,
    /// Whether a pod is told of anybody it did not name itself.
    pub told: bool,
}

impl PodNames {
    /// The resolver of the pod of `spec`, on a node with the one `host` says.
    fn resolver(&self, spec: &ContainerSpec, host: &str) -> PodDnsConfig {
        if !self.told {
            return spec.sandbox.dns.clone();
        }
        resolver_of(
            &spec.pod.namespace,
            &spec.sandbox,
            spec.confinement.host_network,
            host,
            self.system.as_ref(),
        )
        .unwrap_or_else(|| PodDnsConfig::from_resolv_conf(host))
    }

    fn file(&self, pod: &str) -> PathBuf {
        self.dir.join(pod)
    }

    /// Write what the pod of `spec` reads.
    ///
    /// # Errors
    ///
    /// What the file system said.
    pub fn tell(&self, spec: &ContainerSpec) -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;

        let host = std::fs::read_to_string(RESOLV_CONF).unwrap_or_default();
        std::fs::create_dir_all(&self.dir)?;
        let file = self.file(&spec.pod.uid);
        std::fs::write(&file, self.resolver(spec, &host).to_resolv_conf())?;
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644))
    }

    /// Take the files of every pod that is not in `pods`.
    ///
    /// # Errors
    ///
    /// What the file system said.
    pub fn keep_only(&self, pods: &BTreeSet<String>) -> std::io::Result<()> {
        let files = match std::fs::read_dir(&self.dir) {
            Ok(files) => files,
            Err(why) if why.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(why) => return Err(why),
        };
        for file in files {
            let file = file?;
            if !file
                .file_name()
                .to_str()
                .is_some_and(|uid| pods.contains(uid))
            {
                std::fs::remove_file(file.path())?;
            }
        }
        Ok(())
    }

    /// What a process of `pod` goes into. `sockets` are the host's that
    /// answer names.
    ///
    /// # Errors
    ///
    /// The network that could not be opened.
    pub fn room(&self, pod: &str, link: &PodLink, sockets: &[String]) -> std::io::Result<Room> {
        let file = self.file(pod);
        if !Path::new(RESOLV_CONF).exists() {
            tracing::warn!(%pod, "this machine has no /etc/resolv.conf, so its pods have none either");
        }
        let there = file.exists() && Path::new(RESOLV_CONF).exists();
        Ok(Room {
            network: std::fs::File::open(&link.namespace)?,
            resolver: there
                .then(|| CString::new(file.as_os_str().as_bytes()))
                .transpose()?,
            shut: sockets
                .iter()
                .filter(|path| Path::new(path).is_dir())
                .map(|path| CString::new(path.as_str()))
                .collect::<Result<_, _>>()?,
        })
    }
}

/// What a process of a pod with a network of its own goes into before it runs.
#[derive(Debug)]
pub struct Room {
    network: std::fs::File,
    resolver: Option<CString>,
    shut: Vec<CString>,
}

impl Room {
    /// Go in. Runs between fork and exec, so it allocates nothing.
    ///
    /// # Errors
    ///
    /// What the kernel said.
    #[cfg(target_os = "linux")]
    #[allow(unsafe_code)]
    pub fn enter(&self) -> std::io::Result<()> {
        use rustix::mount::{MountFlags, mount, mount_bind, mount_remount};
        use rustix::thread::{LinkNameSpaceType, UnshareFlags};
        use std::os::fd::AsFd as _;

        rustix::thread::move_into_link_name_space(
            self.network.as_fd(),
            Some(LinkNameSpaceType::Network),
        )?;
        unsafe { rustix::thread::unshare_unsafe(UnshareFlags::NEWNS)? };
        crate::private_mounts::HostMounts::Followed.apply()?;
        if let Some(resolver) = &self.resolver {
            let at = c"/etc/resolv.conf";
            mount_bind(resolver.as_c_str(), at)?;
            mount_remount(at, MountFlags::BIND | MountFlags::RDONLY, c"")?;
        }
        for path in &self.shut {
            mount(
                c"tmpfs",
                path.as_c_str(),
                c"tmpfs",
                MountFlags::RDONLY | MountFlags::NOSUID | MountFlags::NODEV | MountFlags::NOEXEC,
                c"mode=000,size=4k",
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pod_sandbox::PodSandboxSpec;
    use serde_json::json;

    fn spec(pod: serde_json::Value) -> ContainerSpec {
        let mut spec = ContainerSpec {
            sandbox: PodSandboxSpec::of_pod(&json!({ "spec": pod })),
            ..ContainerSpec::default()
        };
        spec.pod.uid = "a".into();
        spec.pod.namespace = "shop".into();
        spec
    }

    fn names(dir: &Path, told: bool) -> PodNames {
        PodNames {
            dir: dir.into(),
            system: Some(SystemNames {
                server: "169.254.20.10".parse().expect("an address"),
                domain: "cluster.local".into(),
            }),
            told,
        }
    }

    #[test]
    fn a_pod_is_told_the_system_or_nobody_and_always_whom_it_named() {
        let host = "nameserver 10.0.0.2\n";
        let named = json!({"dnsConfig": {"nameservers": ["10.1.1.1"]}});
        let said = |told, pod| {
            names(Path::new("/x"), told)
                .resolver(&spec(pod), host)
                .to_resolv_conf()
        };
        assert_eq!(
            said(true, json!({})),
            "search shop.svc.cluster.local svc.cluster.local cluster.local\n\
             nameserver 169.254.20.10\noptions ndots:5\n"
        );
        assert_eq!(said(true, json!({"dnsPolicy": "Default"})), host);
        assert_eq!(said(false, json!({})), "");
        assert_eq!(said(false, named), "nameserver 10.1.1.1\n");
    }

    #[test]
    fn the_file_of_a_pod_goes_with_it() {
        let dir = tempfile::tempdir().expect("a directory");
        let names = names(&dir.path().join("names"), true);
        let of = |pods: &[&str]| pods.iter().map(|uid| (*uid).to_owned()).collect();
        names.keep_only(&of(&[])).expect("no directory yet");
        names.tell(&spec(json!({}))).expect("written");
        names.keep_only(&of(&["a", "b"])).expect("swept");
        assert!(names.file("a").exists());
        names.keep_only(&of(&["b"])).expect("swept");
        assert!(!names.file("a").exists());
    }
}

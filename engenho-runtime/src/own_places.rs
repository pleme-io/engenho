//! What on this machine is engenho's own, and what it lets pods have of the
//! host's files.

use std::path::{Path, PathBuf};

use engenho_config::UnheldMounts;
use engenho_kubelet::pod_volume::HostPathPolicy;

use crate::boot_config::{BootConfig, SystemKey};
use crate::error::RuntimeError;
use crate::layout::Area;

/// Where engenho is configured by its own module.
const CONFIGURED_IN: &str = "/etc/engenho";

/// Written when a data directory begins with an engenho that refuses a mount
/// it cannot hold still.
const HOLDS_MOUNTS: &str = "holds-mounts-from-the-beginning";

fn record(data_dir: &Path) -> PathBuf {
    Area::Control.path(data_dir).join(HOLDS_MOUNTS)
}

/// Write down that this node has its rules from the beginning, when it begins
/// now: nothing was ever stored or run here.
pub(crate) fn begins(data_dir: &Path) -> Result<(), RuntimeError> {
    let ran = Area::ALL
        .iter()
        .filter(|area| **area == Area::Store || area.node_local())
        .any(|area| area.path(data_dir).exists());
    let record = record(data_dir);
    if ran || record.exists() {
        return Ok(());
    }
    let failed = |e: std::io::Error| RuntimeError::Identity {
        path: record.clone(),
        reason: e.to_string(),
    };
    std::fs::create_dir_all(Area::Control.path(data_dir)).map_err(failed)?;
    std::fs::write(&record, b"").map_err(failed)
}

/// What this node does with a mount it cannot hold still.
pub(crate) fn unheld_mounts(boot: &BootConfig) -> UnheldMounts {
    let does = boot.unheld_mounts.on(record(&boot.data_dir).exists());
    if boot.unheld_mounts == UnheldMounts::Auto && does == UnheldMounts::ByPath {
        tracing::warn!(
            "this node ran before engenho refused a mount it cannot hold still; where engenho is \
             not root on Linux, a subPath and a permitted hostPath are mounted by path, and a pod \
             may lead them elsewhere. runtime.unheld_mounts: refuse ends that"
        );
    }
    does
}

/// The host paths a pod may name. Never one that holds what engenho obeys or
/// keeps secret, or that a directory of it is in, whatever is allowed: what is
/// in the folder of declared files is applied as an administrator's.
pub(crate) fn host_paths(boot: &BootConfig) -> HostPathPolicy {
    let said = [
        &boot.kubeconfig_publish_path,
        &boot.remote_kubeconfig_publish_path,
    ];
    let mut own = vec![
        boot.data_dir.clone(),
        boot.node_manifests_dir.clone(),
        CONFIGURED_IN.into(),
    ];
    own.extend(said.iter().filter(|p| !p.is_empty()).map(PathBuf::from));
    own.extend(boot.copies.iter().map(|copies| copies.to.clone()));
    if let Some(shared) = boot.membership.shared() {
        own.push(shared.identity_key.clone());
        match &shared.key {
            SystemKey::Held { ca_key, .. } => own.push(ca_key.clone()),
            SystemKey::Elsewhere { claim } => own.push(claim.clone()),
        }
    }
    own.retain(|path| path.is_absolute());
    HostPathPolicy::allowing(boot.host_path_allowlist.clone())
        .never(own)
        // A CSI driver is a pod that has its socket and its mounts here.
        .but([Area::Plugins, Area::Pods].map(|area| area.path(&boot.data_dir)))
        .but_of_a_volume(Area::LocalPath.path(&boot.data_dir))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_that_begins_now_refuses_and_one_that_ran_goes_on_by_path() {
        let at = tempfile::tempdir().unwrap();
        let (new, old) = (at.path().join("new"), at.path().join("old"));
        std::fs::create_dir_all(old.join("volumes")).unwrap();
        for _ in 0..2 {
            begins(&new).unwrap();
            begins(&old).unwrap();
            std::fs::create_dir_all(new.join("store")).unwrap();
            let on = |dir: &Path| UnheldMounts::Auto.on(record(dir).exists());
            assert_eq!(on(&new), UnheldMounts::Refuse);
            assert_eq!(on(&old), UnheldMounts::ByPath);
        }
    }
}

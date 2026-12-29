//! Which system this machine belongs to: one, or none.
//!
//! It is written beside its key once it is in. A machine is let into another
//! system only after the one it is in has let it go and it has stopped every
//! pod; then what it held of the old one is set aside, so no history is ever
//! read as another system's.

use std::path::{Path, PathBuf};

use engenho_apiserver::PkiFile;
use engenho_store::PeerTable;
use serde::{Deserialize, Serialize};

use crate::boot::Timestamp;
use crate::boot_config::{BootConfig, SharedMembership, SystemKey};
use crate::control::reinit::{attic_dir, move_paths};
use crate::error::RuntimeError;
use crate::layout::Area;
use crate::standing::mark_beside;

const RECORD: &str = "system";
const LEFT: &str = "left-a-system";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Belongs {
    system: String,
    /// What let it in, so that the same thing does not do it twice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    let_in_by: Option<String>,
    /// It was let go, and what it held is being set aside.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    being_emptied: bool,
    /// It asked to be let in, and has not seen yet that it was.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    coming_in: bool,
}

/// What this machine must do before it may take part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    GoOn,
    EmptyIt,
    StayOut,
    BelongsElsewhere,
}

fn next(record: Option<&Belongs>, let_go: bool, system: &str, way_in: Option<&str>) -> Next {
    match record {
        Some(at) if at.being_emptied => Next::EmptyIt,
        Some(at) if let_go => {
            if way_in.is_some() && way_in != at.let_in_by.as_deref() {
                Next::EmptyIt
            } else {
                Next::StayOut
            }
        }
        None if let_go => Next::StayOut,
        Some(at) if at.system != system => {
            if at.coming_in && way_in.is_some() {
                Next::EmptyIt
            } else {
                Next::BelongsElsewhere
            }
        }
        Some(_) | None => Next::GoOn,
    }
}

/// What would let this machine in: the system's own key, or a claim.
fn way_in(boot: &BootConfig, shared: &SharedMembership) -> Option<String> {
    match &shared.key {
        SystemKey::Held { .. } => Some(["the key of ", &boot.cluster_name].concat()),
        SystemKey::Elsewhere { claim } => std::fs::read(claim)
            .ok()
            .map(|said| ["claim ", blake3::hash(&said).to_hex().as_str()].concat()),
    }
}

fn record_beside(identity_key: &Path) -> PathBuf {
    identity_key.with_file_name(RECORD)
}

fn read(path: &Path) -> Result<Option<Belongs>, RuntimeError> {
    match std::fs::read(path) {
        Ok(said) => serde_json::from_slice(&said)
            .map(Some)
            .map_err(|e| unreadable(path, &e)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(unreadable(path, &e)),
    }
}

fn unreadable(path: &Path, why: &dyn std::fmt::Display) -> RuntimeError {
    RuntimeError::Identity {
        path: path.to_path_buf(),
        reason: why.to_string(),
    }
}

fn write(path: &Path, belongs: &Belongs) -> Result<(), RuntimeError> {
    let said = serde_json::to_string(belongs).map_err(|e| unreadable(path, &e))?;
    crate::runtime::write_at_mode(path, &said, 0o600)
}

/// Where this machine stands, and the record that says so.
fn stands(
    boot: &BootConfig,
    shared: &SharedMembership,
) -> Result<(Next, Option<Belongs>), RuntimeError> {
    let record = read(&record_beside(&shared.identity_key))?;
    let let_go = mark_beside(&shared.identity_key).exists();
    let way_in = way_in(boot, shared);
    let next = next(
        record.as_ref(),
        let_go,
        &boot.cluster_name,
        way_in.as_deref(),
    );
    Ok((next, record))
}

/// Refuse a machine that is not free to be in the system it is told to be in.
pub(crate) fn may_take_part(
    boot: &BootConfig,
    shared: &SharedMembership,
) -> Result<(), RuntimeError> {
    match stands(boot, shared)? {
        (Next::GoOn, _) => Ok(()),
        (Next::BelongsElsewhere, record) => Err(RuntimeError::BelongsElsewhere {
            system: record.map(|at| at.system).unwrap_or_default(),
            asked: boot.cluster_name.clone(),
        }),
        (Next::EmptyIt | Next::StayOut, _) => Err(RuntimeError::LetGo {
            mark: mark_beside(&shared.identity_key),
        }),
    }
}

/// Empty a machine that left one system and is shown a way into another.
pub(crate) fn leave_the_old_one(boot: &BootConfig) -> Result<(), RuntimeError> {
    let Some(shared) = boot.membership.shared() else {
        return Ok(());
    };
    let (Next::EmptyIt, Some(at)) = stands(boot, shared)? else {
        return Ok(());
    };
    let path = record_beside(&shared.identity_key);
    let emptied = Belongs {
        being_emptied: true,
        ..at
    };
    write(&path, &emptied)?;
    let attic = set_aside(boot, shared)?;
    std::fs::remove_file(&path).map_err(|e| unreadable(&path, &e))?;
    tracing::warn!(
        system = emptied.system,
        attic = %attic.display(),
        "this machine left a system; what it held of it is set aside"
    );
    Ok(())
}

fn set_aside(boot: &BootConfig, shared: &SharedMembership) -> Result<PathBuf, RuntimeError> {
    let given: &[&PathBuf] = match &shared.key {
        SystemKey::Held { ca_cert, ca_key } => &[ca_cert, ca_key],
        SystemKey::Elsewhere { .. } => &[],
    };
    let areas = Area::ALL
        .iter()
        .filter(|area| **area == Area::Store || area.node_local())
        .map(|area| area.path(&boot.data_dir));
    let pki = PkiFile::ALL
        .iter()
        .map(|file| file.path(&boot.data_dir))
        .filter(|path| !given.contains(&path));
    let mesh = [
        shared.identity_key.clone(),
        shared.identity_key.with_file_name(PeerTable::FILE),
        mark_beside(&shared.identity_key),
    ];
    let attic = attic_dir(&boot.data_dir, LEFT, Timestamp::now());
    let what: Vec<PathBuf> = areas.chain(pki).chain(mesh).collect();
    move_paths(&boot.data_dir, &attic, what)
        .map(|moved| moved.attic)
        .map_err(|e| unreadable(&shared.identity_key, &e))
}

/// This machine is in.
pub(crate) fn it_is_in(boot: &BootConfig) -> Result<(), RuntimeError> {
    stands_so(boot, false)
}

/// This machine asks to be let in. What it holds before it is in came from that
/// system, so it can ask again and go on from there.
pub(crate) fn it_comes_in(boot: &BootConfig) -> Result<(), RuntimeError> {
    stands_so(boot, true)
}

/// Whether this machine asked to be let in and never saw that it was.
pub(crate) fn still_comes_in(boot: &BootConfig) -> Result<bool, RuntimeError> {
    let Some(shared) = boot.membership.shared() else {
        return Ok(false);
    };
    let record = read(&record_beside(&shared.identity_key))?;
    Ok(record.is_some_and(|at| at.coming_in && at.system == boot.cluster_name))
}

fn stands_so(boot: &BootConfig, coming_in: bool) -> Result<(), RuntimeError> {
    let Some(shared) = boot.membership.shared() else {
        return Ok(());
    };
    let path = record_beside(&shared.identity_key);
    if read(&path)?.is_some_and(|at| !at.coming_in) {
        return Ok(());
    }
    write(
        &path,
        &Belongs {
            system: boot.cluster_name.clone(),
            let_in_by: way_in(boot, shared),
            being_emptied: false,
            coming_in,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_machine_changes_its_system_only_after_it_was_let_go_and_by_another_way_in() {
        let at = Belongs {
            system: "one".into(),
            let_in_by: Some("claim a".into()),
            being_emptied: false,
            coming_in: false,
        };
        let asks = |let_go, system, way_in| next(Some(&at), let_go, system, way_in);
        assert_eq!(asks(false, "one", None), Next::GoOn);
        assert_eq!(asks(false, "one", Some("claim b")), Next::GoOn);
        assert_eq!(asks(false, "two", Some("claim b")), Next::BelongsElsewhere);
        assert_eq!(asks(true, "one", Some("claim a")), Next::StayOut);
        assert_eq!(asks(true, "two", None), Next::StayOut);
        assert_eq!(asks(true, "two", Some("claim b")), Next::EmptyIt);
        assert_eq!(asks(true, "one", Some("claim b")), Next::EmptyIt);

        let never_seen_in = Belongs {
            coming_in: true,
            ..at.clone()
        };
        let asks = |system| next(Some(&never_seen_in), false, system, Some("claim b"));
        assert_eq!(asks("one"), Next::GoOn);
        assert_eq!(asks("two"), Next::EmptyIt);

        let half = Belongs {
            being_emptied: true,
            ..at.clone()
        };
        for let_go in [false, true] {
            assert_eq!(next(Some(&half), let_go, "two", None), Next::EmptyIt);
        }
        assert_eq!(next(None, true, "one", Some("claim b")), Next::StayOut);
        assert_eq!(next(None, false, "one", None), Next::GoOn);
    }
}

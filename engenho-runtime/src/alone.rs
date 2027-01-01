//! One voter is made the whole system, by a person's word that the others are
//! gone for good (`engenho ctl reinit stand-alone`).
//!
//! The word names every one of them, and one that still answers makes it
//! false. They are shut out before the store says anything new, and what may
//! be lost with them is told before it is done.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use engenho_control_types::pin::KeyMaterial;
use engenho_store::{Alone, FjallStore, PeerTable, RaftNodeId};

use crate::boot::Timestamp;
use crate::boot_config::{BootConfig, SystemKey};
use crate::control::reinit::{ReinitOp, attic_dir, create_private_dir};
use crate::leaving::{MEMBER, said};
use crate::runtime::{STORE_DIR, store_options};

/// What the word costs, one consequence a line, and where the old store is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Told {
    /// One consequence a line.
    pub costs: Vec<String>,
    /// The copy of what was there before. `None` when nothing was done.
    pub attic: Option<PathBuf>,
}

struct Machine {
    store: PathBuf,
    peers: PathBuf,
    identity: KeyMaterial,
    me: RaftNodeId,
    held: Alone,
    names: BTreeMap<RaftNodeId, String>,
}

impl Machine {
    async fn read(boot: &BootConfig) -> Result<(Self, FjallStore), String> {
        let shared = boot
            .membership
            .shared()
            .ok_or("this machine shares its system with nobody")?;
        let store = boot.data_dir.join(STORE_DIR);
        if !boot.durable || !store.exists() || !shared.identity_key.exists() {
            return Err("this machine holds no store of a system it is a member of".into());
        }
        if engenho_store::is_being_filled(&store) {
            return Err(
                "this machine lost its disk and was never filled again: it cannot say what \
                 the system held"
                    .into(),
            );
        }
        let node = crate::membership::identity(boot)
            .map_err(|e| e.to_string())?
            .ok_or("this machine has no identity in the system")?;
        let me = node.id();
        let on_disk =
            FjallStore::open_with(&store, store_options(boot)).map_err(|e| e.to_string())?;
        let held = on_disk.alone(me).await.map_err(|e| e.to_string())?;
        let (nodes, _) = on_disk.list_at_revision("", "v1", "Node", None).await;
        let names = nodes
            .into_iter()
            .filter_map(|(key, node)| Some((said(&node, MEMBER)?.parse().ok()?, key.name)))
            .collect();
        let peers = shared.identity_key.with_file_name(PeerTable::FILE);
        let machine = Self {
            store,
            peers,
            identity: node.into_key(),
            me,
            held,
            names,
        };
        Ok((machine, on_disk))
    }

    fn name(&self, member: RaftNodeId) -> String {
        self.names
            .get(&member)
            .cloned()
            .unwrap_or_else(|| member.to_string())
    }

    fn named(&self, members: &BTreeMap<RaftNodeId, String>) -> BTreeSet<String> {
        members.keys().map(|member| self.name(*member)).collect()
    }

    /// Whether the word names every other voter, and none of them answers.
    async fn holds(&self, gone: &[String]) -> Result<(), String> {
        let voters = self.named(&self.held.voters);
        if voters.is_empty() {
            return Err("this machine is the only voter already".into());
        }
        if gone.iter().cloned().collect::<BTreeSet<_>>() != voters {
            return Err([
                "name every other voter, each one gone for good: ",
                &serde_json::json!(voters).to_string(),
            ]
            .concat());
        }
        let up = engenho_store::up_among(&self.identity, &self.held.voters)
            .await
            .map_err(|e| ["the others cannot be asked: ", &e.to_string()].concat())?;
        match up.first() {
            None => Ok(()),
            Some(member) => Err([
                &self.name(*member),
                " answers: it is not gone; stop it for good first",
            ]
            .concat()),
        }
    }

    fn costs(&self, boot: &BootConfig) -> Vec<String> {
        let list = |names: BTreeSet<String>| names.into_iter().collect::<Vec<_>>().join(", ");
        let mut lines = vec![
            [
                &list(self.named(&self.held.voters)),
                " are let go for good: a machine among them that comes back stops its pods and \
                 joins again under a new key",
            ]
            .concat(),
            [
                "this machine holds the state up to revision ",
                &self.held.revision.to_string(),
                "; what the others agreed on after that is lost, and nothing here can say \
                 whether there is any",
            ]
            .concat(),
        ];
        if self.held.unsure > 0 {
            lines.push(
                [
                    &self.held.unsure.to_string(),
                    " changes this machine holds were never heard to be agreed on; they stay",
                ]
                .concat(),
            );
        }
        if !self.held.followers.is_empty() {
            lines.push(
                [
                    &list(self.named(&self.held.followers)),
                    " follow without a vote and are let go too; they join again",
                ]
                .concat(),
            );
        }
        let holds_no_key = boot
            .membership
            .shared()
            .is_some_and(|shared| matches!(shared.key, SystemKey::Elsewhere { .. }));
        if holds_no_key {
            lines.push(
                "this machine does not hold the system's key: until it is given one, no \
                 machine joins and no certificate is renewed"
                    .into(),
            );
        }
        lines
    }

    fn keep_a_copy(&self, data_dir: &Path, at: Timestamp) -> std::io::Result<PathBuf> {
        let attic = attic_dir(data_dir, ReinitOp::StandAlone.name(), at);
        create_private_dir(&attic)?;
        engenho_controllers::volume_snapshot::copy_dir_recursive(
            &self.store,
            &attic.join(STORE_DIR),
            &engenho_substrate::held::Limits::DEFAULT,
        )?;
        if self.peers.exists() {
            std::fs::copy(&self.peers, attic.join(PeerTable::FILE))?;
        }
        Ok(attic)
    }
}

/// What it would cost to make this machine the whole system.
///
/// # Errors
///
/// Why it may not be done.
pub(crate) async fn told(boot: &BootConfig, gone: &[String]) -> Result<Told, String> {
    let (machine, on_disk) = Machine::read(boot).await?;
    drop(on_disk);
    machine.holds(gone).await?;
    Ok(Told {
        costs: machine.costs(boot),
        attic: None,
    })
}

/// Make this machine the whole system.
///
/// # Errors
///
/// Why it was not done.
pub(crate) async fn make_whole(
    boot: &BootConfig,
    gone: &[String],
    at: Timestamp,
) -> Result<Told, String> {
    let (machine, on_disk) = Machine::read(boot).await?;
    drop(on_disk);
    machine.holds(gone).await?;
    let attic = machine
        .keep_a_copy(&boot.data_dir, at)
        .map_err(|e| ["the store was not copied: ", &e.to_string()].concat())?;

    PeerTable::open(&machine.peers)
        .and_then(|table| table.retain(|_| false))
        .map_err(|e| ["the others were not shut out: ", &e.to_string()].concat())?;
    FjallStore::open_with(&machine.store, store_options(boot))
        .map_err(|e| e.to_string())?
        .stand_alone(machine.me)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Told {
        costs: machine.costs(boot),
        attic: Some(attic),
    })
}

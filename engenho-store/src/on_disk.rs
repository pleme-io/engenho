//! What a disk needs of whoever opens it.
//!
//! An engenho older than the one that wrote a store cannot see what it does
//! not know: it would leave a part out and go on, or take the store for a
//! damaged one. So the disk says itself, for each form its log uses, which
//! entry is the last to use it. Once those entries are purged an older
//! engenho opens the store again.

use std::collections::BTreeMap;

use openraft::{Entry, EntryPayload};
use serde::{Deserialize, Serialize};

use crate::format::Format;
use crate::type_config::TypeConfig;

const THIS: &str = env!("CARGO_PKG_VERSION");

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FormsUsed {
    /// The engenho that wrote the newest form.
    #[serde(default)]
    by: String,
    #[serde(default)]
    last: BTreeMap<Format, u64>,
}

impl FormsUsed {
    /// Count these entries in, and say whether that changed anything.
    pub(crate) fn add(&mut self, entries: &[Entry<TypeConfig>]) -> bool {
        let before = self.newest();
        let mut changed = false;
        for entry in entries {
            let (EntryPayload::Normal(command), at) = (&entry.payload, entry.log_id.index) else {
                continue;
            };
            let needs = command.needs();
            if needs > Format::UNSAID {
                changed |= self.last.insert(needs, at) != Some(at);
            }
        }
        if self.newest() > before {
            self.by = THIS.into();
        }
        changed
    }

    fn newest(&self) -> Option<Format> {
        self.last.keys().next_back().copied()
    }

    pub(crate) fn by(&self) -> String {
        if self.by.is_empty() {
            "a newer engenho".into()
        } else {
            ["engenho ", &self.by].concat()
        }
    }

    /// The newest form still in the log that a reader of `own` cannot read.
    pub(crate) fn beyond(&self, own: Format, purged: Option<u64>) -> Option<Format> {
        let mut newer = self.last.iter().rev().take_while(|(form, _)| **form > own);
        newer
            .find(|(_, at)| purged.is_none_or(|purged| **at > purged))
            .map(|(form, _)| *form)
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use openraft::{CommittedLeaderId, LogId, Vote};

    use super::*;
    use crate::command::{LoggedCommand, Reason, ResourceCommand, Upon};
    use crate::hold::Under;
    use crate::mesh::{StoreError, StoreMesh};
    use crate::records::StoreShape;
    use crate::state::ResourceCatalog;
    use crate::{InProcessRouter, ResourceKey, default_config};

    const BOUND: Duration = Duration::from_secs(30);

    fn put(name: &str) -> ResourceCommand {
        ResourceCommand::put(
            ResourceKey::namespaced("", "v1", "ConfigMap", "default", name),
            serde_json::json!({"data": {"k": "v"}}),
            Reason::Operator,
        )
    }

    fn at(index: u64, command: LoggedCommand) -> Entry<TypeConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Normal(command),
        }
    }

    fn release() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/replay/v0.53.118")
    }

    /// The disk an engenho of that release left: its own bytes, and nothing
    /// that says what they are.
    fn written_by_an_old_engenho(dir: &Path) {
        let disk = fjall::Config::new(dir).open().unwrap();
        let part = |name| {
            disk.open_partition(name, fjall::PartitionCreateOptions::default())
                .unwrap()
        };
        let (log, meta) = (part("log"), part("meta"));
        let text = std::fs::read_to_string(release().join("log.jsonl")).unwrap();
        let mut last = None;
        for line in text.lines() {
            let entry: Entry<TypeConfig> = serde_json::from_str(line).unwrap();
            log.insert(entry.log_id.index.to_be_bytes(), line).unwrap();
            last = Some(entry.log_id);
        }
        let last = last.unwrap();
        let vote = Vote::new_committed(last.leader_id.term, last.leader_id.node_id);
        meta.insert("vote", serde_json::to_vec(&vote).unwrap())
            .unwrap();
        meta.insert("committed", serde_json::to_vec(&Some(last)).unwrap())
            .unwrap();
        disk.persist(fjall::PersistMode::SyncAll).unwrap();
    }

    fn write_meta(dir: &Path, key: &str, value: &impl Serialize) {
        let disk = fjall::Config::new(dir).open().unwrap();
        let meta = disk
            .open_partition("meta", fjall::PartitionCreateOptions::default())
            .unwrap();
        meta.insert(key, serde_json::to_vec(value).unwrap())
            .unwrap();
        disk.persist(fjall::PersistMode::SyncAll).unwrap();
    }

    fn forms_on(dir: &Path) -> Option<FormsUsed> {
        let disk = fjall::Config::new(dir).open().unwrap();
        let meta = disk
            .open_partition("meta", fjall::PartitionCreateOptions::default())
            .unwrap();
        let bytes = meta.get("forms").unwrap()?;
        Some(serde_json::from_slice(&bytes).unwrap())
    }

    async fn start(dir: &Path) -> Result<StoreMesh, StoreError> {
        StoreMesh::start_durable_with(
            1,
            "in-process://1".into(),
            InProcessRouter::new(),
            default_config("forms").unwrap(),
            dir,
            StoreShape::default(),
        )
        .await
    }

    async fn start_again(dir: &Path) -> Result<StoreMesh, StoreError> {
        StoreMesh::start_again(
            1,
            "in-process://1".into(),
            InProcessRouter::new(),
            default_config("forms").unwrap(),
            dir,
            StoreShape::default(),
            [(2, "in-process://2".to_string())].into(),
        )
        .await
    }

    #[test]
    fn an_entry_needs_what_its_parts_need() {
        let plain = || LoggedCommand::proposed(put("a"));
        assert_eq!(plain().needs(), Format::ORDER);
        assert_eq!(
            plain().no_newer_than(Format::LIGHT.rules()).needs(),
            Format::UNSAID
        );
        let upon = Upon {
            term: 1,
            held: Vec::new(),
        };
        let light = plain()
            .no_newer_than(Format::LIGHT.rules())
            .stands_upon(upon);
        assert_eq!(light.needs(), Format::LIGHT);
        assert_eq!(
            plain()
                .no_newer_than(Format::HOLDS.rules())
                .made_under(Some(Under::Order(1)))
                .needs(),
            Format::HOLDS
        );
        assert_eq!(plain().made_under(None).needs(), Format::ORDER);
    }

    #[test]
    fn a_form_is_needed_until_its_last_entry_is_purged() {
        let mut forms = FormsUsed::default();
        assert!(!forms.add(&[at(
            1,
            LoggedCommand::proposed(put("old")).no_newer_than(Format::UNSAID.rules()),
        )]));
        assert_eq!(forms.beyond(Format::UNSAID, None), None);

        assert!(
            forms.add(&[
                at(
                    2,
                    LoggedCommand::proposed(put("a"))
                        .no_newer_than(Format::HOLDS.rules())
                        .made_under(Some(Under::Order(1)))
                ),
                at(
                    3,
                    LoggedCommand::proposed(put("b")).no_newer_than(Format::HOLDS.rules())
                ),
            ])
        );
        assert_eq!(forms.by, THIS);
        assert_eq!(forms.beyond(Format::HOLDS, None), None);
        assert_eq!(forms.beyond(Format::KEYS, None), Some(Format::HOLDS));
        assert_eq!(forms.beyond(Format::LIGHT, None), Some(Format::HOLDS));
        assert_eq!(forms.beyond(Format::KEYS, Some(2)), None);
        assert_eq!(forms.beyond(Format::LIGHT, Some(2)), Some(Format::HELD));
        assert_eq!(forms.beyond(Format::LIGHT, Some(3)), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_older_store_opens_in_a_newer_engenho_and_a_step_back_is_refused_by_name() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        written_by_an_old_engenho(&dir);
        assert_eq!(forms_on(&dir), None);

        let mesh = start(&dir).await.unwrap();
        assert!(mesh.wait_for_leadership(BOUND).await);
        let recorded: ResourceCatalog =
            serde_json::from_slice(&std::fs::read(release().join("catalog.json")).unwrap())
                .unwrap();
        assert!(!recorded.is_empty());
        let same = mesh
            .store
            .read(|now| {
                now.revision() == recorded.revision()
                    && now.keys().eq(recorded.keys())
                    && now.keys().all(|key| now.get(key) == recorded.get(key))
            })
            .await;
        assert!(same, "the older store holds something else here");
        mesh.propose(put("new")).await.unwrap();
        mesh.terminate().await.unwrap();

        let forms = forms_on(&dir).unwrap();
        assert_eq!(
            (forms.by.as_str(), forms.newest()),
            (THIS, Some(Format::ORDER))
        );

        let next = Format::numbered(99);
        let mut later = forms.clone();
        later.by = "9.9.9".into();
        later.last.insert(next, 1_000_000);
        write_meta(&dir, "forms", &later);
        for refused in [start(&dir).await, start_again(&dir).await] {
            let refused = refused.err().unwrap();
            assert!(matches!(refused, StoreError::Newer { .. }), "{refused}");
            let said = refused.to_string();
            assert!(
                said.contains("engenho 9.9.9") && said.contains("99"),
                "{said}"
            );
        }
        let names: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        assert!(
            names.iter().all(|name| !name.contains("damaged")),
            "{names:?}"
        );

        later.last.insert(next, 0);
        write_meta(&dir, "forms", &later);
        write_meta(
            &dir,
            "last_purged",
            &Some(LogId::new(CommittedLeaderId::new(0, 1), 0)),
        );
        let mesh = start(&dir).await.unwrap();
        assert!(mesh.wait_for_leadership(BOUND).await);
        assert!(mesh.get(put("new").keys()[0]).await.is_some());
        mesh.terminate().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_kept_in_a_shape_nobody_here_knows_is_not_set_aside() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let disk = fjall::Config::new(&dir).open().unwrap();
        let catalog = disk
            .open_partition("catalog", fjall::PartitionCreateOptions::default())
            .unwrap();
        catalog
            .insert("catalog", br#"{"shape":"pages","root":1}"#)
            .unwrap();
        disk.persist(fjall::PersistMode::SyncAll).unwrap();
        drop((catalog, disk));

        let refused = start_again(&dir).await.err().unwrap();
        assert!(matches!(refused, StoreError::Newer { .. }), "{refused}");
        assert!(refused.to_string().contains("pages"), "{refused}");
        assert!(dir.exists());
    }
}

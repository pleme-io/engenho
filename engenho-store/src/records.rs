use serde::{Deserialize, Serialize};

use crate::at_rest::SealWrites;
use crate::resource::ResourceKey;
use crate::revision::Revision;
use crate::room::RoomKept;
use crate::watch_history::Numbers;

/// The form a durable store keeps its applied state in.
///
/// A store reads either form and converts to the one asked for as it opens.
/// A release that knows only [`StoreShape::Image`] refuses to open a store
/// kept as [`StoreShape::Records`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StoreShape {
    /// The whole state as one value, written again on a cadence.
    #[default]
    Image,
    /// One record for each object: a change writes what it changed.
    Records,
}

/// How a durable store writes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreOptions {
    /// Whether sealed kinds are written encrypted.
    pub writes: SealWrites,
    /// The form the applied state is kept in.
    pub shape: StoreShape,
    /// What the store leaves free on its disk.
    pub room: RoomKept,
    /// How long what changed stays on the disk beside the records, so a watch
    /// goes on after a restart. Zero: it does not.
    pub history: std::time::Duration,
}

impl From<SealWrites> for StoreOptions {
    fn from(writes: SealWrites) -> Self {
        Self {
            writes,
            ..Self::default()
        }
    }
}

impl From<StoreShape> for StoreOptions {
    fn from(shape: StoreShape) -> Self {
        Self {
            shape,
            ..Self::default()
        }
    }
}

const HEAD_PREFIX: &[u8] = b"{\"shape\":";
const RECORDS: &str = "records";
const NUMBERED_RECORDS: &str = "numbered records";
pub(crate) const NUMBERED_IMAGE: &str = "numbered image";
const LONGEST_ORDERED_KEY: usize = 4096;
const HASHED: u8 = 0xff;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RecordsHead {
    shape: String,
    pub(crate) last_applied_term: u64,
    pub(crate) last_applied_index: u64,
    pub(crate) current_revision: Revision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) numbers: Option<Numbers>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum HeadRefused {
    #[error("the store is kept as {0:?}, a form this engenho does not know")]
    Unknown(String),
    #[error("decode the head of the records: {0}")]
    Decode(#[from] serde_json::Error),
}

impl RecordsHead {
    pub(crate) fn new(
        term: u64,
        index: u64,
        current_revision: Revision,
        numbers: Option<Numbers>,
    ) -> Self {
        Self {
            shape: numbers.map_or(RECORDS, |_| NUMBERED_RECORDS).into(),
            numbers,
            last_applied_term: term,
            last_applied_index: index,
            current_revision,
        }
    }

    pub(crate) fn read(bytes: &[u8]) -> Result<Option<Self>, HeadRefused> {
        #[derive(Deserialize)]
        struct Named {
            shape: String,
        }
        if !bytes.starts_with(HEAD_PREFIX) {
            return Ok(None);
        }
        let Named { shape } = serde_json::from_slice(bytes)?;
        match shape.as_str() {
            RECORDS | NUMBERED_RECORDS => Ok(Some(serde_json::from_slice(bytes)?)),
            NUMBERED_IMAGE => Ok(None),
            _ => Err(HeadRefused::Unknown(shape)),
        }
    }
}

pub(crate) fn record_key(key: &ResourceKey) -> Vec<u8> {
    let mut out = Vec::new();
    push_text(&mut out, &key.group);
    push_text(&mut out, &key.version);
    push_text(&mut out, &key.kind);
    match &key.namespace {
        None => out.push(1),
        Some(namespace) => {
            out.push(2);
            push_text(&mut out, namespace);
        }
    }
    push_text(&mut out, &key.name);
    if out.len() > LONGEST_ORDERED_KEY {
        let hash = blake3::hash(&out);
        out.clear();
        out.push(HASHED);
        out.extend_from_slice(hash.as_bytes());
    }
    out
}

fn push_text(out: &mut Vec<u8>, text: &str) {
    for byte in text.bytes() {
        out.push(byte);
        if byte == 0 {
            out.push(0xff);
        }
    }
    out.extend_from_slice(&[0, 1]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn text() -> impl Strategy<Value = String> {
        proptest::collection::vec(
            prop_oneof![Just('\0'), Just('\u{1}'), Just('a'), Just('b'), Just('é')],
            0..4,
        )
        .prop_map(|chars| chars.into_iter().collect())
    }

    fn key() -> impl Strategy<Value = ResourceKey> {
        (text(), text(), text(), proptest::option::of(text()), text()).prop_map(
            |(group, version, kind, namespace, name)| ResourceKey {
                group,
                version,
                kind,
                namespace,
                name,
            },
        )
    }

    proptest! {
        #[test]
        fn records_sort_as_their_keys_do(a in key(), b in key()) {
            prop_assert_eq!(record_key(&a).cmp(&record_key(&b)), a.cmp(&b));
        }
    }

    #[test]
    fn a_name_of_any_length_has_a_key_the_disk_can_hold() {
        let long = |last: char| {
            let mut name = "n".repeat(100_000);
            name.push(last);
            record_key(&ResourceKey::cluster_scoped("", "v1", "Node", name))
        };
        assert_eq!(long('a').len(), 33);
        assert_ne!(long('a'), long('b'));
    }

    #[test]
    fn a_head_is_told_from_an_image_and_from_a_form_not_known() {
        let head = RecordsHead::new(3, 9, Revision(7), None);
        let bytes = serde_json::to_vec(&head).unwrap();
        assert_eq!(RecordsHead::read(&bytes).unwrap(), Some(head));

        let image = serde_json::to_vec(&crate::state::ResourceCatalog::default()).unwrap();
        assert_eq!(RecordsHead::read(&image).unwrap(), None);

        let later = br#"{"shape":"pages","root":1}"#;
        let refused = RecordsHead::read(later).unwrap_err().to_string();
        assert!(refused.contains("pages"), "{refused}");
        assert!(serde_json::from_slice::<crate::state::ResourceCatalog>(&bytes).is_err());
    }
}

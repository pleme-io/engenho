//! The room a store leaves on its disk.
//!
//! A write that asks for more of a disk with none to spare is refused by name,
//! while there is still enough left to write down that something is gone.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};

use serde_json::Value;

use crate::command::{ResourceCommand, TxnOp};
use crate::patch_apply::{Gvk, MockPatchEnv, PatchBody, apply};
use crate::resource::ResourceKey;

/// How many bytes a store leaves free on its disk. Zero asks for none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RoomKept {
    /// With less than this free, new work is refused.
    pub keep_free: u64,
    /// With less than this free, a person is told.
    pub warn_free: u64,
}

/// How a store stands on its disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Room {
    /// Nothing to say; `free` is unknown for a disk that would not tell.
    Enough {
        /// Bytes free.
        free: Option<u64>,
    },
    /// Everything is still taken.
    Low {
        /// Bytes free.
        free: u64,
    },
    /// New work is refused.
    Full {
        /// Bytes free.
        free: u64,
    },
}

impl Room {
    fn of(free: Option<u64>, kept: RoomKept) -> Self {
        match free {
            Some(free) if free < kept.keep_free => Self::Full { free },
            Some(free) if free < kept.warn_free => Self::Low { free },
            free => Self::Enough { free },
        }
    }

    /// Bytes free, when the disk tells.
    #[must_use]
    pub const fn free(self) -> Option<u64> {
        match self {
            Self::Enough { free } => free,
            Self::Low { free } | Self::Full { free } => Some(free),
        }
    }

    const fn rank(self) -> u8 {
        match self {
            Self::Enough { .. } => 0,
            Self::Low { .. } => 1,
            Self::Full { .. } => 2,
        }
    }
}

pub(crate) struct Disk {
    path: PathBuf,
    kept: RoomKept,
    said: AtomicU8,
}

impl Disk {
    pub(crate) fn new(path: &Path, kept: RoomKept) -> Self {
        Self {
            path: path.to_path_buf(),
            kept,
            said: AtomicU8::new(0),
        }
    }

    /// Read now, and say so once each time it changes.
    pub(crate) fn room(&self) -> Room {
        let room = Room::of(free_bytes(&self.path), self.kept);
        if self.said.swap(room.rank(), Ordering::Relaxed) != room.rank() {
            let (path, free) = (self.path.display(), room.free());
            match room {
                Room::Enough { .. } => tracing::info!(%path, free, "the store has room again"),
                Room::Low { .. } => tracing::warn!(
                    %path, free, refuses_under = self.kept.keep_free,
                    "the store's disk is nearly full"
                ),
                Room::Full { .. } => tracing::error!(
                    %path, free, refuses_under = self.kept.keep_free,
                    "the store's disk is full: new work is refused, and what is there can be deleted"
                ),
            }
        }
        room
    }
}

#[cfg(unix)]
#[allow(clippy::unnecessary_cast, clippy::useless_conversion)]
fn free_bytes(path: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut read = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is a NUL-terminated string that outlives the call, and
    // `read` is only taken as written when the call says it wrote it.
    let read = unsafe {
        if libc::statvfs(path.as_ptr(), read.as_mut_ptr()) != 0 {
            return None;
        }
        read.assume_init()
    };
    Some((read.f_bavail as u64).saturating_mul(read.f_frsize as u64))
}

#[cfg(not(unix))]
fn free_bytes(_path: &Path) -> Option<u64> {
    None
}

/// An object that is there may grow by this much in one write: a mark, a
/// finalizer taken off, a replica more.
const SMALL_CHANGE: usize = 1024;

/// Whether `command` asks for room: it makes an object, or makes one larger by
/// more than a small change. What an object says of itself in `status` is not
/// new work, and nothing about an object on its way out is.
pub(crate) fn asks_for_room<'a>(
    command: &ResourceCommand,
    held: impl Fn(&ResourceKey) -> Option<&'a Value>,
) -> bool {
    match command {
        ResourceCommand::Put { key, value, .. } => grows(held(key), value),
        ResourceCommand::Patch {
            key,
            patch,
            patch_type,
            ..
        } => {
            let Some(current) = held(key) else {
                return true;
            };
            let made = PatchBody::from_raw(*patch_type, patch.clone())
                .and_then(|body| {
                    let env = MockPatchEnv::new();
                    apply(*patch_type, current, &body, &env, &Gvk::from(key))
                })
                .unwrap_or_else(|_| patch.clone());
            grows(Some(current), &made)
        }
        ResourceCommand::Txn {
            success, failure, ..
        } => success.iter().chain(failure).any(|op| match op {
            TxnOp::Put { key, value } => grows(held(key), value),
            TxnOp::Delete { .. } => false,
        }),
        ResourceCommand::Delete { .. } | ResourceCommand::Ceiling { .. } => false,
    }
}

fn grows(current: Option<&Value>, next: &Value) -> bool {
    let Some(current) = current else {
        return true;
    };
    let leaving = current
        .pointer("/metadata/deletionTimestamp")
        .is_some_and(|at| !at.is_null());
    !leaving && size(next) > size(current).saturating_add(SMALL_CHANGE)
}

fn size(object: &Value) -> usize {
    let Some(fields) = object.as_object() else {
        return 0;
    };
    fields
        .iter()
        .filter(|(name, _)| *name != "status")
        .map(|(name, value)| name.len() + value.to_string().len())
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{PatchType, Reason, TxnCompare};

    use serde_json::json;

    fn key(name: &str) -> ResourceKey {
        ResourceKey::namespaced("", "v1", "ConfigMap", "default", name)
    }

    fn asks(command: &ResourceCommand) -> bool {
        let there = json!({ "data": { "a": "b" }, "status": {} });
        let leaving = json!({ "metadata": { "deletionTimestamp": "2026-12-28T00:00:00Z" } });
        asks_for_room(command, |key| match key.name.as_str() {
            "there" => Some(&there),
            "leaving" => Some(&leaving),
            _ => None,
        })
    }

    #[test]
    fn what_makes_or_grows_an_object_asks_for_room_and_nothing_else_does() {
        let long = "x".repeat(4096);
        let put = |name, value| ResourceCommand::put(key(name), value, Reason::Operator);
        let patch = |patch_type, patch| ResourceCommand::Patch {
            key: key("there"),
            patch,
            patch_type,
            apply: None,
            expected: None,
            reason: Reason::Operator,
        };
        for new in [
            put("new", json!({})),
            put("there", json!({ "data": { "a": long } })),
            patch(PatchType::Merge, json!({ "data": { "c": long } })),
            patch(PatchType::Apply, json!({ "data": { "c": long } })),
            patch(
                PatchType::Json,
                json!([{ "op": "add", "path": "/data/c", "value": long }]),
            ),
            ResourceCommand::Txn {
                compares: vec![TxnCompare::NotExists { key: key("new") }],
                success: vec![TxnOp::Put {
                    key: key("new"),
                    value: json!({}),
                }],
                failure: vec![],
                reason: Reason::Controller,
            },
        ] {
            assert!(asks(&new), "{new:?}");
        }
        for old in [
            put("there", json!({ "data": { "a": "c" } })),
            put("there", json!({ "data": {}, "status": { "seen": long } })),
            put("leaving", json!({ "data": { "a": long } })),
            patch(PatchType::Merge, json!({ "status": { "seen": long } })),
            patch(
                PatchType::Merge,
                json!({ "metadata": { "finalizers": null } }),
            ),
            ResourceCommand::delete(key("there"), Reason::Operator),
            ResourceCommand::Ceiling { room: 1 },
        ] {
            assert!(!asks(&old), "{old:?}");
        }
    }

    #[test]
    fn a_person_is_told_before_new_work_is_refused() {
        let kept = RoomKept {
            keep_free: 10,
            warn_free: 20,
        };
        let of = |free| Room::of(free, kept);
        assert_eq!(of(Some(20)), Room::Enough { free: Some(20) });
        assert_eq!(of(Some(19)), Room::Low { free: 19 });
        assert_eq!(of(Some(10)), Room::Low { free: 10 });
        assert_eq!(of(Some(9)), Room::Full { free: 9 });
        assert_eq!(of(None), Room::Enough { free: None });
        assert_eq!(
            Room::of(Some(0), RoomKept::default()),
            Room::Enough { free: Some(0) }
        );
        assert!(free_bytes(&std::env::temp_dir()).is_some_and(|free| free > 0));
    }
}

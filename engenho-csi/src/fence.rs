//! The number a call from outside carries, and the side that holds it to it.
//!
//! engenho numbers each duty, and the number rises every time the duty is
//! given to somebody. A controller shows it with every call that changes
//! something, as two entries of the call's metadata. A driver that keeps the
//! newest number it was shown refuses an older one, so what a replaced
//! controller still had on its way changes nothing.
//!
//! The two names are engenho's own. A driver that does not know them ignores
//! them, as gRPC asks of it.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Status};

/// The duty a call is made for.
pub const DUTY: &str = "engenho-duty";
/// How often that duty was given when the call was made.
pub const NUMBER: &str = "engenho-duty-number";

/// Puts the number of a duty on every call, when there is one.
#[derive(Clone, Debug, Default)]
pub struct Shown(Option<(MetadataValue<Ascii>, MetadataValue<Ascii>)>);

impl Shown {
    /// A duty whose name no metadata can carry is not shown.
    #[must_use]
    pub fn new(duty: &str, number: u64) -> Self {
        Self(duty.parse().ok().map(|duty| (duty, number.into())))
    }
}

impl Interceptor for Shown {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some((duty, number)) = &self.0 {
            let metadata = request.metadata_mut();
            metadata.insert(DUTY, duty.clone());
            metadata.insert(NUMBER, number.clone());
        }
        Ok(request)
    }
}

/// The newest number of each duty, and the refusal of an older one.
///
/// A call that shows no number is let through: not everybody who may call a
/// driver has one.
#[derive(Clone, Debug, Default)]
pub struct Fence {
    newest: Arc<Mutex<BTreeMap<String, u64>>>,
    kept_at: Option<PathBuf>,
}

impl Fence {
    /// A fence that remembers over a restart, in a file at `path`.
    ///
    /// # Errors
    ///
    /// When there is a file and it cannot be read: a fence that forgot would
    /// let an old number through.
    pub fn kept_at(path: impl Into<PathBuf>) -> std::io::Result<Self> {
        let path = path.into();
        let newest = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(e),
        };
        Ok(Self {
            newest: Arc::new(Mutex::new(newest)),
            kept_at: Some(path),
        })
    }

    fn admit(&self, duty: &str, number: u64) -> Result<(), Status> {
        let mut newest = self.newest.lock().unwrap_or_else(PoisonError::into_inner);
        let known = newest.get(duty).copied();
        if known.is_some_and(|known| number < known) {
            return Err(Status::failed_precondition(format!(
                "{duty} was given to somebody else: this is number {number}, and {} was here",
                known.unwrap_or_default()
            )));
        }
        if known == Some(number) {
            return Ok(());
        }
        let mut next = newest.clone();
        next.insert(duty.to_owned(), number);
        self.keep(&next)
            .map_err(|e| Status::unavailable(format!("the number could not be kept: {e}")))?;
        *newest = next;
        Ok(())
    }

    fn keep(&self, newest: &BTreeMap<String, u64>) -> std::io::Result<()> {
        let Some(path) = &self.kept_at else {
            return Ok(());
        };
        let part = path.with_extension("part");
        std::fs::write(&part, serde_json::to_vec(newest)?)?;
        std::fs::File::open(&part)?.sync_all()?;
        std::fs::rename(&part, path)
    }
}

impl Interceptor for Fence {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let read = |name| request.metadata().get(name).map(MetadataValue::to_str);
        match (read(DUTY), read(NUMBER)) {
            (None, None) => {}
            (Some(Ok(duty)), Some(Ok(number))) => {
                let number = number
                    .parse()
                    .map_err(|_| Status::invalid_argument("a number that is none"))?;
                self.admit(duty, number)?;
            }
            _ => return Err(Status::invalid_argument("half a number was shown")),
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn passes(fence: &Fence, duty: &str, number: u64) -> bool {
        let shown = Shown::new(duty, number).call(Request::new(())).unwrap();
        fence.clone().call(shown).is_ok()
    }

    #[test]
    fn an_older_number_is_refused_and_each_duty_has_its_own() {
        let fence = Fence::default();
        assert!(passes(&fence, "a", 2));
        assert!(passes(&fence, "a", 2));
        assert!(!passes(&fence, "a", 1));
        assert!(passes(&fence, "b", 1));
        assert!(passes(&fence, "a", 3));
        assert!(!passes(&fence, "a", 2));
        assert!(fence.clone().call(Request::new(())).is_ok());
    }

    #[test]
    fn half_a_number_is_refused() {
        let mut half = Request::new(());
        half.metadata_mut().insert(NUMBER, 7_u64.into());
        assert!(Fence::default().call(half).is_err());
    }

    #[test]
    fn a_kept_fence_remembers_over_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().join("numbers.json");
        assert!(passes(&Fence::kept_at(&at).unwrap(), "a", 5));
        let again = Fence::kept_at(&at).unwrap();
        assert!(!passes(&again, "a", 4));
        assert!(passes(&again, "a", 5));
        std::fs::write(&at, "not numbers").unwrap();
        assert!(Fence::kept_at(&at).is_err());
    }
}

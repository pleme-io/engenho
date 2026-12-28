//! How new an answer has to be, and how old it says it may be.
//!
//! A read that names no `resourceVersion` asks for the newest there is, as
//! upstream's does, so a member that is not the leader asks the majority first
//! and refuses when it cannot. A read that takes any version is always
//! answered, and carries `Age`; past [`SAID_AFTER`] it carries a `Warning`
//! too, which kubectl prints.

use std::sync::Arc;
use std::time::Duration;

use axum::http::header::AGE;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::Response;
use engenho_store::HeldAge;

use crate::error::ApiError;
use crate::field_validation::Warnings;
use crate::handler::ResourceHandler;
use crate::list_floor::{LIST_WAIT_FOR_REVISION, await_revision};
use crate::params::{ListWatchParams, ResumePoint};

/// The age from which an answer is called old in words.
pub const SAID_AFTER: Duration = Duration::from_secs(5);

/// Who is asked for the newest there is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NewestReads {
    /// The majority of the voters.
    #[default]
    Majority,
    /// The member that was asked, which says how old its answer may be.
    Member,
}

/// Bring `h` to what `p` asks for, and say how old what it then shows may be.
///
/// # Errors
///
/// `503` when the newest is asked for and the majority cannot be; `504` when
/// the revision `p` names is not reached in time.
pub(crate) async fn stand(
    h: &Arc<dyn ResourceHandler>,
    p: &ListWatchParams,
    newest: NewestReads,
) -> Result<HeldAge, ApiError> {
    if p.has_continue() {
        return Ok(HeldAge::Newest);
    }
    if let ResumePoint::At(floor) = p.resume_point()? {
        await_revision(h.as_ref(), floor, LIST_WAIT_FOR_REVISION).await?;
    } else if p.asks_for_the_newest() && newest == NewestReads::Majority {
        h.read_the_newest().await?;
        return Ok(HeldAge::Newest);
    }
    Ok(h.held_age().await)
}

/// `response`, saying how old it may be.
pub(crate) fn say(age: HeldAge, mut response: Response) -> Response {
    write(age, response.headers_mut());
    response
}

fn write(age: HeldAge, headers: &mut HeaderMap) {
    let mut warnings = Warnings::default();
    match age {
        HeldAge::Newest => {}
        HeldAge::AtMost(age) => {
            let seconds = age.as_secs();
            headers.insert(AGE, HeaderValue::from(seconds));
            if age >= SAID_AFTER {
                warnings.add(&format_args!(
                    "this answer may be {seconds}s old: this member does not reach most of the voters"
                ));
            }
        }
        HeldAge::Unknown => warnings.add(
            &"nobody knows how old this answer is: this member has not reached most of the voters since it started",
        ),
    }
    warnings.write_to(headers);
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::WARNING;

    #[test]
    fn an_old_answer_says_so_and_a_young_one_only_its_age() {
        let said = |age| {
            let mut headers = HeaderMap::new();
            write(age, &mut headers);
            let text = |name| {
                let value = headers.get(name)?;
                Some(value.to_str().unwrap().to_owned())
            };
            (text(AGE), text(WARNING).is_some())
        };
        assert_eq!(said(HeldAge::Newest), (None, false));
        let young = HeldAge::AtMost(Duration::from_millis(1900));
        assert_eq!(said(young), (Some("1".into()), false));
        assert_eq!(said(HeldAge::AtMost(SAID_AFTER)), (Some("5".into()), true));
        assert_eq!(said(HeldAge::Unknown), (None, true));
    }
}

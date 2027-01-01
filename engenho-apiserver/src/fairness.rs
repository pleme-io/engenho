//! Priority and fairness: how many requests run at once, and whose turn is
//! next.
//!
//! A `FlowSchema` says which requests it is about and which level they belong
//! to; a `PriorityLevelConfiguration` gives its level a share of the seats. A
//! request takes one seat until its answer begins, so an open watch holds
//! none. When a level has no seat left, its requests wait in lines dealt by
//! caller, and the line that has had the least of the server goes next.
//!
//! This member counts its own seats, as each upstream apiserver does.

pub mod given;
pub(crate) mod lines;
pub(crate) mod plan;

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderName, HeaderValue};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use engenho_store::StoreMesh;
use engenho_types::auth::UserInfo;

use crate::coords::{RequestInfo, RequestTarget};
use crate::error::ApiError;
use lines::Lines;
use plan::Plan;

/// How long a request waits for a seat: a quarter of a request's minute.
const WAITS: Duration = Duration::from_secs(15);

/// How old the schemas and levels a request is judged by may be.
const READ_AGAIN: Duration = Duration::from_secs(1);

const SCHEMA: HeaderName = HeaderName::from_static("x-kubernetes-pf-flowschema-uid");
const LEVEL: HeaderName = HeaderName::from_static("x-kubernetes-pf-prioritylevel-uid");

/// Who runs now and who waits, for one server.
pub struct Fairness {
    store: Arc<StoreMesh>,
    seats: u32,
    lines: Arc<Lines>,
    plan: Mutex<Read>,
}

struct Read {
    plan: Arc<Plan>,
    at: Option<Instant>,
}

impl Fairness {
    /// `seats` requests run at once.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, seats: u32) -> Self {
        let plan = Arc::new(Plan::read(&[], &[]));
        let lines = Arc::new(Lines::new(seats));
        lines.follow(&plan.levels);
        Self {
            store,
            seats,
            lines,
            plan: Mutex::new(Read { plan, at: None }),
        }
    }

    /// The seats that are shared out.
    #[must_use]
    pub fn seats(&self) -> u32 {
        self.seats
    }

    async fn plan(&self) -> Arc<Plan> {
        {
            let mut read = self.plan.lock().unwrap_or_else(PoisonError::into_inner);
            if read.at.is_some_and(|at| at.elapsed() < READ_AGAIN) {
                return read.plan.clone();
            }
            read.at = Some(Instant::now());
        }
        let of = |kind| self.store.list(given::GROUP, "v1", kind, None);
        let schemas = of(given::FLOW_SCHEMA).await;
        let levels = of(given::PRIORITY_LEVEL).await;
        let fresh = Plan::read(&schemas, &levels);
        let mut read = self.plan.lock().unwrap_or_else(PoisonError::into_inner);
        if *read.plan != fresh {
            self.lines.follow(&fresh.levels);
            read.plan = Arc::new(fresh);
        }
        read.plan.clone()
    }
}

/// Whether a request lasts as long as its caller likes, so that no seat is
/// asked for it.
fn lasts(info: &RequestInfo) -> bool {
    matches!(info.target(), RequestTarget::Resource(at)
    if matches!(
        at.subresource.as_deref(),
        Some("exec" | "attach" | "portforward" | "proxy" | "log")
    ))
}

/// Holds a request until it has a seat, or refuses it.
pub async fn take_turns(
    fairness: Arc<Fairness>,
    req: axum::http::Request<Body>,
    next: Next,
) -> Response {
    let info = match RequestInfo::from_extensions(req.extensions()) {
        Ok(info) if lasts(info) => return next.run(req).await,
        Ok(info) => info,
        Err(e) => return ApiError::from(e).into_response(),
    };
    let anonymous = UserInfo::anonymous();
    let user = req.extensions().get::<UserInfo>().unwrap_or(&anonymous);
    let plan = fairness.plan().await;
    let turn = plan.turn(info, user);
    let mut response = match fairness
        .lines
        .seat(&turn.level.name, turn.flow, WAITS)
        .await
    {
        Ok(_seat) => next.run(req).await,
        Err(why) => {
            tracing::warn!(
                user = %user.username,
                schema = %turn.schema.name,
                level = %turn.level.name,
                why = why.reason(),
                "a request was turned away"
            );
            ApiError::TooManyRequests.into_response()
        }
    };
    for (header, uid) in [(SCHEMA, &turn.schema.uid), (LEVEL, &turn.level.uid)] {
        if let Ok(uid) = HeaderValue::from_str(uid) {
            response.headers_mut().insert(header, uid);
        }
    }
    response
}

//! What is held, and the number it is held under.
//!
//! A holder can be replaced without knowing it: it slept, or it was cut off.
//! So every write it makes for what it holds says the number it was given with
//! ([`Under`]). Each time the thing is given the number rises, and the write is
//! refused where writes are put in order, if the number is not the newest
//! there. No clock decides.

use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::command::{Reason, ResourceCommand, ResourceOp};
use crate::mesh::{StoreError, StoreMesh};
use crate::resource::{ResourceKey, ResourceValue};
use crate::revision::Revision;
use crate::state::ResourceCatalog;
use crate::type_config::RaftNodeId;

/// How long a majority has to say that a hold is still the newest.
const CONFIRMED_WITHIN: Duration = Duration::from_secs(5);

/// On a `Node`, the member it is; on the `Lease` of a duty, the one that has it.
pub const MEMBER: &str = "engenho.io/member";

/// The hold a write is made under.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Under {
    /// The order of all writes. Its number is the term its leader was chosen in.
    Order(u64),
    /// A duty. Its number is how often it was given.
    Duty { duty: String, number: u64 },
}

tokio::task_local! {
    static UNDER: Under;
}

/// Do `work` as the holder of `hold`: every write it proposes carries it.
pub async fn under<F: Future>(hold: Under, work: F) -> F::Output {
    UNDER.scope(hold, work).await
}

pub(crate) fn now() -> Option<Under> {
    UNDER.try_with(Clone::clone).ok()
}

impl Under {
    /// Whether this is the newest number, for a write ordered in `term`.
    pub(crate) fn stands(&self, catalog: &ResourceCatalog, term: u64) -> bool {
        match self {
            Self::Order(number) => *number == term,
            Self::Duty { duty, number } => catalog
                .resources
                .get(&place(duty))
                .is_some_and(|(lease, _)| number_of(lease) == *number),
        }
    }
}

impl Under {
    /// What an outside side is shown: the name of what is held, and its number.
    #[must_use]
    pub fn shown(&self) -> (&str, u64) {
        match self {
            Self::Order(number) => ("order", *number),
            Self::Duty { duty, number } => (duty, *number),
        }
    }
}

impl std::fmt::Display for Under {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Order(number) => write!(f, "the order of writes, number {number}"),
            Self::Duty { duty, number } => write!(f, "the duty {duty}, number {number}"),
        }
    }
}

/// Who has a duty, as the history says it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Duty {
    /// `None` when it was given back.
    pub holder: Option<RaftNodeId>,
    pub number: u64,
    at: Revision,
}

fn place(duty: &str) -> ResourceKey {
    ResourceKey::namespaced(
        "coordination.k8s.io",
        "v1",
        "Lease",
        "kube-system",
        ["engenho-", duty].concat(),
    )
}

fn number_of(lease: &ResourceValue) -> u64 {
    lease["spec"]["leaseTransitions"]
        .as_u64()
        .unwrap_or_default()
}

impl StoreMesh {
    /// The hold this work is done under, once a majority said that it is still
    /// the newest. Asked right before something outside the store is changed:
    /// there no order of writes refuses an older number. `None` when the work
    /// is done under no hold.
    ///
    /// # Errors
    ///
    /// [`StoreError::Unheld`] when somebody else was given it since, and
    /// [`StoreError::NotLinearizable`] when no majority answers in time.
    pub async fn still_held(&self) -> Result<Option<Under>, StoreError> {
        let Some(hold) = now() else {
            return Ok(None);
        };
        self.linearizable_revision(CONFIRMED_WITHIN)
            .await
            .map_err(|_| StoreError::NotLinearizable {
                leader: self.leader_known().0,
            })?;
        let stands = match &hold {
            Under::Order(term) => self.leads_in() == Some(*term),
            Under::Duty { duty, number } => self
                .duty(duty)
                .await
                .is_some_and(|given| given.number == *number),
        };
        if stands {
            Ok(Some(hold))
        } else {
            Err(StoreError::Unheld(hold))
        }
    }

    /// Who has `duty`. `None` when it was never given.
    pub async fn duty(&self, duty: &str) -> Option<Duty> {
        let (lease, meta) = self.get_with_meta(&place(duty)).await?;
        let member = lease["metadata"]["annotations"][MEMBER].as_str();
        Some(Duty {
            holder: member.and_then(|id| id.parse().ok()),
            number: number_of(&lease),
            at: meta.mod_revision,
        })
    }

    /// Give `duty` to this member, called `name`, or to nobody, if it still is
    /// as `was` says. Its number rises. Says whether it was given.
    ///
    /// The first time is the leader's, under [`Under::Order`]: only then is
    /// there no older number to be refused by.
    ///
    /// # Errors
    ///
    /// When the write could not be made.
    pub async fn give_duty(
        &self,
        duty: &str,
        was: Option<Duty>,
        to: Option<&str>,
    ) -> Result<bool, StoreError> {
        let key = place(duty);
        let now = engenho_types::time::now_rfc3339_utc();
        let member = to.map(|_| self.node_id().to_string());
        let lease = json!({
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": {
                "name": key.name,
                "namespace": "kube-system",
                "annotations": { MEMBER: member.unwrap_or_default() },
            },
            "spec": {
                "holderIdentity": to.unwrap_or_default(),
                "acquireTime": now,
                "leaseTransitions": was.map_or(0, |was| was.number) + 1,
            }
        });
        let given = self
            .propose(ResourceCommand::Put {
                key,
                value: lease,
                expected: was.map(|was| was.at),
                reason: Reason::Controller,
            })
            .await?;
        Ok(matches!(
            given.op,
            ResourceOp::Created | ResourceOp::Replaced
        ))
    }
}

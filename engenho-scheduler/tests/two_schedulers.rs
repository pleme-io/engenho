mod common;

use std::sync::Arc;

use async_trait::async_trait;
use engenho_scheduler::{Feasible, Scheduler, SchedulingStrategy};
use engenho_store::{ResourceKey, StoreMesh};
use serde_json::{Value, json};

struct Always(&'static str);

#[async_trait]
impl SchedulingStrategy for Always {
    fn name(&self) -> &'static str {
        "always"
    }

    async fn pick<'a>(&self, _pod: &'a Value, _feasible: &'a Feasible<'a>) -> String {
        self.0.into()
    }
}

/// Picks after `first` has placed everything it can.
struct TooLate {
    first: Scheduler,
    picks: &'static str,
}

#[async_trait]
impl SchedulingStrategy for TooLate {
    fn name(&self) -> &'static str {
        "too-late"
    }

    async fn pick<'a>(&self, _pod: &'a Value, _feasible: &'a Feasible<'a>) -> String {
        assert_eq!(self.first.tick().await.unwrap().bound.len(), 1);
        self.picks.into()
    }
}

fn scheduler(store: &Arc<StoreMesh>, strategy: impl SchedulingStrategy + 'static) -> Scheduler {
    Scheduler::new(store.clone(), strategy, None).with_silence(std::time::Duration::ZERO)
}

#[tokio::test]
async fn two_schedulers_cannot_both_place_one_pod() {
    let store = common::boot_store().await;
    for node in ["a", "b"] {
        common::put_node(&store, node, json!({}), json!([])).await;
    }
    let pod = json!({
        "kind": "Pod", "apiVersion": "v1", "metadata": { "name": "one" },
        "spec": { "containers": [] }
    });
    store
        .propose(engenho_store::command::ResourceCommand::put(
            ResourceKey::namespaced("", "v1", "Pod", "default", "one"),
            pod,
            engenho_store::command::Reason::Operator,
        ))
        .await
        .unwrap();

    let second = scheduler(
        &store,
        TooLate {
            first: scheduler(&store, Always("a")),
            picks: "b",
        },
    );
    let report = second.tick().await.unwrap();
    assert!(report.bound.is_empty(), "{report:?}");
    assert_eq!(report.moved, 1, "{report:?}");
    let pod = common::get_pod(&store, "one").await;
    assert_eq!(common::bound_node(&pod), Some("a"));

    drop(second);
    common::teardown(store).await;
}

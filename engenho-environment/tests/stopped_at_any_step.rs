#![allow(missing_docs, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use engenho_environment::{Environment, Maker, MakerError, Pod, Rules, Thing};
use engenho_kube_client::mock::MockKubeClient;
use engenho_types::client::{DeleteOptions, KubeClient, List, ListOptions};
use engenho_types::error::KubeError;
use engenho_types::kind::KubeResource;
use engenho_types::patch::Patch;
use engenho_types::watch::Watcher;
use serde_json::{Value, json};

const START: u64 = 1_798_545_600;

/// An API whose client dies after a number of writes: the last one was done,
/// and its answer never came.
#[derive(Clone)]
struct Dies {
    api: MockKubeClient,
    left: Arc<AtomicUsize>,
    made: Arc<Mutex<BTreeMap<String, usize>>>,
}

fn dead() -> KubeError {
    KubeError::Network("the maker is dead".into())
}

impl Dies {
    fn alive(&self) -> Result<(), KubeError> {
        match self.left.load(Ordering::SeqCst) {
            0 => Err(dead()),
            _ => Ok(()),
        }
    }

    fn answer<T>(&self, done: Result<T, KubeError>) -> Result<T, KubeError> {
        match self.left.fetch_sub(1, Ordering::SeqCst) {
            1 => Err(dead()),
            _ => done,
        }
    }
}

#[async_trait]
impl KubeClient for Dies {
    async fn get<R: KubeResource + Send + Sync + 'static>(
        &self,
        namespace: Option<&str>,
        name: &str,
    ) -> Result<R, KubeError> {
        self.alive()?;
        self.api.get(namespace, name).await
    }

    async fn list<R: KubeResource + Send + Sync + 'static>(
        &self,
        namespace: Option<&str>,
        opts: &ListOptions,
    ) -> Result<List<R>, KubeError> {
        self.alive()?;
        self.api.list(namespace, opts).await
    }

    async fn create<R: KubeResource + Send + Sync + 'static>(
        &self,
        resource: &R,
    ) -> Result<R, KubeError> {
        self.alive()?;
        let done = self.api.create(resource).await;
        if done.is_ok() {
            let name = [R::GVK.kind, "/", &resource.name()].concat();
            *self.made.lock().unwrap().entry(name).or_default() += 1;
        }
        self.answer(done)
    }

    async fn replace<R: KubeResource + Send + Sync + 'static>(
        &self,
        resource: &R,
    ) -> Result<R, KubeError> {
        self.alive()?;
        self.answer(self.api.replace(resource).await)
    }

    async fn patch<R: KubeResource + Send + Sync + 'static>(
        &self,
        namespace: Option<&str>,
        name: &str,
        patch: &Patch,
    ) -> Result<R, KubeError> {
        self.alive()?;
        self.answer(self.api.patch(namespace, name, patch).await)
    }

    async fn patch_status<R: KubeResource + Send + Sync + 'static>(
        &self,
        namespace: Option<&str>,
        name: &str,
        patch: &Patch,
    ) -> Result<R, KubeError> {
        self.alive()?;
        self.answer(self.api.patch_status(namespace, name, patch).await)
    }

    async fn delete<R: KubeResource + Send + Sync + 'static>(
        &self,
        namespace: Option<&str>,
        name: &str,
        opts: &DeleteOptions,
    ) -> Result<(), KubeError> {
        self.alive()?;
        self.answer(self.api.delete::<R>(namespace, name, opts).await)
    }

    fn watcher<R: KubeResource + Send + Sync + 'static>(&self) -> Box<dyn Watcher<R>> {
        self.api.watcher()
    }
}

struct Life {
    states: Vec<String>,
    made: BTreeMap<String, usize>,
    writes: usize,
    deaths: usize,
}

/// One environment from wanted to gone. The maker dies after `writes` writes,
/// and another takes its place.
async fn live(rules: &Rules, writes: usize) -> Life {
    let api = MockKubeClient::new();
    api.insert(Thing::<Environment>::from(json!({
        "metadata": { "name": "try", "uid": "u-1", "creationTimestamp": "2026-12-29T12:00:00Z" },
        "spec": { "ends": "1h", "contents": { "closures": [
            { "name": "web", "path": "/nix/store/x-web" },
            { "name": "db", "path": "/nix/store/x-db" }
        ] } }
    })));
    let made = Arc::default();
    let maker = |left: usize| {
        let client = Dies {
            api: api.clone(),
            left: Arc::new(AtomicUsize::new(left)),
            made: Arc::clone(&made),
        };
        (Arc::clone(&client.left), Maker::new(client, rules.clone()))
    };
    let mut now = UNIX_EPOCH + Duration::from_secs(START);
    let mut life = Life {
        states: Vec::new(),
        made: BTreeMap::new(),
        writes: 0,
        deaths: 0,
    };
    let (mut left, mut current) = maker(writes);
    for _ in 0..60 {
        now += Duration::from_secs(1);
        let before = left.load(Ordering::SeqCst);
        let steps = current.pass(now).await;
        life.writes += before - left.load(Ordering::SeqCst);
        if left.load(Ordering::SeqCst) == 0 {
            life.deaths += 1;
            (left, current) = maker(usize::MAX);
        } else {
            told(steps);
        }
        let seen = api
            .get::<Thing<Environment>>(None, "try")
            .await
            .unwrap()
            .text("/status/state")
            .to_owned();
        if !seen.is_empty() && life.states.last() != Some(&seen) {
            life.states.push(seen.clone());
        }
        match seen.as_str() {
            "proving" => all_ready(&api).await,
            "ready" => now = UNIX_EPOCH + Duration::from_secs(START + 3_600),
            "gone" => break,
            _ => {}
        }
    }
    assert!(pods(&api).await.is_empty(), "death after {writes} writes");
    life.made.clone_from(&made.lock().unwrap());
    life
}

fn told(steps: Result<Vec<(String, Result<engenho_environment::Next, MakerError>)>, MakerError>) {
    for (name, step) in steps.unwrap() {
        step.unwrap_or_else(|why| panic!("{name}: {why}"));
    }
}

async fn pods(api: &MockKubeClient) -> Vec<Thing<Pod>> {
    api.list::<Thing<Pod>>(None, &ListOptions::default())
        .await
        .unwrap()
        .items
}

async fn all_ready(api: &MockKubeClient) {
    let ready: Value =
        json!({ "status": { "conditions": [{ "type": "Ready", "status": "True" }] } });
    for pod in pods(api).await {
        let (namespace, name) = (pod.namespace(), pod.name());
        api.patch::<Thing<Pod>>(namespace.as_deref(), &name, &Patch::Merge(ready.clone()))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_maker_stopped_at_any_step_goes_on_where_it_was_and_makes_nothing_twice() {
    let rules = Rules::load().unwrap();
    let whole = live(&rules, usize::MAX).await;
    assert_eq!(whole.deaths, 0);
    assert_eq!(
        whole.states,
        ["making", "proving", "ready", "removing", "gone"]
    );
    assert_eq!(
        whole.made.keys().collect::<Vec<_>>(),
        [
            "Namespace/env-try",
            "NetworkPolicy/edge",
            "Pod/db",
            "Pod/web",
            "ResourceQuota/most"
        ]
    );
    for writes in 1..=whole.writes {
        let life = live(&rules, writes).await;
        assert_eq!(life.deaths, 1, "it died after {writes} writes");
        assert_eq!(life.states, whole.states, "death after {writes} writes");
        assert_eq!(life.made, whole.made, "death after {writes} writes");
        assert!(
            life.made.values().all(|times| *times == 1),
            "{:?}",
            life.made
        );
    }
}

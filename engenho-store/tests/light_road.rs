use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::hold::{Under, under};
use engenho_store::{
    Format, InProcessRouter, ResourceKey, Revision, StoreError, StoreMesh, WatchGone, WatchOpts,
    WatchSignal, WatchStream, default_config,
};
use engenho_types::written::{LightClass, STATUS_SEEN_AGAIN};
use serde_json::{Value, json};

const ROOM: u64 = 16;
const SOON: Duration = Duration::from_secs(20);

fn lease(namespace: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("coordination.k8s.io", "v1", "Lease", namespace, name)
}

fn put(key: ResourceKey, value: Value) -> ResourceCommand {
    ResourceCommand::put(key, value, Reason::Controller)
}

fn beat(node: &str, at: u64) -> ResourceCommand {
    put(
        lease("kube-node-lease", node),
        json!({"spec": {"renewTime": at}}),
    )
}

async fn three(room: u64) -> Vec<Arc<StoreMesh>> {
    three_that_keep(room, &[]).await
}

async fn three_that_keep(room: u64, always: &[LightClass]) -> Vec<Arc<StoreMesh>> {
    let meshes = members_of(&InProcessRouter::new(), 1..=3, room, always).await;
    begin(&meshes).await;
    meshes
}

async fn members_of(
    router: &InProcessRouter,
    ids: RangeInclusive<u64>,
    room: u64,
    always: &[LightClass],
) -> Vec<Arc<StoreMesh>> {
    let mut meshes = Vec::new();
    for id in ids {
        let mesh = StoreMesh::start(
            id,
            format!("n{id}"),
            router.clone(),
            default_config("light").unwrap(),
        )
        .await
        .unwrap()
        .with_always_kept(always.iter().copied().collect())
        .with_light_room(room);
        meshes.push(Arc::new(mesh));
    }
    meshes
}

async fn begin(meshes: &[Arc<StoreMesh>]) {
    let voters = meshes
        .iter()
        .map(|mesh| (mesh.node_id(), mesh.listen_addr().to_owned()))
        .collect();
    meshes[0].initialize_with_voters(voters).await.unwrap();
    leader(meshes).await;
}

async fn leader(meshes: &[Arc<StoreMesh>]) -> usize {
    until(async || {
        for (at, mesh) in meshes.iter().enumerate() {
            if mesh.is_leader().await {
                return Some(at);
            }
        }
        None
    })
    .await
}

async fn until<T>(mut ask: impl AsyncFnMut() -> Option<T>) -> T {
    tokio::time::timeout(SOON, async {
        loop {
            if let Some(answer) = ask().await {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("it never came")
}

async fn renewed(mesh: &StoreMesh, node: &str) -> Option<u64> {
    let held = mesh.get(&lease("kube-node-lease", node)).await?;
    held["spec"]["renewTime"].as_u64()
}

async fn next(watch: &mut WatchStream) -> Result<(u64, Value), WatchGone> {
    loop {
        let signal = tokio::time::timeout(SOON, watch.next())
            .await
            .expect("the watch is silent")
            .expect("the watch ended with no reason");
        if let WatchSignal::Event(event) = signal? {
            return Ok((event.resource_version, event.object));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_heartbeat_reaches_its_readers_and_no_quorum_log() {
    let meshes = three(ROOM).await;
    let led = leader(&meshes).await;
    let far = (led + 1) % 3;
    meshes[far].propose(beat("n1", 0)).await.unwrap();
    for mesh in &meshes {
        until(async || renewed(mesh, "n1").await).await;
    }

    let mut watches = Vec::new();
    for mesh in &meshes {
        let from = mesh.current_revision().await;
        watches.push(
            mesh.watch_from(WatchOpts::from_revision(from))
                .await
                .unwrap(),
        );
    }
    let before = meshes[led].last_applied_index().await;
    let beats = 10 * ROOM;
    for at in 1..=beats {
        let from = &meshes[usize::try_from(at).unwrap() % 3];
        let done = from.propose(beat("n1", at)).await.unwrap();
        assert!(from.current_revision().await.get() >= done.revision);
        assert_eq!(renewed(from, "n1").await, Some(at), "read your own write");
    }
    let logged = meshes[led].last_applied_index().await - before;
    assert!(
        logged <= beats / ROOM + 1,
        "{beats} heartbeats logged {logged}"
    );

    for (at, watch) in watches.iter_mut().enumerate() {
        let mut last = 0;
        for expected in 1..=beats {
            let (number, seen) = next(watch).await.unwrap();
            assert_eq!(seen["spec"]["renewTime"], expected, "watch at node {at}");
            assert!(number > last, "{number} after {last}");
            last = number;
        }
    }

    let logged = meshes[led].last_applied_index().await;
    meshes[far]
        .propose(put(lease("kube-system", "scheduler"), json!({"spec": {}})))
        .await
        .unwrap();
    assert_eq!(meshes[led].last_applied_index().await, logged + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_reader_sees_kept_and_light_writes_in_one_order() {
    let meshes = three(ROOM).await;
    let led = leader(&meshes).await;
    meshes[led].propose(beat("n1", 0)).await.unwrap();
    for mesh in &meshes {
        until(async || renewed(mesh, "n1").await).await;
    }
    let mut watches = Vec::new();
    for mesh in &meshes {
        let from = mesh.current_revision().await;
        watches.push(
            mesh.watch_from(WatchOpts::from_revision(from))
                .await
                .unwrap(),
        );
    }
    let config = |at: u64| {
        put(
            ResourceKey::namespaced("", "v1", "ConfigMap", "default", "c"),
            json!({"data": {"at": at}}),
        )
    };
    for at in 1..=60 {
        meshes[led].propose(beat("n1", at)).await.unwrap();
        meshes[led].propose(config(at)).await.unwrap();
    }
    for watch in &mut watches {
        let mut last = 0;
        loop {
            match next(watch).await {
                Ok((number, seen)) => {
                    assert!(number > last, "{number} after {last}");
                    last = number;
                    if seen["data"]["at"] == 60 {
                        break;
                    }
                }
                Err(gone) => {
                    assert!(matches!(gone, WatchGone::CompactedTooOld { .. }), "{gone}");
                    break;
                }
            }
        }
    }
    for mesh in &meshes {
        until(async || (renewed(mesh, "n1").await == Some(60)).then_some(())).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watch_from_before_a_new_leader_lists_again() {
    let meshes = three(ROOM).await;
    let led = leader(&meshes).await;
    let mut newest = 0;
    for at in 0..5 {
        newest = meshes[led].propose(beat("n1", at)).await.unwrap().revision;
    }
    let stays = (led + 1) % 3;
    for mesh in &meshes {
        until(async || (renewed(mesh, "n1").await == Some(4)).then_some(())).await;
    }
    let from = Revision(newest);
    let mut sees = meshes[stays]
        .watch_from(WatchOpts::from_revision(from))
        .await
        .unwrap();
    let mut blind = meshes[stays]
        .watch_from(WatchOpts {
            sees_light: false,
            ..WatchOpts::from_revision(from)
        })
        .await
        .unwrap();

    let next_leader = (led + 2) % 3;
    until(async || {
        meshes[next_leader].campaign().await.ok()?;
        meshes[next_leader].is_leader().await.then_some(())
    })
    .await;
    let done = until(async || meshes[next_leader].propose(beat("n2", 9)).await.ok()).await;
    assert!(done.revision > newest);

    let (number, seen) = next(&mut sees).await.unwrap();
    assert!(number > newest);
    assert_eq!(seen["metadata"]["name"], "n2", "nothing it saw was lost");
    for mesh in &meshes {
        until(async || renewed(mesh, "n2").await).await;
        let again = mesh.watch_from(WatchOpts::from_revision(from)).await;
        assert!(matches!(again, Err(WatchGone::CompactedTooOld { .. })));
    }

    let kept = put(
        ResourceKey::namespaced("", "v1", "ConfigMap", "default", "c"),
        json!({"data": {"x": "y"}}),
    );
    meshes[next_leader].propose(kept).await.unwrap();
    loop {
        let (number, seen) = next(&mut blind).await.unwrap();
        assert!(number > newest);
        if seen["data"]["x"] == "y" {
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_no_room_every_heartbeat_is_kept() {
    let meshes = three(0).await;
    let led = leader(&meshes).await;
    meshes[led].propose(beat("n1", 0)).await.unwrap();
    let before = meshes[led].last_applied_index().await;
    for at in 1..=5 {
        meshes[(led + 1) % 3].propose(beat("n1", at)).await.unwrap();
    }
    assert_eq!(meshes[led].last_applied_index().await, before + 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fact_that_cannot_be_seen_again_is_always_kept_by_the_quorum() {
    let facts = [
        (
            "batch",
            "Job",
            json!({"status": {"succeeded": 1, "completionTime": "t"}}),
        ),
        (
            "",
            "PersistentVolumeClaim",
            json!({"status": {"phase": "Bound"}}),
        ),
        (
            "",
            "PersistentVolume",
            json!({"spec": {"claimRef": {"name": "c"}}}),
        ),
        (
            "",
            "Service",
            json!({"status": {"loadBalancer": {"ingress": [{"ip": "1.2.3.4"}]}}}),
        ),
        (
            "policy",
            "PodDisruptionBudget",
            json!({"status": {"disruptionsAllowed": 1}}),
        ),
        ("", "Pod", json!({"status": {"phase": "Succeeded"}})),
        (
            "coordination.k8s.io",
            "Lease",
            json!({"spec": {"holderIdentity": "me"}}),
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let open = async || {
        let config = default_config("facts").unwrap();
        let router = InProcessRouter::new();
        let path = dir.path().join("store");
        let (mesh, _) = StoreMesh::start_or_resume(1, "n1".into(), router, config, path)
            .await
            .unwrap();
        let mesh = mesh.with_light_room(ROOM);
        assert!(mesh.wait_for_leadership(SOON).await);
        mesh
    };
    let key = |group: &str, kind: &str| {
        ResourceKey::namespaced(group, "v1", kind, "default", kind.to_lowercase())
    };

    let mesh = open().await;
    mesh.propose(beat("n1", 1)).await.unwrap();
    let mut newest = 0;
    for (group, kind, fact) in &facts {
        let before = mesh.last_applied_index().await;
        mesh.propose(put(key(group, kind), json!({"metadata": {}})))
            .await
            .unwrap();
        let patch = ResourceCommand::patch(key(group, kind), fact.clone(), Reason::Controller);
        newest = mesh.propose(patch).await.unwrap().revision;
        assert_eq!(mesh.last_applied_index().await, before + 2, "{kind}");
    }
    assert_eq!(renewed(&mesh, "n1").await, Some(1));
    mesh.terminate().await.unwrap();

    let mesh = open().await;
    assert_eq!(renewed(&mesh, "n1").await, None, "a heartbeat is not kept");
    for (group, kind, fact) in &facts {
        let held = mesh.get(&key(group, kind)).await.expect(kind);
        let (part, said) = fact.as_object().unwrap().iter().next().unwrap();
        for (field, value) in said.as_object().unwrap() {
            assert_eq!(&held[part][field], value, "{kind}");
        }
    }
    let again = mesh.propose(beat("n1", 2)).await.unwrap();
    assert!(again.revision > newest, "{} after {newest}", again.revision);
    mesh.terminate().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_status_that_can_be_seen_again_is_not_kept_by_the_quorum() {
    let meshes = three(ROOM).await;
    let led = leader(&meshes).await;
    let deployment = ResourceKey::namespaced("apps", "v1", "Deployment", "default", "d");
    let body = json!({"spec": {"replicas": 1}, "status": {"readyReplicas": 0}});
    meshes[led]
        .propose(put(deployment.clone(), body))
        .await
        .unwrap();
    let seen = |at: u64| {
        ResourceCommand::patch(
            deployment.clone(),
            json!({"status": {"readyReplicas": at}}),
            Reason::Controller,
        )
    };
    meshes[led].propose(seen(1)).await.unwrap();

    let before = meshes[led].last_applied_index().await;
    let times = 10 * ROOM;
    for at in 2..times + 2 {
        let from = &meshes[usize::try_from(at).unwrap() % 3];
        from.propose(seen(at)).await.unwrap();
        let held = from.get(&deployment).await.unwrap();
        assert_eq!(held["status"]["readyReplicas"], at, "read your own write");
    }
    let logged = meshes[led].last_applied_index().await - before;
    assert!(
        logged <= times / ROOM + 1,
        "{times} statuses logged {logged}"
    );

    let asked = ResourceCommand::patch(
        deployment.clone(),
        json!({"spec": {"replicas": 5}}),
        Reason::Operator,
    );
    let done = meshes[led].propose(asked).await.unwrap();
    for mesh in &meshes {
        assert!(mesh.wait_for_revision(Revision(done.revision), SOON).await);
        let held = mesh.get(&deployment).await.unwrap();
        assert_eq!(held["spec"]["replicas"], 5);
        assert_eq!(held["status"]["readyReplicas"], times + 1);
    }

    let job = ResourceKey::namespaced("batch", "v1", "Job", "default", "j");
    meshes[led]
        .propose(put(job.clone(), json!({"spec": {}})))
        .await
        .unwrap();
    let before = meshes[led].last_applied_index().await;
    let ended = json!({"status": {"succeeded": 1}});
    meshes[led]
        .propose(ResourceCommand::patch(job, ended, Reason::Controller))
        .await
        .unwrap();
    assert!(
        meshes[led].last_applied_index().await > before,
        "a job that ended is a fact"
    );
}

async fn define(mesh: &StoreMesh, kind: &str, annotations: Value) {
    let plural = format!("{}s", kind.to_lowercase());
    let name = format!("{plural}.example.io");
    let key = ResourceKey {
        group: "apiextensions.k8s.io".into(),
        version: "v1".into(),
        kind: "CustomResourceDefinition".into(),
        namespace: None,
        name: name.clone(),
    };
    let body = json!({
        "metadata": {"name": name, "annotations": annotations},
        "spec": {"group": "example.io", "names": {"kind": kind, "plural": plural}}
    });
    mesh.propose(put(key, body)).await.unwrap();
}

async fn logged_by(mesh: &StoreMesh, key: &ResourceKey, field: &str) -> u64 {
    let before = mesh.last_applied_index().await;
    for at in 1..=ROOM {
        let status = json!({"status": {field: at}});
        mesh.propose(ResourceCommand::patch(
            key.clone(),
            status,
            Reason::Controller,
        ))
        .await
        .unwrap();
        let held = mesh.get(key).await.unwrap();
        assert_eq!(held["status"][field], at);
    }
    mesh.last_applied_index().await - before
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_custom_kind_says_how_its_state_may_travel() {
    let meshes = three(ROOM).await;
    let mesh = &meshes[leader(&meshes).await];
    let key = ResourceKey::namespaced("example.io", "v1", "Robot", "default", "r");
    let body = json!({"spec": {}, "status": {"battery": 0, "serial": 0}});
    mesh.propose(put(key.clone(), body)).await.unwrap();
    assert_eq!(logged_by(mesh, &key, "battery").await, ROOM, "unnamed");

    define(mesh, "Robot", json!({})).await;
    assert_eq!(
        logged_by(mesh, &key, "battery").await,
        ROOM,
        "it said nothing"
    );
    define(mesh, "Robot", json!({STATUS_SEEN_AGAIN: "some"})).await;
    assert_eq!(logged_by(mesh, &key, "battery").await, ROOM, "not a rule");

    define(mesh, "Robot", json!({STATUS_SEEN_AGAIN: "all but serial"})).await;
    assert!(logged_by(mesh, &key, "battery").await <= 2);
    assert!(logged_by(mesh, &key, "serial").await >= ROOM, "a fact");

    define(mesh, "Robot", json!({})).await;
    assert_eq!(logged_by(mesh, &key, "battery").await, ROOM, "taken back");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_setting_puts_any_class_back_on_the_strict_log() {
    let subjects = |class| match class {
        LightClass::Heartbeat => lease("kube-node-lease", "n"),
        LightClass::Event => ResourceKey::namespaced("", "v1", "Event", "default", "e"),
        LightClass::Status => ResourceKey::namespaced("apps", "v1", "Deployment", "default", "d"),
        LightClass::CustomStatus => {
            ResourceKey::namespaced("example.io", "v1", "Robot", "default", "r")
        }
    };
    for kept in LightClass::ALL {
        let meshes = three_that_keep(ROOM, &[kept]).await;
        let mesh = &meshes[leader(&meshes).await];
        define(mesh, "Robot", json!({STATUS_SEEN_AGAIN: "all"})).await;
        for class in LightClass::ALL {
            let key = subjects(class);
            let body = json!({"status": {"readyReplicas": 0}});
            mesh.propose(put(key.clone(), body)).await.unwrap();
            let logged = logged_by(mesh, &key, "readyReplicas").await;
            if class == kept {
                assert_eq!(logged, ROOM, "{class:?} is kept");
            } else {
                assert!(
                    logged <= 2,
                    "{class:?} logged {logged} while {kept:?} is kept"
                );
            }
        }
        for mesh in meshes {
            Arc::into_inner(mesh).unwrap().terminate().await.unwrap();
        }
    }
}

fn namespace(name: &str) -> ResourceKey {
    ResourceKey::cluster_scoped("", "v1", "Namespace", name)
}

async fn end_of_a_namespace(mesh: &StoreMesh, name: &str) -> bool {
    let held = json!({"metadata": {"name": name}, "spec": {"finalizers": ["kubernetes"]}});
    mesh.propose(put(namespace(name), held)).await.unwrap();
    mesh.propose(ResourceCommand::delete(namespace(name), Reason::Operator))
        .await
        .unwrap();
    mesh.get(&namespace(name)).await.is_none()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_rule_is_written_only_when_every_member_can_read_it() {
    let router = InProcessRouter::new();
    let mut meshes = members_of(&router, 1..=4, ROOM, &[]).await;
    let guest = meshes.pop().unwrap();
    let last = &meshes[2];
    let old = Format::numbered(1);
    last.read_only(old);
    guest.read_only(old);
    begin(&meshes).await;

    let led = &meshes[leader(&meshes).await];
    let from = &meshes[(leader(&meshes).await + 1) % 3];
    assert_eq!(led.all_read().await, old);
    from.propose(beat("n1", 0)).await.unwrap();
    let before = led.last_applied_index().await;
    for at in 1..=ROOM {
        from.propose(beat("n1", at)).await.unwrap();
    }
    assert_eq!(
        led.last_applied_index().await - before,
        ROOM,
        "each heartbeat is an entry the old member reads"
    );
    assert!(
        end_of_a_namespace(from, "old").await,
        "the rules of the oldest member decide"
    );

    last.read_only(Format::NEWEST);
    until(async || (led.all_read().await == Format::NEWEST).then_some(())).await;
    until(async || (from.all_read().await == Format::NEWEST).then_some(())).await;
    assert!(!end_of_a_namespace(from, "new").await);
    for at in 1..=ROOM {
        from.propose(beat("n1", at)).await.unwrap();
    }
    let before = led.last_applied_index().await;
    for at in 1..=ROOM {
        from.propose(beat("n1", at)).await.unwrap();
    }
    assert!(led.last_applied_index().await - before <= 2);

    let refused = led.admit(4, "n4".into()).await.unwrap_err().to_string();
    assert!(refused.contains("start a newer engenho"), "{refused}");
    guest.read_only(Format::NEWEST);
    led.admit(4, "n4".into()).await.unwrap();
    until(async || renewed(&guest, "n1").await.filter(|at| *at == ROOM)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_reads_light_entries_and_no_newer_rule_keeps_up() {
    let router = InProcessRouter::new();
    let meshes = members_of(&router, 1..=3, ROOM, &[]).await;
    for mesh in &meshes[1..] {
        mesh.read_only(Format::LIGHT);
    }
    begin(&meshes).await;
    let led = &meshes[leader(&meshes).await];
    assert_eq!(led.all_read().await, Format::LIGHT);
    for at in 1..=ROOM * 2 {
        led.propose(beat("n1", at)).await.unwrap();
    }
    led.propose(put(
        namespace("kept"),
        json!({"metadata": {"name": "kept"}}),
    ))
    .await
    .unwrap();
    for mesh in &meshes {
        until(async || renewed(mesh, "n1").await.filter(|at| *at == ROOM * 2)).await;
        until(async || mesh.get(&namespace("kept")).await).await;
    }
}

#[tokio::test]
async fn what_is_held_is_changed_only_under_its_newest_number() {
    const DUTY: &str = "places";
    let meshes = three(ROOM).await;
    let leads = meshes[leader(&meshes).await].clone();
    let had = meshes
        .iter()
        .find(|mesh| mesh.node_id() != leads.node_id())
        .unwrap()
        .clone();
    let map = |name: &str| ResourceKey::namespaced("", "v1", "ConfigMap", "default", name);
    let is = |by: &str| json!({"apiVersion": "v1", "kind": "ConfigMap", "data": {"by": by}});
    had.propose(put(map("one"), is("nobody"))).await.unwrap();
    had.propose(beat("n", 1)).await.unwrap();

    let term = leads.leads_in().unwrap();
    let first = under(
        Under::Order(term),
        leads.give_duty(DUTY, None, Some("first")),
    );
    assert!(first.await.unwrap());
    let was = leads.duty(DUTY).await;
    assert!(
        had.wait_for_revision(leads.current_revision().await, SOON)
            .await
    );
    assert!(had.give_duty(DUTY, was, Some("second")).await.unwrap());
    let older = had.duty(DUTY).await;
    let number = older.unwrap().number;
    assert_eq!(number, was.unwrap().number + 1);
    let under_it = |number| Under::Duty {
        duty: DUTY.into(),
        number,
    };
    let every_write = || {
        [
            put(map("new"), is("it")),
            put(map("one"), is("it")),
            ResourceCommand::patch(
                map("one"),
                json!({"data": {"by": "it"}}),
                Reason::Controller,
            ),
            ResourceCommand::delete(map("one"), Reason::Controller),
            beat("n", 2),
        ]
    };
    under(under_it(number), had.propose(put(map("one"), is("holder"))))
        .await
        .unwrap();

    assert!(
        leads
            .wait_for_revision(had.current_revision().await, SOON)
            .await
    );
    assert!(leads.give_duty(DUTY, older, Some("first")).await.unwrap());
    let before = leads.current_revision().await;
    for stale in [
        under_it(number),
        under_it(number + 2),
        Under::Order(term + 1),
    ] {
        for by in [&had, &leads] {
            for command in every_write() {
                let refused = under(stale.clone(), by.propose(command)).await;
                assert!(
                    matches!(&refused, Err(StoreError::Unheld(what)) if *what == stale),
                    "{stale}: {refused:?}"
                );
            }
        }
    }
    assert_eq!(
        leads.current_revision().await,
        before,
        "nothing was written"
    );
    for newest in [under_it(number + 1), Under::Order(term)] {
        for command in every_write() {
            under(newest.clone(), had.propose(command)).await.unwrap();
        }
    }
}

//! store-08 — what a unit of work read is observed, not inferred from its
//! source.
//!
//! A controller's declared reads are checked today by a census that LEXES
//! its source for reads written with a literal kind. That census is blind to
//! exactly the reads most likely to be undeclared: a kind computed at run
//! time, a read made through a helper elsewhere, a read made by something
//! the controller calls. This suite pins the tap that sees them, through a
//! REAL mesh, by asking for kinds and then asking what was observed.
//!
//! | behaviour | why it is not an implementation detail |
//! |---|---|
//! | the kinds a recorded future asked for are the kinds observed | the observation is the evidence a declaration is checked against |
//! | a `get` of an absent object still counts as a read of its kind | a read is the question asked, not the answer; a controller that reads a kind only to find nothing still sleeps through its changes if it did not declare it |
//! | the same reads outside a recording are observed by nobody | a tap that survived its future would attribute one unit of work's reads to the next |
//! | an unfiltered watch is observed as unbounded, never as nothing | otherwise "what it read is within what it declared" passes, having checked nothing, for every watch-driven unit of work |

use std::time::Duration;

use engenho_store::{
    Gvk, InProcessRouter, ObservedReads, Reason, ResourceCommand, ResourceKey, StoreMesh,
    WatchOpts, default_config, recording_reads,
};

fn pod_key() -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", "podinfo")
}

fn kinds(observed: &ObservedReads) -> Vec<Gvk> {
    observed
        .kinds()
        .expect("every read named a kind, so the observation is bounded")
        .iter()
        .cloned()
        .collect()
}

async fn leading_mesh(cluster: &str) -> StoreMesh {
    let mesh = StoreMesh::start(
        1,
        "in-process://1".into(),
        InProcessRouter::new(),
        default_config(cluster).expect("config"),
    )
    .await
    .expect("start");
    mesh.initialize_singleton().await.expect("initialize");
    assert!(
        mesh.wait_for_leadership(Duration::from_secs(5)).await,
        "a sole voter must lead before it can be written to"
    );
    mesh
}

/// A `get` of a stored core/v1 Pod and a `list` of apps/v1 Deployments —
/// which are not there — are observed as exactly those two kinds.
///
/// The Deployment list is deliberately empty: a read is recorded for the
/// question, not for the answer, because a controller that finds nothing
/// today still needs waking when something lands tomorrow.
#[tokio::test]
async fn a_recording_names_the_kinds_that_were_asked_for() {
    let mesh = leading_mesh("read-tap-asked-for").await;
    mesh.propose(ResourceCommand::put(
        pod_key(),
        serde_json::json!({"metadata": {"name": "podinfo", "namespace": "default"}}),
        Reason::Controller,
    ))
    .await
    .expect("seed the pod");

    let ((pod, deployments), observed) = recording_reads(async {
        let pod = mesh.get(&pod_key()).await;
        let deployments = mesh.list("apps", "v1", "Deployment", None).await;
        (pod, deployments)
    })
    .await;

    assert!(pod.is_some(), "the seeded pod is there to be read");
    assert!(deployments.is_empty(), "no Deployment was ever written");
    assert_eq!(
        kinds(&observed),
        vec![
            Gvk::new("", "v1", "Pod"),
            Gvk::new("apps", "v1", "Deployment")
        ],
        "the observation must name both kinds asked for, including the one \
         that answered nothing"
    );
    assert!(
        !observed.reads_every(),
        "every read named a kind, so nothing is unbounded"
    );

    mesh.terminate().await.expect("terminate");
}

/// The same two reads made outside any recording are observed by nobody: a
/// later recording over a future that reads nothing answers nothing.
#[tokio::test]
async fn reads_outside_a_recording_belong_to_no_recording() {
    let mesh = leading_mesh("read-tap-outside").await;

    let _ = mesh.get(&pod_key()).await;
    let _ = mesh.list("apps", "v1", "Deployment", None).await;

    let ((), observed) = recording_reads(async {}).await;
    assert_eq!(
        observed,
        ObservedReads::default(),
        "a read made before the recording was attributed to it"
    );

    // And a recording that ends does not keep recording: reads after it are
    // no more attributed to it than reads before it were.
    let ((), during) = recording_reads(async {
        mesh.get(&pod_key()).await;
    })
    .await;
    assert_eq!(kinds(&during), vec![Gvk::new("", "v1", "Pod")]);
    let _ = mesh.list("apps", "v1", "Deployment", None).await;
    assert_eq!(
        kinds(&during),
        vec![Gvk::new("", "v1", "Pod")],
        "the answer changed after the recording it came from had ended"
    );

    mesh.terminate().await.expect("terminate");
}

/// A watch names no kind and carries every kind, so it is observed as
/// unbounded. The trap this closes: recorded as nothing, a watch-driven unit
/// of work would be observed to read nothing at all, and any check that what
/// it read is within what it declared would pass without checking anything.
#[tokio::test]
async fn an_unfiltered_watch_is_observed_as_unbounded() {
    let mesh = leading_mesh("read-tap-watch").await;

    let (stream, observed) = recording_reads(async {
        mesh.watch_from(WatchOpts::from_revision(mesh.current_revision().await))
            .await
    })
    .await;
    drop(stream.expect("a watch from the current revision registers"));

    assert!(
        observed.reads_every(),
        "a watch hands over every kind, so the observation must say so"
    );
    assert_eq!(
        observed.kinds(),
        None,
        "an unbounded observation must not answer with a set a caller could \
         read as the whole of it"
    );

    mesh.terminate().await.expect("terminate");
}

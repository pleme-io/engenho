#![allow(missing_docs, clippy::unwrap_used)]

use engenho_environment::{Edge, Facts, Found, Hand, MARK, Next, Rules};
use serde_json::{Value, json};

fn declared(contents: &Value) -> Value {
    json!({
        "metadata": { "name": "try", "uid": "u-1" },
        "spec": { "place": "namespace", "contents": contents, "most": { "memoryMiB": 512 } }
    })
}

fn at_first(environment: Value) -> Facts {
    Facts {
        environment,
        state: "wanted".into(),
        step: String::new(),
        in_state: 0,
        now: 1_000,
        until: 2_000,
        until_text: "2026-12-29T12:00:00Z".into(),
        found: Vec::new(),
        edge: Edge::Closed,
    }
}

async fn ask(rules: &Rules, facts: &Facts) -> Next {
    let next = rules.next(facts).await.unwrap();
    assert_eq!(next, rules.next(facts).await.unwrap(), "the same facts");
    next
}

/// Do what was said in a world that is only a list.
fn done(facts: &mut Facts, next: &Next) {
    for hand in &next.hands {
        match hand {
            Hand::Make { object } => {
                assert_eq!(object["metadata"]["labels"][MARK], "u-1", "{object}");
                assert_eq!(object["metadata"]["ownerReferences"][0]["uid"], "u-1");
                facts.found.push(Found {
                    kind: object["kind"].as_str().unwrap().into(),
                    namespace: object["metadata"]["namespace"].as_str().map(str::to_owned),
                    name: object["metadata"]["name"].as_str().unwrap().into(),
                    ready: false,
                    held: false,
                    going: false,
                    uid: String::new(),
                });
            }
            Hand::Remove { kind, .. } => {
                if kind == "Namespace" {
                    facts.found.clear();
                } else {
                    facts.found.retain(|thing| thing.kind != *kind);
                }
            }
        }
    }
    facts.state.clone_from(&next.state);
    facts.step.clone_from(&next.step);
}

#[tokio::test]
async fn what_an_environment_needs_next_is_decided_in_blue_and_touches_nothing() {
    let rules = Rules::load().unwrap();
    let contents = json!({ "closures": [{ "name": "web", "path": "/nix/store/x-web" }] });
    let mut facts = at_first(declared(&contents));
    let mut life = Vec::new();
    loop {
        let next = ask(&rules, &facts).await;
        life.push((next.state.clone(), next.step.clone()));
        let waits = next.hands.is_empty();
        done(&mut facts, &next);
        match next.state.as_str() {
            "gone" => break,
            "ready" => facts.now = facts.until,
            "proving" if waits => facts.found.iter_mut().for_each(|thing| {
                thing.ready = true;
                thing.held = thing.kind == "NetworkPolicy";
            }),
            _ => {}
        }
        assert!(life.len() < 20, "it never ends: {life:?}");
    }
    let life: Vec<(&str, &str)> = life.iter().map(|(a, b)| (&**a, &**b)).collect();
    assert_eq!(
        life,
        [
            ("making", "its namespace is made"),
            ("making", "its edge is closed"),
            ("making", "its limits are put in place"),
            ("proving", "what it holds is started"),
            ("proving", "it waits for web"),
            ("ready", "all it holds is ready"),
            ("removing", "its time is up"),
            ("gone", "its time is up"),
        ]
    );
    facts.now = 0;
    let after = ask(&rules, &facts).await;
    assert_eq!((after.state.as_str(), after.hands.len()), ("gone", 0));
}

#[tokio::test]
async fn an_environment_that_asks_for_what_is_not_built_gets_a_reason_and_nothing_else() {
    let rules = Rules::load().unwrap();
    for (part, value) in [
        ("place", json!("machine")),
        ("place", json!("cloud")),
        ("egress", json!(["example.com"])),
        ("seed", json!("copied")),
    ] {
        let mut environment = declared(&json!({}));
        environment["spec"][part] = value.clone();
        let next = ask(&rules, &at_first(environment)).await;
        assert_eq!(next.state, "removing", "{part} {value}");
        assert!(next.hands.is_empty(), "{part} {value}: {:?}", next.hands);
        assert!(next.step.starts_with("this maker"), "{}", next.step);
    }
}

#[tokio::test]
async fn an_environment_that_is_open_makes_no_edge_and_learns_every_name() {
    let rules = Rules::load().unwrap();
    for (edge, names, second) in [
        (Edge::Closed, json!("own"), "NetworkPolicy"),
        (Edge::Open, Value::Null, "ResourceQuota"),
    ] {
        let mut facts = at_first(declared(&json!({})));
        facts.edge = edge;
        let made = |next: &Next| match &next.hands[..] {
            [Hand::Make { object }] => object.clone(),
            other => panic!("{edge:?}: {other:?}"),
        };
        let first = ask(&rules, &facts).await;
        let space = made(&first);
        assert_eq!(space["metadata"]["annotations"]["engenho.io/names"], names);
        done(&mut facts, &first);
        assert_eq!(made(&ask(&rules, &facts).await)["kind"], second);
    }
}

#[tokio::test]
async fn nothing_behind_an_airgap_is_started_before_a_kernel_holds_the_edge() {
    let rules = Rules::load().unwrap();
    let contents = json!({ "closures": [{ "name": "web", "path": "/nix/store/x-web" }] });
    let mut environment = declared(&contents);
    environment["spec"]["airgap"] = json!(true);
    let mut facts = at_first(environment);
    facts.edge = Edge::Open;
    let mut life = Vec::new();
    loop {
        let next = ask(&rules, &facts).await;
        for hand in &next.hands {
            if let Hand::Make { object } = hand
                && object["kind"] == "Namespace"
            {
                let notes = &object["metadata"]["annotations"];
                assert_eq!(notes["engenho.io/airgap"], "closed");
                assert_eq!(notes["engenho.io/names"], "own");
            }
        }
        life.push(next.step.clone());
        done(&mut facts, &next);
        if next.hands.is_empty() {
            break;
        }
    }
    let shut = "it waits until a kernel holds its edge";
    assert_eq!(
        life[1..],
        ["its edge is closed", "its limits are put in place", shut]
    );
    assert!(facts.found.iter().all(|thing| thing.kind != "Pod"));
    assert_eq!(facts.state, "making");

    let edge = |thing: &&mut Found| thing.kind == "NetworkPolicy";
    facts.found.iter_mut().find(edge).unwrap().held = true;
    let next = ask(&rules, &facts).await;
    assert_eq!(next.step, "what it holds is started");

    facts.found.iter_mut().find(edge).unwrap().held = false;
    facts.in_state = 1_801;
    assert_eq!(
        ask(&rules, &facts).await.state,
        "removing",
        "it is given up"
    );
}

#[tokio::test]
async fn an_environment_that_asks_for_no_airgap_has_none() {
    let rules = Rules::load().unwrap();
    for said in [Value::Null, json!(false)] {
        let mut environment = declared(&json!({}));
        environment["spec"]["airgap"] = said;
        let next = ask(&rules, &at_first(environment)).await;
        let [Hand::Make { object }] = &next.hands[..] else {
            panic!("{next:?}");
        };
        assert!(object["metadata"]["annotations"]["engenho.io/airgap"].is_null());
    }
}

#[tokio::test]
async fn a_state_that_takes_too_long_ends_and_a_ready_one_does_not() {
    let rules = Rules::load().unwrap();
    for (state, ends) in [
        ("wanted", true),
        ("making", true),
        ("proving", true),
        ("ready", false),
    ] {
        let mut facts = at_first(declared(&json!({})));
        facts.state = state.into();
        facts.in_state = 1_801;
        facts.found = vec![Found {
            kind: "Namespace".into(),
            namespace: None,
            name: "env-try".into(),
            ready: false,
            held: false,
            going: false,
            uid: String::new(),
        }];
        let next = ask(&rules, &facts).await;
        assert_eq!(next.state == "removing", ends, "{state}: {next:?}");
    }
}

#[tokio::test]
async fn an_environment_that_would_pass_its_most_is_refused_before_it_starts() {
    let rules = Rules::load().unwrap();
    let web = |memory: u64| json!({ "name": "web", "path": "/nix/store/x", "memoryMiB": memory });
    let two = json!({ "closures": [web(200), web(200)] });
    let cases = [
        (json!({ "memoryMiB": 400 }), "2h", None),
        (
            json!({ "memoryMiB": 399 }),
            "2h",
            Some("it needs 400 memoryMiB, and its most is 399"),
        ),
        (json!({ "hours": 2 }), "120m", None),
        (
            json!({ "hours": 2 }),
            "121m",
            Some("it needs 3 hours, and its most is 2"),
        ),
        (
            json!({}),
            "2d",
            Some("it needs 48 hours, and its most is 24"),
        ),
    ];
    for (most, ends, refused) in cases {
        let mut environment = declared(&two);
        environment["spec"]["most"] = most.clone();
        environment["spec"]["ends"] = json!(ends);
        let mut facts = at_first(environment);
        let next = ask(&rules, &facts).await;
        let Some(why) = refused else {
            assert_eq!(next.state, "making", "{most} {ends}: {next:?}");
            continue;
        };
        assert_eq!((next.step.as_str(), next.hands.len()), (why, 0));
        done(&mut facts, &next);
        let next = ask(&rules, &facts).await;
        assert_eq!((next.state.as_str(), next.step.as_str()), ("gone", why));
        assert!(next.hands.is_empty());
    }
}

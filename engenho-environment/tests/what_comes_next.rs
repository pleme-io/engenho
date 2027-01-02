#![allow(missing_docs, clippy::unwrap_used)]

use engenho_environment::{Edge, Facts, Found, Hand, MARK, Next, Rules, Tries, Unshown};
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
        tries: Tries::default(),
        counted: None,
    }
}

async fn ask(rules: &Rules, facts: &Facts) -> Next {
    let next = rules.next(facts).await.unwrap();
    assert_eq!(next, rules.next(facts).await.unwrap(), "the same facts");
    next
}

fn roads_of(pod: &Value) -> Vec<String> {
    let words = pod["spec"]["containers"][0]["command"].as_array();
    let words: Vec<&str> = words
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let pairs = words.windows(2).filter(|pair| pair[0] == "--road");
    pairs.map(|pair| pair[1].to_owned()).collect()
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
                    roads: roads_of(object),
                    host: Some("192.0.2.1".into()),
                    address: (object["kind"] == "Pod").then(|| "10.0.0.7".into()),
                    closes: match object["kind"].as_str() {
                        Some("NetworkPolicy") => object["spec"].clone(),
                        Some("Namespace") => {
                            object["metadata"]["annotations"]["engenho.io/airgap"].clone()
                        }
                        _ => Value::Null,
                    },
                    ..Found::default()
                });
            }
            Hand::Try { roads, ended, .. } => {
                facts.counted = Some(ended.unwrap_or_default());
                let tried = roads
                    .iter()
                    .map(|road| json!({ "road": road, "outside": "open" }));
                let tried: Vec<Value> = tried.collect();
                facts.environment["status"]["airgap"] = json!({ "tried": tried });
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
            name: "env-try".into(),
            ..Found::default()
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

fn airgapped() -> Facts {
    let contents = json!({ "closures": [{ "name": "web", "path": "/nix/store/x-web" }] });
    let mut environment = declared(&contents);
    environment["spec"]["airgap"] = json!(true);
    let mut facts = at_first(environment);
    facts.tries = Tries {
        image: "nix:/nix/store/m-maker".into(),
        within: 7,
        roads: vec![
            "world=1.1.1.1:443".parse().unwrap(),
            "host=:6443".parse().unwrap(),
        ],
        ..Tries::default()
    };
    facts
}

/// Go on until nothing is left to do but wait, with an edge that is held and
/// something inside that answers.
async fn until_it_waits(rules: &Rules, facts: &mut Facts) -> Next {
    for _ in 0..20 {
        let next = ask(rules, facts).await;
        done(facts, &next);
        if next.hands.is_empty() {
            return next;
        }
        for thing in &mut facts.found {
            thing.held = thing.kind == "NetworkPolicy";
            thing.ready |= (thing.kind.as_str(), thing.name.as_str()) == ("Pod", "answers");
        }
    }
    panic!("it never waits");
}

fn pods(facts: &Facts) -> Vec<&str> {
    let pods = facts.found.iter().filter(|thing| thing.kind == "Pod");
    pods.map(|thing| thing.name.as_str()).collect()
}

fn ended(facts: &mut Facts, exit: i64) {
    let pod = facts.found.iter_mut().find(|thing| thing.name == "roads");
    let pod = pod.unwrap();
    pod.exit = Some(exit);
    pod.ended = Some(facts.now);
    pod.open = engenho_environment::roads::open_by(exit);
    pod.silent = exit == i64::from(engenho_environment::roads::SILENT);
}

#[tokio::test]
async fn nothing_is_made_behind_an_airgap_while_a_road_is_open_or_was_not_tried() {
    let rules = Rules::load().unwrap();
    let mut facts = airgapped();
    let next = until_it_waits(&rules, &mut facts).await;
    assert_eq!(next.step, "it waits until its roads were tried");
    assert_eq!(pods(&facts), ["answers", "roads"]);

    ended(&mut facts, 64 | 1 | 4);
    let next = until_it_waits(&rules, &mut facts).await;
    assert_eq!(next.step, "a road is open: world, host");
    assert_eq!(pods(&facts), ["answers", "roads"]);

    ended(&mut facts, 1);
    let next = ask(&rules, &facts).await;
    assert_eq!(next.step, "its roads could not be tried");
    assert!(matches!(&next.hands[..], [Hand::Remove { name, .. }] if name == "roads"));

    ended(&mut facts, 0);
    let next = ask(&rules, &facts).await;
    assert_eq!(next.step, "its roads are tried from where they are open");
    done(&mut facts, &next);
    let next = ask(&rules, &facts).await;
    assert_eq!(next.step, "what it holds is started");
    let [Hand::Make { object }] = &next.hands[..] else {
        panic!("{next:?}");
    };
    let first = &object["spec"]["initContainers"][0];
    assert_eq!(
        first["command"],
        json!([
            "engenho-environment",
            "try",
            "--within",
            "7",
            "--first",
            "answers:8099",
            "--road",
            "world=1.1.1.1:443",
            "--road",
            "host=:6443"
        ])
    );
    assert_eq!(first["image"], "nix:/nix/store/m-maker");
}

#[tokio::test]
async fn an_airgap_whose_roads_nobody_can_try_is_refused_and_one_without_roads_says_so() {
    let rules = Rules::load().unwrap();
    let mut facts = airgapped();
    facts.tries.image = String::new();
    let next = ask(&rules, &facts).await;
    assert_eq!((next.state.as_str(), next.hands.len()), ("removing", 0));

    for taken in ["roads", "answers"] {
        let mut facts = airgapped();
        facts.environment["spec"]["contents"]["closures"][0]["name"] = json!(taken);
        assert_eq!(ask(&rules, &facts).await.state, "removing", "{taken}");
    }

    let mut facts = airgapped();
    facts.tries.roads.clear();
    until_it_waits(&rules, &mut facts).await;
    assert_eq!(pods(&facts), ["web"]);
    facts.found.iter_mut().for_each(|thing| thing.ready = true);
    let next = ask(&rules, &facts).await;
    assert_eq!(
        next.step,
        "all it holds is ready, and nobody tried its roads"
    );
}

#[tokio::test]
async fn no_road_is_tried_before_something_inside_answers() {
    let rules = Rules::load().unwrap();
    let mut facts = airgapped();
    let mut most = Value::Null;
    loop {
        let next = ask(&rules, &facts).await;
        for hand in &next.hands {
            if let Hand::Make { object } = hand
                && object["kind"] == "ResourceQuota"
            {
                most = object["spec"]["hard"]["requests.memory"].clone();
            }
        }
        done(&mut facts, &next);
        if next.step == "it waits until something inside it answers" {
            break;
        }
        let edge = |thing: &&mut Found| thing.kind == "NetworkPolicy";
        if let Some(edge) = facts.found.iter_mut().find(edge) {
            edge.held = true;
        }
        assert!(next.step != "its roads are tried", "{next:?}");
    }
    assert_eq!(pods(&facts), ["answers"]);
    assert_eq!(
        most, "528Mi",
        "what answers does not eat what was asked for"
    );

    until_it_waits_for_roads(&rules, &mut facts).await;
    ended(&mut facts, 3);
    let next = ask(&rules, &facts).await;
    assert_eq!(
        next.step,
        "nothing inside it answered, so its roads were not tried"
    );
    assert!(matches!(&next.hands[..], [Hand::Remove { name, .. }] if name == "roads"));
}

async fn until_it_waits_for_roads(rules: &Rules, facts: &mut Facts) {
    facts.found.iter_mut().for_each(|thing| thing.ready = true);
    let next = until_it_waits(rules, facts).await;
    assert_eq!(next.step, "it waits until its roads were tried");
}

#[tokio::test]
async fn a_road_that_was_shut_outside_too_is_told_or_waited_for() {
    let rules = Rules::load().unwrap();
    let mut facts = airgapped();
    until_it_waits(&rules, &mut facts).await;
    ended(&mut facts, 0);
    let next = ask(&rules, &facts).await;
    let [Hand::Try { roads, host, .. }] = &next.hands[..] else {
        panic!("{next:?}");
    };
    facts.counted = Some(1);
    assert_eq!(roads[..], ["world=1.1.1.1:443", "host=:6443"]);
    assert_eq!(host.as_deref(), Some("192.0.2.1"), "the same machine");

    facts.environment["status"]["airgap"] = json!({ "tried": [
        { "road": roads[0], "outside": "shut" },
        { "road": roads[1], "outside": "open" }
    ] });
    facts.tries.unshown = Unshown::Wait;
    let next = ask(&rules, &facts).await;
    assert_eq!(
        next.step,
        "no try of world=1.1.1.1:443 could have succeeded"
    );
    assert!(matches!(&next.hands[..], [Hand::Try { .. }]), "{next:?}");
    assert_eq!(next.state, "proving");

    facts.tries.unshown = Unshown::Tell;
    until_it_waits(&rules, &mut facts).await;
    assert_eq!(pods(&facts), ["answers", "roads", "web"]);
    facts.found.iter_mut().for_each(|thing| thing.ready = true);
    let next = ask(&rules, &facts).await;
    assert_eq!(
        next.step,
        "all it holds is ready, and no try of world=1.1.1.1:443 could have succeeded"
    );
}

/// An environment behind an airgap that stands, and whose roads were tried.
async fn standing(rules: &Rules) -> Facts {
    let mut facts = airgapped();
    until_it_waits(rules, &mut facts).await;
    ended(&mut facts, 0);
    until_it_waits(rules, &mut facts).await;
    facts.found.iter_mut().for_each(|thing| thing.ready = true);
    let next = ask(rules, &facts).await;
    done(&mut facts, &next);
    assert_eq!(facts.state, "ready");
    facts
}

#[tokio::test]
async fn the_roads_of_one_that_stands_are_tried_again_when_it_is_time() {
    let rules = Rules::load().unwrap();
    let mut facts = standing(&rules).await;
    let quiet = ask(&rules, &facts).await;
    assert!(quiet.hands.is_empty(), "{quiet:?}");

    facts.tries.again = 0;
    facts.now += 300;
    assert!(ask(&rules, &facts).await.hands.is_empty(), "once");
    facts.tries.again = 300;

    let mut did = Vec::new();
    for _ in 0..3 {
        let next = ask(&rules, &facts).await;
        assert_eq!((&next.state, &next.step), (&quiet.state, &quiet.step));
        did.push(match &next.hands[..] {
            [Hand::Remove { name, .. }] => {
                facts.found.retain(|thing| thing.name != *name);
                "removed"
            }
            [Hand::Make { .. }] => {
                done(&mut facts, &next);
                assert!(ask(&rules, &facts).await.hands.is_empty(), "it waits");
                ended(&mut facts, 0);
                "made"
            }
            [Hand::Try { inward, .. }] => {
                let names: Vec<&str> = inward.iter().map(|one| one.name.as_str()).collect();
                assert_eq!(names, ["answers", "web"]);
                assert_eq!(inward[0].at.to_string(), "10.0.0.7:8099");
                done(&mut facts, &next);
                "tried"
            }
            other => panic!("{other:?}"),
        });
    }
    assert_eq!(did, ["removed", "made", "tried"]);
    assert!(ask(&rules, &facts).await.hands.is_empty());
}

#[tokio::test]
async fn what_says_that_a_standing_airgap_is_open_is_told() {
    let rules = Rules::load().unwrap();
    let good = standing(&rules).await;
    let edge = |facts: &mut Facts| {
        let at = |thing: &Found| thing.kind == "NetworkPolicy";
        facts.found.iter().position(at).unwrap()
    };
    let cases: [(&str, &dyn Fn(&mut Facts)); 4] = [
        (
            "its namespace no longer says that it is airgapped",
            &|facts| {
                facts.found[0].closes = Value::Null;
            },
        ),
        (
            "the rules of its edge are not the declared ones",
            &|facts| {
                let edge = edge(facts);
                facts.found[edge].closes["egress"] = json!([{}]);
            },
        ),
        ("a road is open: world", &|facts| ended(facts, 65)),
        ("it is reached from outside: web", &|facts| {
            facts.environment["status"]["airgap"]["reached"] = json!(["web"]);
        }),
    ];
    for (step, change) in cases {
        let mut facts = good.clone();
        change(&mut facts);
        assert_eq!(ask(&rules, &facts).await.step, step);
        facts.now += 300;
        let next = ask(&rules, &facts).await;
        assert!(!next.hands.is_empty(), "it is tried again: {step}");
    }
}

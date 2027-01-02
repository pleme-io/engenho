//! When each thing a pod's status says began.
//!
//! A time is written once, with the status that first says the thing, and is
//! read back from there ever after: a time made anew on each look would say
//! "just now" for ever, and would be a write on each look.

use serde_json::{Value, json};

/// Give `status` its times: what `live` says already keeps the time it has
/// there, and what is new began `now`. What `live` says without a time keeps
/// none, because nobody saw it begin.
pub(crate) fn dated(status: &mut Value, live: &Value, now: &str) {
    for condition in entries(status, "conditions") {
        if condition.get("lastTransitionTime").is_some() {
            continue;
        }
        let before = said(live, "conditions", "type", condition);
        let since = match before.filter(|before| before["status"] == condition["status"]) {
            Some(before) => before.get("lastTransitionTime").cloned(),
            None => Some(json!(now)),
        };
        set(condition, "lastTransitionTime", since);
    }
    for field in ["containerStatuses", "initContainerStatuses"] {
        for container in entries(status, field) {
            let before = said(live, field, "name", container).filter(|before| {
                before["containerID"] == container["containerID"]
                    && before["restartCount"] == container["restartCount"]
            });
            let run = |state: &str| before.and_then(|before| before["state"].get(state));
            let (running, ended) = (run("running"), run("terminated"));
            let started = running.or(ended).and_then(|run| run.get("startedAt"));
            if let Some(state) = container["state"].get_mut("running") {
                let since = match running {
                    Some(_) => started.cloned(),
                    None => Some(json!(now)),
                };
                set(state, "startedAt", since);
            } else if let Some(state) = container["state"].get_mut("terminated") {
                let finished = match ended {
                    Some(ended) => ended.get("finishedAt").cloned(),
                    None => Some(json!(now)),
                };
                set(state, "startedAt", started.cloned());
                set(state, "finishedAt", finished);
            }
        }
    }
}

fn entries<'a>(status: &'a mut Value, field: &str) -> impl Iterator<Item = &'a mut Value> {
    status
        .get_mut(field)
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
}

fn said<'a>(live: &'a Value, field: &str, named_by: &str, entry: &Value) -> Option<&'a Value> {
    live["status"][field]
        .as_array()?
        .iter()
        .find(|before| before[named_by] == entry[named_by])
}

fn set(entry: &mut Value, field: &str, value: Option<Value>) {
    if let Some(value) = value {
        entry[field] = value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn container(id: &str, restarts: u32, state: Value) -> Value {
        json!({"containerStatuses": [{
            "name": "main", "containerID": id, "restartCount": restarts, "state": state,
        }]})
    }

    fn state_of(mut status: Value, live: &Value, now: &str) -> Value {
        dated(&mut status, &json!({ "status": live }), now);
        status["containerStatuses"][0]["state"].clone()
    }

    #[test]
    fn a_run_keeps_its_start_and_another_run_has_its_own() {
        let up = || json!({"running": {}});
        let live = container("a", 0, json!({"running": {"startedAt": "t1"}}));
        let same = state_of(container("a", 0, up()), &live, "t2");
        assert_eq!(same, json!({"running": {"startedAt": "t1"}}));
        for another in [container("b", 0, up()), container("a", 1, up())] {
            let state = state_of(another, &live, "t2");
            assert_eq!(state, json!({"running": {"startedAt": "t2"}}));
        }
    }

    #[test]
    fn an_end_keeps_the_start_of_its_run_and_its_own_time() {
        let end = || container("a", 0, json!({"terminated": {"exitCode": 0}}));
        let live = container("a", 0, json!({"running": {"startedAt": "t1"}}));
        let ended = json!({"terminated": {"exitCode": 0, "startedAt": "t1", "finishedAt": "t2"}});
        assert_eq!(state_of(end(), &live, "t2"), ended);
        let live = container("a", 0, ended.clone());
        assert_eq!(state_of(end(), &live, "t3"), ended);
    }

    #[test]
    fn what_nobody_saw_begin_is_given_no_time() {
        let live = container("a", 0, json!({"running": {}}));
        let same = state_of(container("a", 0, json!({"running": {}})), &live, "t2");
        assert_eq!(same, json!({"running": {}}));
        let end = container("a", 0, json!({"terminated": {"exitCode": 1}}));
        let ended = json!({"terminated": {"exitCode": 1, "finishedAt": "t2"}});
        assert_eq!(state_of(end, &json!({}), "t2"), ended);
    }

    #[test]
    fn a_condition_is_dated_when_it_turns_and_only_then() {
        let says = |status: &str| json!({"conditions": [{"type": "Ready", "status": status}]});
        let live = json!({"status": {"conditions": [
            {"type": "Ready", "status": "False", "lastTransitionTime": "t1"},
        ]}});
        for (status, since) in [("False", "t1"), ("True", "t2")] {
            let mut now = says(status);
            dated(&mut now, &live, "t2");
            assert_eq!(now["conditions"][0]["lastTransitionTime"], since);
        }
    }
}

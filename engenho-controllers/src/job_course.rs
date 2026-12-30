//! How far a Job is, read from its pods: which indexes are done, which have
//! failed for good, whether it is over and why, and which pods it still wants.
//! Everything here is a function of the Job, its pods and the time.

use std::collections::{BTreeMap, BTreeSet};

use engenho_store::resource::ResourceKey;
use serde_json::{Value, json};

use crate::meta::{ObjectMeta, ShapeError};

/// Where a pod of an `Indexed` Job says which index it is: an annotation and a
/// label of the same name.
pub const INDEX: &str = "batch.kubernetes.io/job-completion-index";

/// How a Job ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    /// The condition its end is told by, `Complete` or `Failed`.
    pub kind: &'static str,
    /// The condition that says the end is decided, set beside it.
    pub decided: &'static str,
    pub reason: &'static str,
    pub message: &'static str,
}

const fn failed(reason: &'static str, message: &'static str) -> Verdict {
    Verdict {
        kind: "Failed",
        decided: "FailureTarget",
        reason,
        message,
    }
}

const fn complete(reason: &'static str, message: &'static str) -> Verdict {
    Verdict {
        kind: "Complete",
        decided: "SuccessCriteriaMet",
        reason,
        message,
    }
}

/// What a pod failure policy says of one failed pod.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Count,
    Ignore,
    FailIndex,
    FailJob,
}

/// What is known of a Job from its pods.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Course {
    pub succeeded: usize,
    pub failed: usize,
    pub active: usize,
    pub ready: usize,
    pub terminating: usize,
    pub completed_indexes: BTreeSet<usize>,
    pub failed_indexes: BTreeSet<usize>,
    pub verdict: Option<Verdict>,
    /// The indexes to make a pod for; for a Job that is not `Indexed`, as many
    /// entries as pods.
    pub wanted: Vec<usize>,
    /// The pods that have to go.
    pub unwanted: Vec<ResourceKey>,
}

fn phase(pod: &Value) -> &str {
    pod["status"]["phase"].as_str().unwrap_or_default()
}

fn number(value: &Value) -> Option<usize> {
    value.as_u64().and_then(|n| usize::try_from(n).ok())
}

#[must_use]
pub fn is_indexed(job: &Value) -> bool {
    job["spec"]["completionMode"] == "Indexed"
}

#[must_use]
pub fn is_suspended(job: &Value) -> bool {
    job["spec"]["suspend"] == true
}

/// How many successes a Job is done at; `None` for a work queue, which is done
/// when one pod succeeded and none is left.
///
/// # Errors
///
/// [`ShapeError`] when the count is not a number.
pub fn completions(job: &Value) -> Result<Option<usize>, ShapeError> {
    let read = crate::job::COMPLETIONS.read_count(job)?;
    let said = !job["spec"]["completions"].is_null();
    let queue = !said && !job["spec"]["parallelism"].is_null() && !is_indexed(job);
    Ok((!queue).then_some(read))
}

fn index_of(pod: &Value) -> Option<usize> {
    pod["metadata"]["annotations"][INDEX].as_str()?.parse().ok()
}

/// `0,2-4` for {0, 2, 3, 4}.
#[must_use]
pub fn as_ranges(of: &BTreeSet<usize>) -> String {
    let mut runs: Vec<(usize, usize)> = Vec::new();
    for &at in of {
        match runs.last_mut() {
            Some((_, end)) if *end + 1 == at => *end = at,
            _ => runs.push((at, at)),
        }
    }
    let said: Vec<String> = runs
        .into_iter()
        .map(|(from, to)| match to - from {
            0 => from.to_string(),
            1 => format!("{from},{to}"),
            _ => format!("{from}-{to}"),
        })
        .collect();
    said.join(",")
}

/// The other way, keeping only what is below `end`.
fn from_ranges(said: &str, end: usize) -> BTreeSet<usize> {
    let mut out = BTreeSet::new();
    for part in said.split(',') {
        let (from, to) = part.split_once('-').unwrap_or((part, part));
        if let (Ok(from), Ok(to)) = (from.trim().parse::<usize>(), to.trim().parse::<usize>()) {
            out.extend(from..=to.min(end.saturating_sub(1)));
        }
    }
    out.retain(|at| *at < end);
    out
}

fn exit_code_matches(rule: &Value, pod: &Value) -> bool {
    let wanted: Vec<i64> = rule["values"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_i64)
        .collect();
    ["containerStatuses", "initContainerStatuses"]
        .into_iter()
        .flat_map(|list| pod["status"][list].as_array().into_iter().flatten())
        .filter(|c| rule["containerName"].is_null() || rule["containerName"] == c["name"])
        .filter_map(|c| c["state"]["terminated"]["exitCode"].as_i64())
        .filter(|code| *code != 0)
        .any(|code| wanted.contains(&code) == (rule["operator"] != "NotIn"))
}

fn condition_matches(patterns: &Value, pod: &Value) -> bool {
    let has: Vec<&Value> = pod["status"]["conditions"]
        .as_array()
        .into_iter()
        .flatten()
        .collect();
    patterns.as_array().into_iter().flatten().any(|pattern| {
        let status = pattern["status"].as_str().unwrap_or("True");
        has.iter()
            .any(|c| c["type"] == pattern["type"] && c["status"] == status)
    })
}

fn action_for(job: &Value, pod: &Value) -> Action {
    for rule in job["spec"]["podFailurePolicy"]["rules"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let fits = match &rule["onExitCodes"] {
            Value::Null => condition_matches(&rule["onPodConditions"], pod),
            codes => exit_code_matches(codes, pod),
        };
        if fits {
            return match rule["action"].as_str() {
                Some("Ignore") => Action::Ignore,
                Some("FailJob") => Action::FailJob,
                Some("FailIndex") => Action::FailIndex,
                _ => Action::Count,
            };
        }
    }
    Action::Count
}

fn success_policy_is_met(job: &Value, completed: &BTreeSet<usize>, end: usize) -> bool {
    job["spec"]["successPolicy"]["rules"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|rule| {
            let among = match rule["succeededIndexes"].as_str() {
                Some(said) => from_ranges(said, end),
                None => (0..end).collect(),
            };
            let have = among.intersection(completed).count();
            have >= number(&rule["succeededCount"]).unwrap_or(among.len()) && !among.is_empty()
        })
}

/// How many times the containers of the running pods were started again.
fn restarts(pods: &[&(ResourceKey, Value)]) -> usize {
    pods.iter()
        .flat_map(|(_, pod)| {
            ["containerStatuses", "initContainerStatuses"]
                .into_iter()
                .flat_map(|list| pod["status"][list].as_array().into_iter().flatten())
        })
        .filter_map(|c| number(&c["restartCount"]))
        .sum()
}

/// Read `job`'s course from `pods` at `now`, in seconds since the epoch.
///
/// # Errors
///
/// [`ShapeError`] when one of the Job's counts is not a number.
pub fn read(job: &Value, pods: &[(ResourceKey, Value)], now: u64) -> Result<Course, ShapeError> {
    let end = completions(job)?;
    let parallelism = crate::job::PARALLELISM.read_count(job)?;
    let limit = crate::job::BACKOFF_LIMIT.read_count(job)?;
    let spec = &job["spec"];
    let indexed = is_indexed(job);
    let per_index = number(&spec["backoffLimitPerIndex"]).filter(|_| indexed);
    let by_policy = !spec["podFailurePolicy"].is_null();

    let mut course = Course::default();
    if indexed && let Some(said) = job["status"]["completedIndexes"].as_str() {
        course.completed_indexes = from_ranges(said, end.unwrap_or(0));
    }
    if indexed && let Some(said) = job["status"]["failedIndexes"].as_str() {
        course.failed_indexes = from_ranges(said, end.unwrap_or(0));
    }
    let mut running: Vec<&(ResourceKey, Value)> = Vec::new();
    let mut counted = 0usize;
    let mut failures: BTreeMap<usize, usize> = BTreeMap::new();
    let mut fails_job = false;
    for kv in pods {
        let pod = &kv.1;
        match phase(pod) {
            "Succeeded" => {
                course.succeeded += 1;
                course
                    .completed_indexes
                    .extend(index_of(pod).filter(|_| indexed));
            }
            "Failed" => {
                course.failed += 1;
                let index = index_of(pod).unwrap_or(0);
                match action_for(job, pod) {
                    Action::Ignore => continue,
                    Action::FailJob => fails_job = true,
                    Action::FailIndex if per_index.is_some() => {
                        course.failed_indexes.insert(index);
                    }
                    Action::Count | Action::FailIndex => {}
                }
                counted += 1;
                *failures.entry(index).or_default() += 1;
            }
            _ if pod.is_terminating() => {
                course.terminating += 1;
            }
            _ => {
                course.active += 1;
                course.ready += usize::from(crate::status::pod_is_ready(pod));
                running.push(kv);
            }
        }
    }
    if let Some(most) = per_index {
        course.failed_indexes.extend(
            failures
                .iter()
                .filter(|(_, n)| **n > most)
                .map(|(at, _)| *at),
        );
    }
    course.failed_indexes = &course.failed_indexes - &course.completed_indexes;
    let succeeded = if indexed {
        course.completed_indexes.len()
    } else {
        course.succeeded
    };

    let started = job["status"]["startTime"]
        .as_str()
        .and_then(crate::job::parse_rfc3339_unix);
    let late = spec["activeDeadlineSeconds"]
        .as_u64()
        .zip(started)
        .is_some_and(|(allowed, since)| now.saturating_sub(since) >= allowed);
    let counts_restarts = spec["template"]["spec"]["restartPolicy"] == "OnFailure";
    let too_often = counts_restarts && {
        let again = restarts(&running);
        if limit == 0 {
            again > 0
        } else {
            again >= limit
        }
    };
    let no_more_than = if per_index.is_some() && spec["backoffLimit"].is_null() {
        usize::MAX
    } else {
        limit
    };
    let over = end.is_some_and(|end| succeeded + course.failed_indexes.len() >= end);
    course.verdict = if fails_job {
        Some(failed(
            "PodFailurePolicy",
            "A pod failed in a way its Job's podFailurePolicy fails the Job for",
        ))
    } else if indexed && success_policy_is_met(job, &course.completed_indexes, end.unwrap_or(0)) {
        Some(complete(
            "SuccessPolicy",
            "Matched rules of the successPolicy",
        ))
    } else if counted > no_more_than || too_often {
        Some(failed(
            "BackoffLimitExceeded",
            "Job has reached the specified backoff limit",
        ))
    } else if late {
        Some(failed(
            "DeadlineExceeded",
            "Job was active longer than specified deadline",
        ))
    } else if number(&spec["maxFailedIndexes"]).is_some_and(|n| course.failed_indexes.len() > n) {
        Some(failed(
            "MaxFailedIndexesExceeded",
            "Job has exceeded the specified maximal number of failed indexes",
        ))
    } else if over && !course.failed_indexes.is_empty() {
        Some(failed("FailedIndexes", "Job has failed indexes"))
    } else if over || (end.is_none() && course.succeeded > 0 && running.is_empty()) {
        Some(complete(
            "CompletionsReached",
            "Reached expected number of succeeded pods",
        ))
    } else {
        None
    };

    if course.verdict.is_some() || is_suspended(job) {
        course.unwanted = running.iter().map(|(key, _)| key.clone()).collect();
        return Ok(course);
    }
    if running.len() > parallelism {
        // The ones that did least go first.
        running.sort_by_key(|(key, pod)| {
            (
                crate::status::pod_is_ready(pod),
                phase(pod) == "Running",
                key.name.clone(),
            )
        });
        let over = running.len() - parallelism;
        course.unwanted = running[..over].iter().map(|(key, _)| key.clone()).collect();
        return Ok(course);
    }
    // One that is ending still runs, and under a failure policy its place is
    // taken only when it is known how it ended.
    let holds = |pod: &Value| pod.is_terminating() && !matches!(phase(pod), "Succeeded" | "Failed");
    let waits = by_policy || spec["podReplacementPolicy"] == "Failed";
    let ending = if waits { course.terminating } else { 0 };
    let room = parallelism.saturating_sub(running.len() + ending);
    course.wanted = match (indexed, end) {
        (true, Some(end)) => {
            let taken: BTreeSet<usize> = pods
                .iter()
                .filter(|(_, pod)| {
                    let live =
                        !pod.is_terminating() && !matches!(phase(pod), "Succeeded" | "Failed");
                    live || (waits && holds(pod))
                })
                .filter_map(|(_, pod)| index_of(pod))
                .collect();
            (0..end)
                .filter(|at| {
                    !taken.contains(at)
                        && !course.completed_indexes.contains(at)
                        && !course.failed_indexes.contains(at)
                })
                .take(room)
                .collect()
        }
        (_, Some(end)) => {
            let left = end.saturating_sub(succeeded + running.len() + ending);
            vec![0; room.min(left)]
        }
        // A work queue takes no new pod once one has said it is empty.
        (_, None) if course.succeeded > 0 => Vec::new(),
        (_, None) => vec![0; room],
    };
    Ok(course)
}

fn condition<'v>(job: &'v Value, kind: &str) -> Option<&'v Value> {
    job["status"]["conditions"]
        .as_array()?
        .iter()
        .find(|c| c["type"] == kind)
}

/// `job`'s conditions with `kind` at `status`, one that already says so left
/// as it is.
fn say(
    conditions: &mut Vec<Value>,
    kind: &str,
    status: &str,
    reason: &str,
    message: &str,
    now: &str,
) {
    let told = json!({ "type": kind, "status": status, "reason": reason, "message": message,
        "lastProbeTime": now, "lastTransitionTime": now });
    match conditions.iter_mut().find(|c| c["type"] == kind) {
        Some(held) if held["status"] == status => {}
        Some(held) => *held = told,
        None => conditions.push(told),
    }
}

/// The status of `job` at `course`. A Job that is over keeps the one it ended
/// with, whatever becomes of its pods.
#[must_use]
pub fn status(job: &Value, course: &Course, generation: i64, now: &str) -> Value {
    if crate::job::job_is_terminal(job) {
        let mut held = job["status"].clone();
        held["observedGeneration"] = json!(generation);
        return held;
    }
    let mut conditions = job["status"]["conditions"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut out = json!({
        "active": course.active,
        "ready": course.ready,
        "succeeded": course.succeeded,
        "failed": course.failed,
        "terminating": course.terminating,
        "uncountedTerminatedPods": {},
        "observedGeneration": generation,
    });
    if is_indexed(job) {
        out["succeeded"] = json!(course.completed_indexes.len());
        out["completedIndexes"] = json!(as_ranges(&course.completed_indexes));
        if !job["spec"]["backoffLimitPerIndex"].is_null() {
            out["failedIndexes"] = json!(as_ranges(&course.failed_indexes));
        }
    }
    let suspended = is_suspended(job) && course.verdict.is_none();
    let was_suspended = condition(job, "Suspended").is_some_and(|c| c["status"] == "True");
    match &job["status"]["startTime"] {
        _ if suspended => {
            if !job["status"]["startTime"].is_null() {
                out["startTime"] = Value::Null;
            }
        }
        Value::Null => out["startTime"] = json!(now),
        _ if was_suspended => out["startTime"] = json!(now),
        since => out["startTime"] = since.clone(),
    }
    if suspended {
        say(
            &mut conditions,
            "Suspended",
            "True",
            "JobSuspended",
            "Job suspended",
            now,
        );
    } else if was_suspended && course.verdict.is_none() {
        say(
            &mut conditions,
            "Suspended",
            "False",
            "JobResumed",
            "Job resumed",
            now,
        );
    }
    if let Some(verdict) = &course.verdict {
        let Verdict {
            kind,
            decided,
            reason,
            message,
        } = *verdict;
        say(&mut conditions, decided, "True", reason, message, now);
        // The end is told when nothing of the Job runs any more.
        if course.active + course.terminating == 0 {
            say(&mut conditions, kind, "True", reason, message, now);
            if kind == "Complete" {
                out["completionTime"] = json!(now);
            }
        }
    }
    if !conditions.is_empty() {
        out["conditions"] = Value::Array(conditions);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(spec: Value) -> Value {
        json!({ "metadata": { "name": "j", "namespace": "n", "uid": "u" }, "spec": spec })
    }

    fn pod(name: &str, index: usize, phase: &str, code: i64) -> (ResourceKey, Value) {
        (
            ResourceKey::namespaced("", "v1", "Pod", "n", name),
            json!({ "metadata": { "name": name, "annotations": { INDEX: index.to_string() } },
                "status": { "phase": phase, "containerStatuses": [
                    { "name": "c", "state": { "terminated": { "exitCode": code } } }] } }),
        )
    }

    fn at(spec: Value, pods: &[(ResourceKey, Value)]) -> Course {
        read(&job(spec), pods, 0).unwrap()
    }

    fn reason(course: &Course) -> Option<&'static str> {
        course.verdict.map(|v| v.reason)
    }

    #[test]
    fn ranges_are_written_as_upstream_writes_them_and_read_back() {
        let of = BTreeSet::from([0, 2, 3, 5, 6, 7]);
        assert_eq!(as_ranges(&of), "0,2,3,5-7");
        assert_eq!(from_ranges("0,2,3,5-7", 100), of);
        assert_eq!(from_ranges("0-9", 2), BTreeSet::from([0, 1]));
        assert!(from_ranges("", 5).is_empty());
    }

    #[test]
    fn every_index_gets_a_pod_until_it_succeeded() {
        let spec = json!({ "completionMode": "Indexed", "completions": 4, "parallelism": 2 });
        assert_eq!(at(spec.clone(), &[]).wanted, [0, 1]);
        let pods = [pod("a", 0, "Succeeded", 0), pod("b", 1, "Failed", 1)];
        assert_eq!(at(spec, &pods).wanted, [1, 2]);
    }

    #[test]
    fn an_index_fails_alone_and_too_many_of_them_fail_the_job() {
        let spec = |most: Value| {
            json!({ "completionMode": "Indexed", "completions": 3, "parallelism": 3,
                "backoffLimitPerIndex": 0, "maxFailedIndexes": most })
        };
        let pods = [
            pod("a", 0, "Failed", 1),
            pod("b", 1, "Succeeded", 0),
            pod("c", 2, "Running", 0),
        ];
        let course = at(spec(Value::Null), &pods);
        assert_eq!((reason(&course), course.wanted.len()), (None, 0));
        assert_eq!(course.failed_indexes, BTreeSet::from([0]));
        let course = at(spec(Value::Null), &pods[..2]);
        assert_eq!((reason(&course), course.wanted), (None, vec![2]));
        let over = [
            pods[0].clone(),
            pods[1].clone(),
            pod("c", 2, "Succeeded", 0),
        ];
        assert_eq!(reason(&at(spec(Value::Null), &over)), Some("FailedIndexes"));
        let course = at(spec(json!(0)), &pods);
        assert_eq!(reason(&course), Some("MaxFailedIndexesExceeded"));
        assert_eq!(course.unwanted, [pods[2].0.clone()]);
    }

    #[test]
    fn a_failure_policy_fails_ignores_or_counts() {
        let spec = |action: &str| {
            json!({ "completions": 1, "backoffLimit": 0, "podFailurePolicy": { "rules": [
                { "action": action, "onExitCodes": { "operator": "In", "values": [42] } }] } })
        };
        let pods = [pod("a", 0, "Failed", 42)];
        assert_eq!(
            reason(&at(spec("FailJob"), &pods)),
            Some("PodFailurePolicy")
        );
        assert_eq!(
            reason(&at(spec("Count"), &pods)),
            Some("BackoffLimitExceeded")
        );
        let ignored = at(spec("Ignore"), &pods);
        assert_eq!((reason(&ignored), ignored.wanted.len()), (None, 1));
        let by_condition = json!({ "completions": 1, "backoffLimit": 0, "podFailurePolicy": {
            "rules": [{ "action": "Ignore", "onPodConditions": [{ "type": "DisruptionTarget" }] }] } });
        let mut evicted = pod("a", 0, "Failed", 1);
        assert!(
            at(by_condition.clone(), &[evicted.clone()])
                .verdict
                .is_some()
        );
        evicted.1["status"]["conditions"] =
            json!([{ "type": "DisruptionTarget", "status": "True" }]);
        assert!(at(by_condition, &[evicted]).verdict.is_none());
    }

    #[test]
    fn a_success_policy_ends_the_job_before_every_index_is_done() {
        let spec = json!({ "completionMode": "Indexed", "completions": 5, "parallelism": 2,
            "successPolicy": { "rules": [{ "succeededIndexes": "0,3-4", "succeededCount": 1 }] } });
        let pods = [pod("a", 1, "Succeeded", 0), pod("b", 0, "Running", 0)];
        assert!(at(spec.clone(), &pods).verdict.is_none());
        let pods = [pod("a", 0, "Succeeded", 0), pod("b", 1, "Running", 0)];
        let course = at(spec, &pods);
        assert_eq!(reason(&course), Some("SuccessPolicy"));
        assert_eq!(course.unwanted, [pods[1].0.clone()]);
    }

    #[test]
    fn a_work_queue_is_done_when_one_succeeded_and_none_is_left() {
        let spec = json!({ "parallelism": 2 });
        assert_eq!(at(spec.clone(), &[]).wanted.len(), 2);
        let pods = [pod("a", 0, "Succeeded", 0), pod("b", 0, "Running", 0)];
        let course = at(spec.clone(), &pods);
        assert_eq!((reason(&course), course.wanted.len()), (None, 0));
        assert_eq!(reason(&at(spec, &pods[..1])), Some("CompletionsReached"));
    }

    #[test]
    fn a_suspended_job_has_no_pods_and_starts_anew() {
        let mut held = job(json!({ "suspend": true, "completions": 1, "parallelism": 1 }));
        held["status"] = json!({ "startTime": "2020-01-01T00:00:00Z" });
        let pods = [pod("a", 0, "Running", 0)];
        let course = read(&held, &pods, 0).unwrap();
        assert_eq!(course.unwanted.len(), 1);
        let told = status(&held, &course, 1, "now");
        assert_eq!(told["conditions"][0]["type"], "Suspended");
        assert_eq!(told["startTime"], Value::Null);
        held["status"] = told;
        held["spec"]["suspend"] = json!(false);
        let told = status(&held, &read(&held, &[], 0).unwrap(), 2, "later");
        assert_eq!(told["conditions"][0]["status"], "False");
        assert_eq!(told["startTime"], "later");
    }

    #[test]
    fn the_end_is_told_when_nothing_runs_and_is_never_taken_back() {
        let mut held = job(json!({ "completions": 1, "backoffLimit": 0 }));
        let ending = [pod("a", 0, "Failed", 1), pod("b", 0, "Running", 0)];
        let told = status(&held, &read(&held, &ending, 0).unwrap(), 1, "now");
        assert_eq!(told["conditions"].as_array().unwrap().len(), 1);
        assert_eq!(told["conditions"][0]["type"], "FailureTarget");
        held["status"] = told;
        let told = status(&held, &read(&held, &ending[..1], 0).unwrap(), 1, "later");
        assert_eq!(told["conditions"][0]["lastTransitionTime"], "now");
        assert_eq!(told["conditions"][1]["type"], "Failed");
        held["status"] = told.clone();
        assert_eq!(status(&held, &read(&held, &[], 0).unwrap(), 1, "x"), told);
    }

    #[test]
    fn a_job_over_its_time_fails() {
        let mut held = job(json!({ "completions": 1, "activeDeadlineSeconds": 5 }));
        held["status"] = json!({ "startTime": "1970-01-01T00:00:10Z" });
        assert!(read(&held, &[], 14).unwrap().verdict.is_none());
        assert_eq!(
            reason(&read(&held, &[], 15).unwrap()),
            Some("DeadlineExceeded")
        );
    }
}

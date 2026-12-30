//! What a pod still does between its delete and its stop: it serves until
//! nobody is sent to it any more, and runs its `preStop` hooks.
//!
//! It all happens inside the grace the delete gave; a grace of 0 skips it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::task::JoinSet;

use crate::backend::{ContainerRuntime, HttpProbeTarget, NetProber};
use crate::probe::{ProbeHandler, ProbeKind, ProbeSpec, container_ports};

/// One pod's way out, from the first time the kubelet saw its delete.
pub(crate) struct Farewell {
    uid: String,
    serves_until: Instant,
    gives_up: Instant,
    hooks: JoinSet<Result<(), String>>,
}

/// What a pod still has to do before it is stopped.
pub(crate) enum Next {
    Wait(Duration),
    Stop { failed: Vec<String> },
}

/// When a hook runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum When {
    PostStart,
    PreStop,
}

/// One container's `lifecycle.preStop` or `lifecycle.postStart`.
pub(crate) enum Hook {
    Sleep(Duration),
    Exec {
        container_id: String,
        argv: Vec<String>,
    },
    Http(HttpProbeTarget),
}

/// How long the delete lets the pod take; `None` for one that is not being
/// deleted.
pub(crate) fn grace(pod: &Value) -> Option<Duration> {
    pod.pointer("/metadata/deletionTimestamp")?;
    let says = |at: &str| pod.pointer(at).and_then(Value::as_u64);
    says("/metadata/deletionGracePeriodSeconds")
        .or_else(|| says("/spec/terminationGracePeriodSeconds"))
        .or(Some(30))
        .map(Duration::from_secs)
}

impl Hook {
    /// The hook of `container`, run as `container_id`; `None` when it has none.
    pub(crate) fn of(
        when: When,
        container: &Value,
        container_id: &str,
        pod_ip: Option<&str>,
        within: Duration,
    ) -> Result<Option<Self>, String> {
        let at = match when {
            When::PostStart => "/lifecycle/postStart",
            When::PreStop => "/lifecycle/preStop",
        };
        let Some(hook) = container.pointer(at) else {
            return Ok(None);
        };
        if hook.is_null() {
            return Ok(None);
        }
        if let Some(seconds) = hook.pointer("/sleep/seconds").and_then(Value::as_u64) {
            return Ok(Some(Self::Sleep(Duration::from_secs(seconds))));
        }
        let read = ProbeSpec::from_k8s(ProbeKind::Readiness, hook, &container_ports(container))
            .map_err(|why| why.to_string())?;
        match read.handler {
            ProbeHandler::Exec { command } => Ok(Some(Self::Exec {
                container_id: container_id.to_owned(),
                argv: command,
            })),
            ProbeHandler::HttpGet {
                path,
                port,
                scheme,
                host,
                headers,
            } => {
                let host = host
                    .or_else(|| pod_ip.map(str::to_owned))
                    .ok_or("the pod has no address")?;
                let port = port.map_err(|why| why.to_string())?.get();
                Ok(Some(Self::Http(HttpProbeTarget {
                    host,
                    port,
                    path,
                    scheme,
                    headers,
                    timeout: within,
                })))
            }
            ProbeHandler::TcpSocket { .. } | ProbeHandler::Grpc { .. } => {
                Err("a hook is a command, a request or a sleep".into())
            }
        }
    }

    pub(crate) async fn run(
        self,
        backend: Arc<dyn ContainerRuntime>,
        net: Arc<dyn NetProber>,
    ) -> Result<(), String> {
        match self {
            Self::Sleep(time) => {
                tokio::time::sleep(time).await;
                Ok(())
            }
            Self::Exec { container_id, argv } => match backend.exec(&container_id, &argv).await {
                Ok(done) if done.exit_code == 0 => Ok(()),
                Ok(done) => Err(format!("it ended with {}: {}", done.exit_code, done.stderr)),
                Err(why) => Err(why.to_string()),
            },
            Self::Http(target) => match net.http_get(&target).await {
                Ok(status) if (200..400).contains(&status) => Ok(()),
                Ok(status) => Err(format!("it answered {status}")),
                Err(why) => Err(why.to_string()),
            },
        }
    }
}

impl Farewell {
    pub(crate) fn begin(
        uid: &str,
        now: Instant,
        grace: Duration,
        serves_on: Duration,
        hooks: Vec<(String, Hook)>,
        backend: &Arc<dyn ContainerRuntime>,
        net: &Arc<dyn NetProber>,
    ) -> Self {
        let mut running = JoinSet::new();
        for (container, hook) in hooks {
            let ran = hook.run(backend.clone(), net.clone());
            running.spawn(async move { ran.await.map_err(|why| format!("{container}: {why}")) });
        }
        Self {
            uid: uid.to_owned(),
            serves_until: now + serves_on.min(grace),
            gives_up: now + grace,
            hooks: running,
        }
    }

    pub(crate) fn is_of(&self, uid: &str) -> bool {
        self.uid == uid
    }

    /// Whether the pod may be stopped at `now`. Hooks that outlive the grace
    /// are given up.
    pub(crate) fn next(&mut self, now: Instant, look_again: Duration) -> Next {
        let mut failed = Vec::new();
        while let Some(ended) = self.hooks.try_join_next() {
            match ended {
                Ok(Ok(())) => {}
                Ok(Err(why)) => failed.push(why),
                Err(why) => failed.push(why.to_string()),
            }
        }
        if now >= self.gives_up {
            if !self.hooks.is_empty() {
                failed.push("it did not end within the pod's grace".into());
            }
            return Next::Stop { failed };
        }
        if now < self.serves_until {
            return Next::Wait((self.serves_until - now).min(look_again));
        }
        if self.hooks.is_empty() {
            Next::Stop { failed }
        } else {
            Next::Wait(look_again)
        }
    }
}

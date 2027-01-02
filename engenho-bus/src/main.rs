//! `engenho-bus`: carry the words of the system whose pod this is, over the
//! NATS at each `--server`. Every word is said again after `--every` seconds.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use engenho_bus::nats::Nats;
use engenho_bus::{BusError, Carrier, Rules};
use engenho_kube_client::{Connection, ReqwestKubeClient};

const USAGE: &str =
    "usage: engenho-bus --server URL [--server URL]... [--every SECONDS] [--credentials FILE]";

/// How long after a failure it begins again.
const AGAIN: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Settings {
    servers: Vec<String>,
    every: Duration,
    credentials: Option<PathBuf>,
}

fn settings(asked: &[&str]) -> Result<Settings, String> {
    let mut said = Settings {
        servers: Vec::new(),
        every: Duration::from_secs(5),
        credentials: None,
    };
    for pair in asked.chunks(2) {
        match pair {
            ["--server", url] => said.servers.push((*url).to_owned()),
            ["--credentials", file] => said.credentials = Some((*file).into()),
            ["--every", text] => {
                said.every = text
                    .parse()
                    .ok()
                    .filter(|seconds| *seconds > 0)
                    .map(Duration::from_secs)
                    .ok_or("--every is a number of seconds, at least 1")?;
            }
            _ => return Err(USAGE.to_owned()),
        }
    }
    if said.servers.is_empty() {
        return Err(USAGE.to_owned());
    }
    Ok(said)
}

async fn work(said: &Settings, rules: &Rules) -> Result<std::convert::Infallible, BusError> {
    let client = ReqwestKubeClient::new(Connection::in_pod()?);
    let road = Nats::connect(said.servers.clone(), said.credentials.as_deref()).await?;
    Carrier::new(client, road, rules.clone(), said.every)
        .carry()
        .await
}

#[tokio::main]
async fn main() -> ExitCode {
    let asked: Vec<String> = std::env::args().skip(1).collect();
    let asked: Vec<&str> = asked.iter().map(String::as_str).collect();
    let said = match settings(&asked) {
        Ok(said) => said,
        Err(why) => {
            eprintln!("engenho-bus: {why}");
            return ExitCode::from(2);
        }
    };
    let rules = match Rules::load() {
        Ok(rules) => rules,
        Err(why) => {
            eprintln!("engenho-bus: {why}");
            return ExitCode::FAILURE;
        }
    };
    loop {
        let Err(why) = work(&said, &rules).await;
        eprintln!("engenho-bus: {why}; it begins again");
        tokio::time::sleep(AGAIN).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_must_be_said_and_the_rest_has_a_start() {
        let said = settings(&["--server", "nats://a", "--server", "nats://b"]).unwrap();
        assert_eq!(said.servers.len(), 2);
        assert_eq!((said.every.as_secs(), said.credentials), (5, None));
        for wrong in [
            &[][..],
            &["--server"],
            &["--every", "5"],
            &["--server", "a", "--every", "0"],
        ] {
            assert!(settings(wrong).is_err(), "{wrong:?}");
        }
    }
}

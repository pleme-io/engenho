//! `engenho-environment`: raise the environments of the system whose pod this
//! is, one look every `--every` seconds, each with the `--edge` that was asked
//! for. `engenho-environment kind` prints the definition of the kind instead.

use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use engenho_environment::{Edge, Maker, MakerError, Rules};
use engenho_kube_client::{Connection, ReqwestKubeClient};

/// How many seconds pass between two looks when nobody says.
const EVERY_SECONDS: u64 = 5;

fn say(what: &str, why: &dyn std::fmt::Display) {
    eprintln!("engenho-environment: {what}: {why}");
}

fn seconds(text: &str) -> Result<Duration, &'static str> {
    text.parse()
        .ok()
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
        .ok_or("--every is a number of seconds, at least 1")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Settings {
    every: Duration,
    edge: Edge,
}

fn settings(asked: &[&str]) -> Result<Settings, &'static str> {
    let mut said = Settings {
        every: Duration::from_secs(EVERY_SECONDS),
        edge: Edge::default(),
    };
    for pair in asked.chunks(2) {
        match pair {
            ["--every", text] => said.every = seconds(text)?,
            ["--edge", text] => said.edge = text.parse()?,
            _ => {
                return Err(
                    "usage: engenho-environment [--every SECONDS] [--edge closed|open] | kind",
                );
            }
        }
    }
    Ok(said)
}

async fn work(Settings { every, edge }: Settings) -> Result<(), MakerError> {
    let client = ReqwestKubeClient::new(Connection::in_pod()?);
    let maker = Maker::new(client, Rules::load()?).with_edge(edge);
    loop {
        match maker.pass(SystemTime::now()).await {
            Ok(steps) => {
                for (name, step) in steps {
                    if let Err(why) = step {
                        say(&name, &why);
                    }
                }
            }
            Err(why) => say("the environments can not be read", &why),
        }
        tokio::time::sleep(every).await;
    }
}

async fn kind() -> Result<(), MakerError> {
    println!("{}", Rules::load()?.definition().await?);
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let asked: Vec<String> = std::env::args().skip(1).collect();
    let done = match asked.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["kind"] => kind().await,
        ref asked => match settings(asked) {
            Ok(said) => work(said).await,
            Err(why) => {
                say("its settings", &why);
                return ExitCode::from(2);
            }
        },
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            say("it can not work", &why);
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_time_between_two_looks_is_a_number_of_seconds_and_never_none() {
        assert_eq!(seconds("7"), Ok(Duration::from_secs(7)));
        for wrong in ["0", "-1", "soon", ""] {
            assert!(seconds(wrong).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn an_edge_is_closed_unless_it_is_asked_to_be_open() {
        let edge = |asked: &[&str]| settings(asked).map(|said| said.edge);
        assert_eq!(edge(&[]), Ok(Edge::Closed));
        assert_eq!(edge(&["--every", "3"]), Ok(Edge::Closed));
        assert_eq!(edge(&["--edge", "open", "--every", "3"]), Ok(Edge::Open));
        for wrong in [&["--edge"][..], &["--edge", "ajar"], &["--what", "open"]] {
            assert!(edge(wrong).is_err(), "{wrong:?}");
        }
    }
}

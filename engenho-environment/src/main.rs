//! `engenho-environment`: raise the environments of the system whose pod this
//! is, one look every `--every` seconds, each with the `--edge` that was asked
//! for. `engenho-environment kind` prints the definition of the kind instead,
//! and `engenho-environment try` tries the `--road`s from where it runs: it
//! ends with 0 when every one is shut.

use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use engenho_environment::{Edge, Maker, MakerError, Rules, Tries, roads};
use engenho_kube_client::{Connection, ReqwestKubeClient};

/// How many seconds pass between two looks when nobody says.
const EVERY_SECONDS: u64 = 5;

fn say(what: &str, why: &dyn std::fmt::Display) {
    eprintln!("engenho-environment: {what}: {why}");
}

fn seconds(text: &str) -> Result<u64, String> {
    text.parse()
        .ok()
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| "--every and --within are a number of seconds, at least 1".to_owned())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Settings {
    every: Duration,
    edge: Edge,
    tries: Tries,
}

fn settings(asked: &[&str]) -> Result<Settings, String> {
    let mut said = Settings {
        every: Duration::from_secs(EVERY_SECONDS),
        edge: Edge::default(),
        tries: Tries::default(),
    };
    for pair in asked.chunks(2) {
        match pair {
            ["--every", text] => said.every = Duration::from_secs(seconds(text)?),
            ["--edge", text] => said.edge = text.parse()?,
            ["--image", text] => said.tries.image = (*text).to_owned(),
            ["--within", text] => said.tries.within = seconds(text)?,
            ["--road", text] => {
                let road = text
                    .parse()
                    .map_err(|why: roads::Untried| why.to_string())?;
                said.tries.roads.push(road);
            }
            _ => {
                return Err(
                    "usage: engenho-environment [--every SECONDS] [--edge closed|open] \
                     [--image IMAGE] [--within SECONDS] [--road SIDE=END]... | kind \
                     | try [--within SECONDS] [--road SIDE=END]..."
                        .to_owned(),
                );
            }
        }
    }
    Ok(said)
}

async fn work(Settings { every, edge, tries }: Settings) -> Result<(), MakerError> {
    let client = ReqwestKubeClient::new(Connection::in_pod()?);
    let maker = Maker::new(client, Rules::load()?)
        .with_edge(edge)
        .with_tries(tries);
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

/// A name that is still being asked for must not hold the end of the program.
async fn try_roads(Settings { tries, .. }: Settings) -> ! {
    let host = std::env::var("HOST_IP").ok();
    let within = Duration::from_secs(tries.within);
    match roads::tried(&tries.roads, within, host.as_deref()).await {
        Ok(open) => std::process::exit(roads::code_of(&open).into()),
        Err(why) => {
            say("a road can not be tried", &why);
            std::process::exit(1)
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let asked: Vec<String> = std::env::args().skip(1).collect();
    let done = match asked.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["kind"] => kind().await,
        ["try", ref asked @ ..] => match settings(asked) {
            Ok(said) => try_roads(said).await,
            Err(why) => {
                say("its settings", &why);
                return ExitCode::from(2);
            }
        },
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
        assert_eq!(seconds("7"), Ok(7));
        for wrong in ["0", "-1", "soon", ""] {
            assert!(seconds(wrong).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn the_roads_are_those_that_were_said_and_a_wrong_one_is_refused() {
        let roads = |asked: &[&str]| settings(asked).map(|said| said.tries.roads.len());
        assert_eq!(roads(&[]), Ok(0));
        let two = ["--road", "world=1.1.1.1:443", "--road", "host=:6443"];
        assert_eq!(roads(&two), Ok(2));
        assert!(roads(&["--road", "world"]).is_err());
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

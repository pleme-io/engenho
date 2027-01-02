//! `engenho-environment`: raise the environments of the system whose pod this
//! is, one look every `--every` seconds, each with the `--edge` that was asked
//! for. `engenho-environment kind` prints the definition of the kind instead,
//! and `engenho-environment try` tries the `--road`s from where it runs, once
//! something answered at `--first`: it ends with 0 when every one is shut.
//! `engenho-environment answer` is what answers, at the port `--inside`.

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

fn port(text: &str) -> Result<u16, String> {
    text.parse()
        .ok()
        .filter(|port| *port > 0)
        .ok_or_else(|| "--inside is a port".to_owned())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Settings {
    every: Duration,
    edge: Edge,
    tries: Tries,
    first: Option<String>,
}

fn settings(asked: &[&str]) -> Result<Settings, String> {
    let mut said = Settings {
        every: Duration::from_secs(EVERY_SECONDS),
        edge: Edge::default(),
        tries: Tries::default(),
        first: None,
    };
    for pair in asked.chunks(2) {
        match pair {
            ["--every", text] => said.every = Duration::from_secs(seconds(text)?),
            ["--edge", text] => said.edge = text.parse()?,
            ["--image", text] => said.tries.image = (*text).to_owned(),
            ["--within", text] => said.tries.within = seconds(text)?,
            ["--again", text] => {
                said.tries.again = text
                    .parse()
                    .map_err(|_| "--again is a number of seconds, or 0".to_owned())?;
            }
            ["--inside", text] => said.tries.inside = port(text)?,
            ["--unshown", text] => said.tries.unshown = text.parse()?,
            ["--first", text] => said.first = Some((*text).to_owned()),
            ["--road", text] => {
                let road = text
                    .parse()
                    .map_err(|why: roads::Untried| why.to_string())?;
                said.tries.roads.push(road);
            }
            _ => {
                return Err(
                    "usage: engenho-environment [--every SECONDS] [--edge closed|open] \
                     [--image IMAGE] [--within SECONDS] [--inside PORT] \
                     [--unshown tell|wait] [--again SECONDS] [--road SIDE=END]... | kind \
                     | try [--within SECONDS] [--first NAME:PORT] [--road SIDE=END]... \
                     | answer [--inside PORT]"
                        .to_owned(),
                );
            }
        }
    }
    Ok(said)
}

async fn work(said: Settings) -> Result<(), MakerError> {
    let Settings {
        every, edge, tries, ..
    } = said;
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
async fn try_roads(Settings { tries, first, .. }: Settings) -> ! {
    let host = std::env::var("HOST_IP").ok();
    let within = Duration::from_secs(tries.within);
    if let Some(door) = first {
        if !roads::answers(&door, within).await {
            say("no road is tried", &"nothing inside answers");
            std::process::exit(roads::SILENT.into())
        }
        println!("{door}: answers");
    }
    match roads::tried(&tries.roads, within, host.as_deref()).await {
        Ok(tried) => {
            for one in &tried {
                println!("{}: {}", one.road, one.word());
            }
            std::process::exit(roads::code_of(&roads::open_of(&tried)).into())
        }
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
        ["answer", ref asked @ ..] => match settings(asked) {
            Ok(said) => match roads::answer(said.tries.inside).await {
                Ok(never) => match never {},
                Err(why) => {
                    say("it can not answer", &why);
                    return ExitCode::FAILURE;
                }
            },
            Err(why) => {
                say("its settings", &why);
                return ExitCode::from(2);
            }
        },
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
    use engenho_environment::Unshown;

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
    fn what_answers_first_and_what_a_useless_try_does_are_said() {
        let said = |asked: &[&str]| {
            settings(asked).map(|Settings { first, tries, .. }| {
                (first, tries.inside, tries.unshown, tries.again)
            })
        };
        assert_eq!(said(&[]), Ok((None, 8099, Unshown::Tell, 300)));
        let all = [
            "--first",
            "a:1",
            "--inside",
            "9",
            "--unshown",
            "wait",
            "--again",
            "0",
        ];
        assert_eq!(said(&all), Ok((Some("a:1".into()), 9, Unshown::Wait, 0)));
        for wrong in [
            ["--inside", "0"],
            ["--inside", "x"],
            ["--unshown", "pass"],
            ["--again", "-1"],
        ] {
            assert!(said(&wrong).is_err(), "{wrong:?}");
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

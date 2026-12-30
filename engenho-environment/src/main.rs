//! `engenho-environment`: raise the environments of the system whose pod this
//! is, one look every `--every` seconds. `engenho-environment kind` prints the
//! definition of the kind instead.

use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use engenho_environment::{Maker, MakerError, Rules};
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

async fn work(every: Duration) -> Result<(), MakerError> {
    let client = ReqwestKubeClient::new(Connection::in_pod()?);
    let maker = Maker::new(client, Rules::load()?);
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
        [] => work(Duration::from_secs(EVERY_SECONDS)).await,
        ["--every", text] => match seconds(text) {
            Ok(every) => work(every).await,
            Err(why) => {
                say("its settings", &why);
                return ExitCode::from(2);
            }
        },
        ["kind"] => kind().await,
        _ => {
            say("usage", &"engenho-environment [--every SECONDS | kind]");
            return ExitCode::from(2);
        }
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
}

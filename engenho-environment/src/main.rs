//! `engenho-environment`: raise the environments of the system whose pod this
//! is. `engenho-environment kind` prints the definition of the kind instead.

use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use engenho_environment::{Maker, MakerError, Rules};
use engenho_kube_client::{Connection, ReqwestKubeClient};

/// How many seconds pass between two looks.
const BEAT: &str = "ENGENHO_ENVIRONMENT_BEAT_SECONDS";
const BEAT_SECONDS: u64 = 5;

fn say(what: &str, why: &dyn std::fmt::Display) {
    eprintln!("engenho-environment: {what}: {why}");
}

fn beat() -> Result<Duration, String> {
    let Some(text) = std::env::var_os(BEAT) else {
        return Ok(Duration::from_secs(BEAT_SECONDS));
    };
    text.to_str()
        .and_then(|text| text.parse().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
        .ok_or_else(|| [BEAT, " is a number of seconds, at least 1"].concat())
}

async fn work(beat: Duration) -> Result<(), MakerError> {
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
        tokio::time::sleep(beat).await;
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
        [] => match beat() {
            Ok(beat) => work(beat).await,
            Err(why) => {
                say("its settings", &why);
                return ExitCode::from(2);
            }
        },
        ["kind"] => kind().await,
        _ => {
            say("usage", &"engenho-environment [kind]");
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

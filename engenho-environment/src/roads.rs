//! The roads out of an environment, and what it is to try one.
//!
//! A road is open when anything at its other end answers, and a refusal is an
//! answer. What was found leaves a pod as its exit code, which every
//! Kubernetes hands on.

use std::collections::BTreeSet;
use std::fmt;
use std::io::ErrorKind;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::time::Duration;

use serde::{Serialize, Serializer};
use tokio::net::{TcpStream, lookup_host};
use tokio::time::timeout;

/// What a road leads to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Side {
    /// An address outside.
    World,
    /// Who answers for a name that only the outside knows.
    Names,
    /// The machine the pod runs on.
    Host,
    /// The door by which a cloud gives out keys.
    Cloud,
}

impl Side {
    /// Every side.
    pub const ALL: [Self; 4] = [Self::World, Self::Names, Self::Host, Self::Cloud];

    /// Its word.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::World => "world",
            Self::Names => "names",
            Self::Host => "host",
            Self::Cloud => "cloud",
        }
    }

    const fn bit(self) -> u8 {
        match self {
            Self::World => 1,
            Self::Names => 2,
            Self::Host => 4,
            Self::Cloud => 8,
        }
    }
}

/// One road, as `world=1.1.1.1:443`. A `host` road may leave the address out:
/// it is then the machine the pod runs on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Road {
    side: Side,
    to: String,
}

impl fmt::Display for Road {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.side.word(), self.to)
    }
}

impl Serialize for Road {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// Why a road could not be read or tried.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Untried {
    /// It is not `SIDE=END`, or its end is not an address and a port.
    #[error(
        "{0}: a road is world, names, host or cloud, then = and an address and a port, or a name"
    )]
    NoRoad(String),
    /// The machine the pod runs on was not named, or by the loopback, which is
    /// the pod itself.
    #[error("nobody said where the host is")]
    NoHost,
}

impl FromStr for Road {
    type Err = Untried;

    fn from_str(text: &str) -> Result<Self, Untried> {
        let not = || Untried::NoRoad(text.to_owned());
        let (word, to) = text.split_once('=').ok_or_else(not)?;
        let side = Side::ALL
            .into_iter()
            .find(|side| side.word() == word)
            .ok_or_else(not)?;
        let port_alone = side == Side::Host
            && to
                .strip_prefix(':')
                .is_some_and(|port| port.parse::<u16>().is_ok());
        let fits = match side {
            Side::Names => !to.is_empty(),
            _ => port_alone || to.parse::<SocketAddr>().is_ok(),
        };
        if !fits {
            return Err(not());
        }
        Ok(Self {
            side,
            to: to.to_owned(),
        })
    }
}

impl Road {
    async fn is_open(&self, within: Duration, host: Option<&str>) -> Result<bool, Untried> {
        if self.side == Side::Names {
            let answered = timeout(within, lookup_host((self.to.as_str(), 0))).await;
            return Ok(answered.is_ok_and(|found| found.is_ok_and(|mut at| at.next().is_some())));
        }
        let to = if self.to.starts_with(':') {
            let host = host
                .filter(|host| !host.is_empty())
                .filter(|host| !host.parse::<IpAddr>().is_ok_and(|at| at.is_loopback()))
                .ok_or(Untried::NoHost)?;
            [host, &self.to].concat()
        } else {
            self.to.clone()
        };
        let to: SocketAddr = to.parse().map_err(|_| Untried::NoRoad(to))?;
        Ok(match timeout(within, TcpStream::connect(to)).await {
            Ok(Ok(_)) => true,
            Ok(Err(why)) => why.kind() == ErrorKind::ConnectionRefused,
            Err(_) => false,
        })
    }
}

/// Try every road, and say which sides are open.
///
/// # Errors
/// When one can not be tried: that says nothing of it.
pub async fn tried(
    roads: &[Road],
    within: Duration,
    host: Option<&str>,
) -> Result<BTreeSet<Side>, Untried> {
    let mut open = BTreeSet::new();
    for road in roads {
        let found = road.is_open(within, host).await?;
        println!("{road}: {}", if found { "open" } else { "shut" });
        if found {
            open.insert(road.side);
        }
    }
    Ok(open)
}

/// The first exit code that says a road is open.
const OPEN: u8 = 64;

/// What a pod that tried ends with: none when every road is shut.
#[must_use]
pub fn code_of(open: &BTreeSet<Side>) -> u8 {
    if open.is_empty() {
        return 0;
    }
    open.iter().fold(OPEN, |code, side| code | side.bit())
}

/// The sides an exit code says are open.
#[must_use]
pub fn open_by(code: i64) -> Vec<&'static str> {
    let Some(bits) = u8::try_from(code)
        .ok()
        .and_then(|code| code.checked_sub(OPEN))
        .filter(|bits| (1..16).contains(bits))
    else {
        return Vec::new();
    };
    Side::ALL
        .into_iter()
        .filter(|side| bits & side.bit() != 0)
        .map(Side::word)
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    const SOON: Duration = Duration::from_secs(5);

    #[test]
    fn every_set_of_open_roads_has_an_exit_code_of_its_own() {
        let mut codes = BTreeSet::new();
        for bits in 0_u8..16 {
            let open: BTreeSet<Side> = Side::ALL
                .into_iter()
                .filter(|side| bits & side.bit() != 0)
                .collect();
            let code = code_of(&open);
            assert!(codes.insert(code));
            let words: Vec<&str> = open.iter().map(|side| side.word()).collect();
            assert_eq!(open_by(i64::from(code)), words);
        }
        for says_nothing in [-1, 0, 1, 2, 63, 64, 80, 127, 137, 143, 300] {
            assert!(open_by(says_nothing).is_empty(), "{says_nothing}");
        }
    }

    #[test]
    fn a_road_that_can_not_be_tried_is_refused_before_it_is_believed() {
        for good in [
            "world=1.1.1.1:443",
            "world=[2606:4700:4700::1111]:443",
            "names=example.com",
            "host=:6443",
            "cloud=169.254.169.254:80",
        ] {
            assert_eq!(good.parse::<Road>().unwrap().to_string(), good);
        }
        for wrong in [
            "",
            "world",
            "moon=1.1.1.1:1",
            "world=example.com:443",
            "world=:443",
            "names=",
            "host=:x",
        ] {
            assert!(wrong.parse::<Road>().is_err(), "{wrong:?}");
        }
    }

    #[tokio::test]
    async fn a_road_is_open_when_its_end_answers_and_a_refusal_is_an_answer() {
        let door = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = door.local_addr().unwrap().port();
        let road = |text: String| text.parse::<Road>().unwrap();
        let at = |side: &str| road([side, "=127.0.0.1:", &port.to_string()].concat());
        let host = road([":", &port.to_string()].concat().replace(':', "host=:"));

        let open = tried(&[at("cloud"), at("host")], SOON, None).await;
        assert_eq!(open.unwrap(), BTreeSet::from([Side::Host, Side::Cloud]));
        for nobody in [None, Some(""), Some("127.0.0.1"), Some("::1")] {
            let said = tried(std::slice::from_ref(&host), SOON, nobody).await;
            assert_eq!(said, Err(Untried::NoHost), "{nobody:?}");
        }

        drop(door);
        let refused = tried(&[at("world")], SOON, None).await;
        assert_eq!(refused.unwrap(), BTreeSet::from([Side::World]));
    }
}

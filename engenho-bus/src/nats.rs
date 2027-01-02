//! NATS, as the road.

use async_nats::{Client, ConnectOptions};
use futures::StreamExt as _;
use futures::stream::BoxStream;

use crate::{BusError, Road};

/// A connection to the NATS of this system.
pub struct Nats(Client);

fn failed(why: &dyn std::fmt::Display) -> BusError {
    BusError::Road(why.to_string())
}

impl Nats {
    /// Connect to the first of `servers` that answers, with the credentials in
    /// the file `credentials` when there is one.
    ///
    /// # Errors
    /// When none answers, or the credentials can not be read.
    pub async fn connect(
        servers: Vec<String>,
        credentials: Option<&std::path::Path>,
    ) -> Result<Self, BusError> {
        let mut how = ConnectOptions::new().name("engenho-bus");
        if let Some(file) = credentials {
            how = how
                .credentials_file(file)
                .await
                .map_err(|why| failed(&why))?;
        }
        how.connect(servers)
            .await
            .map(Self)
            .map_err(|why| failed(&why))
    }
}

#[async_trait::async_trait]
impl Road for Nats {
    async fn say(&self, at: &str, word: Vec<u8>) -> Result<(), BusError> {
        self.0
            .publish(at.to_owned(), word.into())
            .await
            .map_err(|why| failed(&why))
    }

    async fn listen(&self, at: &str) -> Result<BoxStream<'static, Vec<u8>>, BusError> {
        let words = self
            .0
            .subscribe(at.to_owned())
            .await
            .map_err(|why| failed(&why))?;
        Ok(words.map(|word| word.payload.to_vec()).boxed())
    }
}

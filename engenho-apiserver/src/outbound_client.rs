//! The HTTPS requests engenho makes to servers the cluster's objects name.
//!
//! With a `caBundle` the server's certificate must come from one of its
//! authorities and from no other, public ones included: that is what stops
//! whoever holds the address from answering for the webhook. Without one the
//! public authorities are trusted. The certificate is checked against the
//! host in the URL, also when another address is dialled.

use std::collections::BTreeMap;
use std::error::Error;
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use engenho_controllers::outbound::Destination;
use serde_json::Value;

/// How many differently trusted servers are remembered at once.
const REMEMBERED: usize = 64;

/// Whom a client is for: the address dialled for a host, the authorities its
/// certificate must come from, whether any certificate will do, and whether
/// its connections are taken over, which HTTP/2 cannot do.
type Trust = (Option<(String, SocketAddr)>, Option<String>, bool, bool);

/// A request sent on as it came.
#[allow(missing_docs)]
pub struct Passed<'a> {
    pub method: reqwest::Method,
    pub url: reqwest::Url,
    pub dial: SocketAddr,
    pub ca_bundle: Option<&'a str>,
    pub any_certificate: bool,
    pub headers: reqwest::header::HeaderMap,
    pub body: Vec<u8>,
    /// Whether the connection is taken over when the server agrees.
    pub taken_over: bool,
    /// How long the whole answer may take; `None` for one that has no end.
    pub within: Option<Duration>,
}

/// Keeps one connection pool for each server and the authorities it is
/// checked against.
#[derive(Default)]
pub struct OutboundClient {
    clients: Mutex<BTreeMap<Trust, reqwest::Client>>,
    identity: Option<reqwest::Identity>,
}

impl OutboundClient {
    /// A client that shows every server the certificate and key in `pem`.
    ///
    /// # Errors
    /// They do not read.
    pub fn known_by(pem: &str) -> Result<Self, String> {
        Ok(Self {
            clients: Mutex::default(),
            identity: Some(reqwest::Identity::from_pem(pem.as_bytes()).map_err(|e| whole(&e))?),
        })
    }

    /// Send `request` and give back whatever is answered, its body unread.
    ///
    /// # Errors
    /// Nothing answered.
    pub async fn pass(&self, request: Passed<'_>) -> Result<reqwest::Response, String> {
        let host = request.url.host_str().unwrap_or_default().to_string();
        let mut sent = self
            .client(
                Some((host, request.dial)),
                request.ca_bundle,
                request.any_certificate,
                request.taken_over,
            )?
            .request(request.method, request.url)
            .headers(request.headers)
            .body(request.body);
        if let Some(within) = request.within {
            sent = sent.timeout(within);
        }
        sent.send().await.map_err(|e| whole(&e))
    }

    /// POST `body` to `to` and read the JSON it answers.
    ///
    /// # Errors
    /// What went wrong, down to its first cause.
    pub async fn post(
        &self,
        to: &Destination,
        ca_bundle: Option<&str>,
        within: Duration,
        body: &Value,
    ) -> Result<Value, String> {
        let mut url = reqwest::Url::parse(&to.url).map_err(|e| whole(&e))?;
        if url.scheme() != "https" {
            return Err(["the scheme is ", url.scheme(), " and must be https"].concat());
        }
        // How long it is waited for, told to the server as upstream tells it.
        url.query_pairs_mut()
            .append_pair("timeout", &format!("{}s", within.as_secs()));
        let host = url.host_str().unwrap_or_default().to_string();
        let answer = self
            .client(to.dial.map(|at| (host, at)), ca_bundle, false, false)?
            .post(url)
            .timeout(within)
            // One that speaks YAML too would else choose.
            .header(reqwest::header::ACCEPT, "application/json")
            .json(body)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    ["context deadline exceeded: ", &whole(&e)].concat()
                } else {
                    whole(&e)
                }
            })?;
        if !answer.status().is_success() {
            return Err(["it answered HTTP ", answer.status().as_str()].concat());
        }
        answer.json::<Value>().await.map_err(|e| whole(&e))
    }

    fn client(
        &self,
        dial: Option<(String, SocketAddr)>,
        ca_bundle: Option<&str>,
        any_certificate: bool,
        taken_over: bool,
    ) -> Result<reqwest::Client, String> {
        let ca_bundle = ca_bundle.filter(|b| !b.is_empty());
        let trust = (
            dial,
            ca_bundle.map(str::to_string),
            any_certificate,
            taken_over,
        );
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(client) = clients.get(&trust) {
            return Ok(client.clone());
        }
        let mut builder = reqwest::Client::builder()
            .use_rustls_tls()
            .redirect(reqwest::redirect::Policy::none());
        if let Some(identity) = &self.identity {
            builder = builder.identity(identity.clone());
        }
        if let Some((host, at)) = &trust.0 {
            builder = builder.no_proxy().resolve(host, *at);
        }
        if taken_over {
            builder = builder.http1_only();
        }
        if any_certificate {
            builder = builder.danger_accept_invalid_certs(true);
        } else if let Some(bundle) = ca_bundle {
            builder = builder.tls_built_in_root_certs(false);
            for authority in authorities(bundle)? {
                builder = builder.add_root_certificate(authority);
            }
        }
        let client = builder.build().map_err(|e| whole(&e))?;
        if clients.len() >= REMEMBERED {
            clients.clear();
        }
        clients.insert(trust, client.clone());
        Ok(client)
    }
}

/// The certificates in a `caBundle`: PEM, in base64.
fn authorities(bundle: &str) -> Result<Vec<reqwest::Certificate>, String> {
    let pem = base64::engine::general_purpose::STANDARD
        .decode(bundle)
        .map_err(|e| ["the caBundle is not base64: ", &e.to_string()].concat())?;
    let read = reqwest::Certificate::from_pem_bundle(&pem)
        .map_err(|e| ["the caBundle is not PEM: ", &whole(&e)].concat())?;
    if read.is_empty() {
        return Err("the caBundle holds no certificate".into());
    }
    Ok(read)
}

/// An error and everything that caused it: reqwest's own says only that a
/// request failed.
fn whole(error: &dyn Error) -> String {
    let mut said = vec![error.to_string()];
    let mut cause = error.source();
    while let Some(e) = cause {
        let next = e.to_string();
        if said.last() != Some(&next) {
            said.push(next);
        }
        cause = e.source();
    }
    said.join(": ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn what_cannot_be_trusted_is_not_called() {
        let client = OutboundClient::default();
        for (url, bundle, says) in [
            ("http://hook.example/", None, "must be https"),
            ("https://hook.example/", Some("not base64!"), "not base64"),
            (
                "https://hook.example/",
                Some("Zm9v"),
                "holds no certificate",
            ),
        ] {
            let refused = client
                .post(
                    &Destination::url(url),
                    bundle,
                    Duration::from_secs(1),
                    &Value::Null,
                )
                .await
                .unwrap_err();
            assert!(refused.contains(says), "{refused}");
        }
    }
}

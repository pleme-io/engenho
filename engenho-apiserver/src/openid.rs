//! Who signs the tokens of service accounts, told as OpenID Connect tells it:
//! with `/.well-known/openid-configuration` and `/openid/v1/jwks` somebody
//! outside can check a token without asking the API server about it.

use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::error::ApiError;
use crate::router::RouterState;
use crate::sa_token::SaIssuer;

pub const CONFIGURATION: &str = "/.well-known/openid-configuration";
pub const KEYS: &str = "/openid/v1/jwks";

/// For how long somebody may keep the answer.
const KEPT_FOR: &str = "public, max-age=3600";

fn issuer(state: &RouterState) -> Result<&SaIssuer, ApiError> {
    state
        .token_issuer
        .as_deref()
        .ok_or_else(|| ApiError::NotFound("this server signs no service account tokens".into()))
}

fn told(kind: &'static str, body: &Value) -> Response {
    (
        [(CONTENT_TYPE, kind), (CACHE_CONTROL, KEPT_FOR)],
        body.to_string(),
    )
        .into_response()
}

fn configuration_of(issuer: &str) -> Value {
    let keys = [issuer.trim_end_matches('/'), KEYS].concat();
    json!({
        "issuer": issuer,
        "jwks_uri": keys,
        "response_types_supported": ["id_token"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["EdDSA"],
    })
}

fn key_of(public: &[u8; 32]) -> Value {
    let id = Sha256::digest(public);
    json!({
        "use": "sig",
        "kty": "OKP",
        "crv": "Ed25519",
        "alg": "EdDSA",
        "kid": URL_SAFE_NO_PAD.encode(id),
        "x": URL_SAFE_NO_PAD.encode(public),
    })
}

pub(crate) async fn configuration(State(state): State<RouterState>) -> Result<Response, ApiError> {
    let of = issuer(&state)?;
    Ok(told("application/json", &configuration_of(&of.issuer)))
}

pub(crate) async fn keys(State(state): State<RouterState>) -> Result<Response, ApiError> {
    let of = issuer(&state)?;
    let keys: Vec<Value> = of
        .accepted
        .now()
        .iter()
        .map(|key| key_of(key.as_bytes()))
        .collect();
    Ok(told("application/jwk-set+json", &json!({ "keys": keys })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_are_where_the_configuration_says_they_are() {
        let said = configuration_of("https://kubernetes.default.svc");
        assert_eq!(
            said["jwks_uri"],
            "https://kubernetes.default.svc/openid/v1/jwks"
        );
        let key = key_of(&[7; 32]);
        assert_eq!(
            (&key["kty"], &key["crv"]),
            (&json!("OKP"), &json!("Ed25519"))
        );
        assert_eq!(
            URL_SAFE_NO_PAD.decode(key["x"].as_str().unwrap()).unwrap(),
            [7; 32]
        );
    }
}

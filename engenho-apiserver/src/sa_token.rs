//! SERVICEACCOUNT TOKENS — issuing and validating the credential every
//! in-cluster workload uses.
//!
//! ★ WHAT ITS ABSENCE BLOCKED. `authn.rs` recognised a ServiceAccount
//! bearer token and returned a typed 401: correct, honest, and total. Every
//! in-cluster client authenticates with one of these — controllers,
//! operators, anything using the mounted token — so without issuance and
//! validation NOTHING running inside the cluster can talk to the apiserver
//! as itself. It is the single credential a Kubernetes workload is
//! guaranteed to have, and it was the one credential engenho could not
//! accept.
//!
//! ★ BOUND TOKENS, NOT LEGACY ONES. Upstream deprecated the forever-valid
//! Secret-backed token precisely because it never expires and survives the
//! deletion of the ServiceAccount it names. Tokens here always carry `exp`
//! and always name what they are bound to, so a leaked token is bounded in
//! time and a token for a deleted workload is identifiable as stale. There
//! is deliberately no way to mint one without an expiry — the API takes a
//! lifetime, it does not default to forever.
//!
//! ★ VALIDATION REJECTS BY DEFAULT AND NAMES THE REASON. Every failure is a
//! distinct variant: a signature that does not verify, an expired token, a
//! wrong issuer, and a wrong audience are four different security events,
//! and collapsing them to "invalid" makes the audit log useless for telling
//! an attack from a clock skew.
//!
//! ★ AUDIENCE IS CHECKED, NOT ADVISORY. A token minted for a webhook must
//! not authenticate against the apiserver; that is the entire reason bound
//! tokens carry `aud`. Skipping the check turns every audience-scoped token
//! into a cluster-wide credential.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use ed25519_dalek::{Signature, Signer as _, SigningKey, Verifier as _, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, PoisonError, RwLock};
use thiserror::Error;

/// What a token says about itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claims {
    /// Issuer — the apiserver that minted it.
    pub iss: String,
    /// Subject: `system:serviceaccount:<namespace>:<name>`.
    pub sub: String,
    /// Audiences this token is valid for.
    pub aud: Vec<String>,
    /// Expiry, seconds since the epoch.
    pub exp: i64,
    /// Issued-at, seconds since the epoch.
    pub iat: i64,
    /// Which token this is, and no other.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jti: Option<String>,
    /// Upstream's bound-object claim namespace.
    #[serde(rename = "kubernetes.io", skip_serializing_if = "Option::is_none")]
    pub kubernetes: Option<KubeClaims>,
}

/// The `kubernetes.io` claim block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KubeClaims {
    pub namespace: String,
    pub serviceaccount: NamedUid,
    /// The Pod this token was bound to, when it was projected into one.
    ///
    /// Present so a token that outlives its Pod is IDENTIFIABLE as stale —
    /// the whole point of a bound token over the legacy forever-token.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pod: Option<NamedUid>,
    /// The machine that pod was on when the token was made.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NamedUid>,
}

/// A name/uid pair, as upstream spells it in the claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamedUid {
    pub name: String,
    pub uid: String,
}

/// Why a token was rejected.
///
/// Four distinct variants on purpose: a bad signature, an expiry, a wrong
/// issuer and a wrong audience are four different security events, and
/// collapsing them makes an audit log useless for telling an attack from
/// clock skew.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TokenError {
    #[error("token is malformed: {0}")]
    Malformed(String),
    #[error("token signature does not verify")]
    BadSignature,
    #[error("token expired at {exp} (now {now})")]
    Expired { exp: i64, now: i64 },
    #[error("token issuer {got:?} is not {want:?}")]
    WrongIssuer { got: String, want: String },
    #[error("token audience {got:?} does not include {want:?}")]
    WrongAudience { got: Vec<String>, want: String },
}

/// A value that changes while others hold it: whoever holds a copy reads what
/// was put there last.
#[derive(Clone, Debug)]
pub struct Live<T>(Arc<RwLock<Arc<T>>>);

impl<T> Live<T> {
    /// What stands there now.
    #[must_use]
    pub fn now(&self) -> Arc<T> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Put `value` there.
    pub fn put(&self, value: T) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(value);
    }
}

impl<T> From<T> for Live<T> {
    fn from(value: T) -> Self {
        Self(Arc::new(RwLock::new(Arc::new(value))))
    }
}

impl From<VerifyingKey> for Live<Vec<VerifyingKey>> {
    fn from(key: VerifyingKey) -> Self {
        vec![key].into()
    }
}

/// The subject string upstream uses for a ServiceAccount.
///
/// A constant function rather than a literal at each call site: the
/// `system:serviceaccount:` prefix is what RBAC matches on, and a typo in
/// one place would produce a token that authenticates as a principal no
/// RoleBinding names — an authenticated request that can do nothing, which
/// reads as a permissions bug rather than a typo.
#[must_use]
pub fn subject_for(namespace: &str, name: &str) -> String {
    format!("system:serviceaccount:{namespace}:{name}")
}

/// The group set a ServiceAccount principal carries.
///
/// Upstream puts every SA in `system:serviceaccounts` AND in a per-namespace
/// group, and a great many default RoleBindings key on the latter. Emitting
/// only the first would silently strip permissions the cluster grants by
/// convention.
/// ── ★ `system:authenticated` IS NOT OPTIONAL, AND ITS ABSENCE 403s DISCOVERY ─
///
/// Upstream puts EVERY successfully authenticated identity — service accounts
/// included — into `system:authenticated`, and the default `system:discovery`
/// ClusterRoleBinding is keyed on exactly that group. Omitting it left every
/// SA authenticated but outside the one group the discovery grant names, so
/// `GET /api` and `GET /apis` answered **403** for every in-cluster client
/// while answering 200 for the admin kubeconfig — which is why `kubectl
/// api-resources` passed and the controllers did not.
///
/// Measured on rio 2026-09-15: FluxCD's source-controller and
/// notification-controller crash-looped on
///   `failed to determine if *v1.Bucket is namespaced:
///    failed to get restmapping: failed to get server groups: unknown`
/// — client-go's rendering of that 403 — while the ClusterRole, the
/// ClusterRoleBinding and every discovery surface were individually correct.
/// The role existed, the binding existed, the subject group simply never
/// reached the request.
///
/// This is the same mistake the paragraph above warns about, made one level
/// up: enumerating the groups a reader thinks of and missing the one the
/// cluster grants by convention.
#[must_use]
pub fn groups_for(namespace: &str) -> Vec<String> {
    vec![
        // The SAME constant the admin and client-cert identities use, not a
        // second copy of the string — a duplicate is how this omission returns.
        engenho_types::auth::GROUP_AUTHENTICATED.to_string(),
        "system:serviceaccounts".to_string(),
        format!("system:serviceaccounts:{namespace}"),
    ]
}

/// Mint a bound ServiceAccount token.
///
/// `now` and `lifetime_secs` are supplied rather than read: the clock is
/// not this module's to read, and a caller that must choose a lifetime
/// cannot accidentally mint a forever-token.
pub fn issue(
    key: &SigningKey,
    issuer: &str,
    namespace: &str,
    name: &str,
    uid: &str,
    audiences: &[String],
    pod: Option<NamedUid>,
    now: i64,
    lifetime_secs: i64,
) -> Result<String, TokenError> {
    let holder = Holder { pod, node: None };
    issue_to(
        key,
        issuer,
        (namespace, name, uid),
        audiences,
        holder,
        now,
        lifetime_secs,
    )
}

/// Who holds a token: the pod it was made for, and the machine that pod is on.
#[derive(Clone, Debug, Default)]
#[allow(missing_docs)]
pub struct Holder {
    pub pod: Option<NamedUid>,
    pub node: Option<NamedUid>,
}

/// [`issue`], for a holder that says where it is.
///
/// # Errors
/// As [`issue`].
pub fn issue_to(
    key: &SigningKey,
    issuer: &str,
    (namespace, name, uid): (&str, &str, &str),
    audiences: &[String],
    holder: Holder,
    now: i64,
    lifetime_secs: i64,
) -> Result<String, TokenError> {
    let claims = Claims {
        iss: issuer.to_string(),
        sub: subject_for(namespace, name),
        aud: audiences.to_vec(),
        exp: now + lifetime_secs,
        iat: now,
        jti: Some(engenho_types::name::by_chance()),
        kubernetes: Some(KubeClaims {
            namespace: namespace.to_string(),
            serviceaccount: NamedUid {
                name: name.to_string(),
                uid: uid.to_string(),
            },
            pod: holder.pod,
            node: holder.node,
        }),
    };
    // `EdDSA` is the JOSE name for ed25519. `typ: JWT` is required by
    // strict verifiers and costs nothing to emit.
    let header = serde_json::json!({ "alg": "EdDSA", "typ": "JWT" });
    let h =
        B64.encode(serde_json::to_vec(&header).map_err(|e| TokenError::Malformed(e.to_string()))?);
    let c =
        B64.encode(serde_json::to_vec(&claims).map_err(|e| TokenError::Malformed(e.to_string()))?);
    let signing_input = [h.as_str(), ".", c.as_str()].concat();
    let sig = key.sign(signing_input.as_bytes());
    Ok([signing_input.as_str(), ".", &B64.encode(sig.to_bytes())].concat())
}

/// Verify a token and return its claims.
///
/// Checks, in order: structure, signature, expiry, issuer, audience. The
/// SIGNATURE is checked before anything else that reads the claims —
/// trusting an unverified claim to decide whether to keep verifying is how
/// a forged token steers its own validation.
pub fn verify(
    key: &VerifyingKey,
    token: &str,
    issuer: &str,
    audience: &str,
    now: i64,
) -> Result<Claims, TokenError> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(TokenError::Malformed(format!(
            "expected 3 dot-separated segments, got {}",
            parts.len()
        )));
    }
    let signing_input = [parts[0], ".", parts[1]].concat();
    let sig_bytes = B64
        .decode(parts[2])
        .map_err(|e| TokenError::Malformed(e.to_string()))?;
    let sig = Signature::from_slice(&sig_bytes).map_err(|_| TokenError::BadSignature)?;
    key.verify(signing_input.as_bytes(), &sig)
        .map_err(|_| TokenError::BadSignature)?;

    let claims: Claims = serde_json::from_slice(
        &B64.decode(parts[1])
            .map_err(|e| TokenError::Malformed(e.to_string()))?,
    )
    .map_err(|e| TokenError::Malformed(e.to_string()))?;

    if claims.exp <= now {
        return Err(TokenError::Expired {
            exp: claims.exp,
            now,
        });
    }
    if claims.iss != issuer {
        return Err(TokenError::WrongIssuer {
            got: claims.iss.clone(),
            want: issuer.to_string(),
        });
    }
    // An empty audience list authenticates NOWHERE rather than everywhere.
    // The permissive reading would turn every token into a cluster-wide
    // credential the moment a minting bug dropped the field.
    if !claims.aud.iter().any(|a| a == audience) {
        return Err(TokenError::WrongAudience {
            got: claims.aud.clone(),
            want: audience.to_string(),
        });
    }
    Ok(claims)
}

/// [`verify`] under any of `keys`: while one takes the place of another, both
/// are good.
///
/// # Errors
/// As [`verify`]. A token that none of them signed is [`TokenError::BadSignature`].
pub fn verify_any(
    keys: &[VerifyingKey],
    token: &str,
    issuer: &str,
    audience: &str,
    now: i64,
) -> Result<Claims, TokenError> {
    let mut answer = Err(TokenError::BadSignature);
    for key in keys {
        answer = verify(key, token, issuer, audience, now);
        if answer != Err(TokenError::BadSignature) {
            break;
        }
    }
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    /// THE GATE. A ServiceAccount must land in `system:authenticated`, because
    /// the default `system:discovery` ClusterRoleBinding is keyed on that group
    /// and nothing else grants `/api` + `/apis` to an in-cluster client.
    ///
    /// Without it every SA authenticated fine and then took 403 on discovery,
    /// while admin and client-cert identities were unaffected — so `kubectl`
    /// worked and only the controllers failed. Measured on rio 2026-09-15:
    /// FluxCD's source-controller and notification-controller crash-looped on
    /// `failed to get server groups`, with the ClusterRole, the binding, and
    /// every discovery surface each individually correct.
    #[test]
    fn a_service_account_is_in_system_authenticated() {
        let g = groups_for("flux-system");
        assert!(
            g.contains(&engenho_types::auth::GROUP_AUTHENTICATED.to_string()),
            "an SA outside system:authenticated takes 403 on /api and /apis, \
             which surfaces as 'failed to get server groups' three layers away: {g:?}"
        );
        // The namespace-scoped groups upstream also grants, still present.
        assert!(g.contains(&"system:serviceaccounts".to_string()), "{g:?}");
        assert!(
            g.contains(&"system:serviceaccounts:flux-system".to_string()),
            "{g:?}"
        );
    }

    fn key() -> SigningKey {
        // Deterministic so tests are reproducible; never a pattern for
        // production key material.
        SigningKey::from_bytes(&[7u8; 32])
    }

    const ISS: &str = "https://engenho.local";
    const AUD: &str = "https://kubernetes.default.svc";
    const NOW: i64 = 1_800_000_000;

    fn mint(aud: &[&str], now: i64, lifetime: i64) -> String {
        issue(
            &key(),
            ISS,
            "default",
            "builder",
            "sa-uid",
            &aud.iter().map(|s| (*s).to_string()).collect::<Vec<_>>(),
            Some(NamedUid {
                name: "pod-1".into(),
                uid: "pod-uid".into(),
            }),
            now,
            lifetime,
        )
        .expect("mints")
    }

    #[test]
    fn a_freshly_minted_token_verifies_and_carries_its_identity() {
        // Anti-vacuity: a verifier that rejected everything would pass
        // every negative test below.
        let t = mint(&[AUD], NOW, 3600);
        let c = verify(&key().verifying_key(), &t, ISS, AUD, NOW + 1).expect("verifies");
        assert_eq!(c.sub, "system:serviceaccount:default:builder");
        assert_eq!(c.iss, ISS);
        let k = c.kubernetes.expect("bound claims");
        assert_eq!(k.namespace, "default");
        assert_eq!(k.serviceaccount.uid, "sa-uid");
        // The pod binding is what makes a token outliving its Pod
        // IDENTIFIABLE as stale.
        assert_eq!(k.pod.expect("pod binding").uid, "pod-uid");
    }

    #[test]
    fn a_tampered_token_fails_on_the_signature() {
        let t = mint(&[AUD], NOW, 3600);
        let mut parts: Vec<&str> = t.split('.').collect();
        // Re-encode claims with an escalated subject, keeping the original
        // signature — the exact forgery the signature exists to stop.
        let forged = B64.encode(
            serde_json::to_vec(&serde_json::json!({
                "iss": ISS, "sub": "system:serviceaccount:kube-system:admin",
                "aud": [AUD], "exp": NOW + 3600, "iat": NOW
            }))
            .unwrap(),
        );
        parts[1] = &forged;
        let tampered = parts.join(".");
        assert_eq!(
            verify(&key().verifying_key(), &tampered, ISS, AUD, NOW + 1),
            Err(TokenError::BadSignature)
        );
    }

    #[test]
    fn the_signature_is_checked_before_any_claim_is_trusted() {
        // Trusting an unverified claim to decide whether to keep verifying
        // is how a forged token steers its own validation. A token with a
        // bad signature AND an expired exp must report the SIGNATURE.
        let t = mint(&[AUD], NOW - 10_000, 1);
        let mut parts: Vec<&str> = t.split('.').collect();
        let other = B64.encode([9u8; 64]);
        parts[2] = &other;
        let bad = parts.join(".");
        assert_eq!(
            verify(&key().verifying_key(), &bad, ISS, AUD, NOW),
            Err(TokenError::BadSignature)
        );
    }

    #[test]
    fn an_expired_token_is_refused_and_says_so() {
        let t = mint(&[AUD], NOW, 60);
        match verify(&key().verifying_key(), &t, ISS, AUD, NOW + 61) {
            Err(TokenError::Expired { exp, now }) => {
                assert_eq!(exp, NOW + 60);
                assert_eq!(now, NOW + 61);
            }
            other => panic!("expected Expired, got {other:?}"),
        }
        // Exactly at expiry is expired — `<=`, not `<`. An off-by-one here
        // keeps a token alive for one more second than it promised.
        assert!(verify(&key().verifying_key(), &t, ISS, AUD, NOW + 60).is_err());
    }

    #[test]
    fn a_token_for_another_audience_does_not_authenticate_here() {
        // The entire reason bound tokens carry `aud`: a token minted for a
        // webhook must not work against the apiserver.
        let t = mint(&["https://vault.example"], NOW, 3600);
        match verify(&key().verifying_key(), &t, ISS, AUD, NOW + 1) {
            Err(TokenError::WrongAudience { got, want }) => {
                assert_eq!(got, vec!["https://vault.example".to_string()]);
                assert_eq!(want, AUD);
            }
            other => panic!("expected WrongAudience, got {other:?}"),
        }
    }

    #[test]
    fn an_empty_audience_authenticates_nowhere_not_everywhere() {
        // The permissive reading would turn every token into a
        // cluster-wide credential the moment a minting bug dropped it.
        let t = mint(&[], NOW, 3600);
        assert!(matches!(
            verify(&key().verifying_key(), &t, ISS, AUD, NOW + 1),
            Err(TokenError::WrongAudience { .. })
        ));
    }

    #[test]
    fn a_token_from_another_issuer_is_refused() {
        let t = mint(&[AUD], NOW, 3600);
        assert!(matches!(
            verify(&key().verifying_key(), &t, "https://other", AUD, NOW + 1),
            Err(TokenError::WrongIssuer { .. })
        ));
    }

    #[test]
    fn a_token_signed_by_a_different_key_is_refused() {
        let t = mint(&[AUD], NOW, 3600);
        let other = SigningKey::from_bytes(&[8u8; 32]).verifying_key();
        assert_eq!(
            verify(&other, &t, ISS, AUD, NOW + 1),
            Err(TokenError::BadSignature)
        );
    }

    #[test]
    fn a_structurally_malformed_token_is_refused_not_panicked_on() {
        for bad in ["", "a", "a.b", "a.b.c.d", "not-base64.at.all"] {
            assert!(
                verify(&key().verifying_key(), bad, ISS, AUD, NOW).is_err(),
                "must refuse: {bad:?}"
            );
        }
    }

    #[test]
    fn the_group_set_includes_the_per_namespace_group() {
        // Many default RoleBindings key on it; emitting only the broad
        // group would silently strip permissions the cluster grants by
        // convention.
        let g = groups_for("kube-system");
        assert!(g.contains(&"system:serviceaccounts".to_string()));
        assert!(g.contains(&"system:serviceaccounts:kube-system".to_string()));
    }

    #[test]
    fn the_subject_prefix_is_the_one_rbac_matches_on() {
        // A typo here produces a token that authenticates as a principal no
        // RoleBinding names — an authenticated request that can do nothing,
        // which reads as a permissions bug rather than a typo.
        assert_eq!(
            subject_for("default", "builder"),
            "system:serviceaccount:default:builder"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────
// KEY PERSISTENCE
// ─────────────────────────────────────────────────────────────────────

/// The ServiceAccount signing keypair, persisted beside the cluster PKI.
///
/// It MUST survive a restart. A fresh key on every boot invalidates every
/// token already handed to a running pod, and the pod does not re-read its
/// token file — so the whole cluster would silently lose its identity on a
/// restart with nothing logging why.
#[derive(Clone)]
pub struct SaKeypair {
    /// Signs tokens. Held by whatever issues them.
    pub signing: SigningKey,
    /// Verifies tokens. Held by the authenticator.
    pub verifying: VerifyingKey,
}

impl std::fmt::Debug for SaKeypair {
    /// Never render the key material. A `{:?}` of a struct holding this in a
    /// log line would publish the cluster's identity.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SaKeypair(<redacted>)")
    }
}

/// Everything the `/token` subresource needs to mint: the signing half plus
/// the `iss` and default `aud` a minted token must carry.
///
/// Deliberately the MIRROR of [`crate::authn::SaVerifier`] — same issuer, same
/// audience, opposite half of the keypair. They are constructed from one
/// [`SaKeypair`] at boot so the server cannot mint tokens its own
/// authenticator would reject, which is the failure this pairing exists to
/// make unrepresentable.
#[derive(Clone)]
pub struct SaIssuer {
    /// Signs minted tokens.
    pub signing: Live<SigningKey>,
    /// A token signed with one of these is good.
    pub accepted: Live<Vec<VerifyingKey>>,
    /// The `iss` every minted token carries.
    pub issuer: String,
    /// The `aud` used when a `TokenRequest` names none.
    pub default_audience: String,
}

impl std::fmt::Debug for SaIssuer {
    /// Never render the signing key. A `{:?}` in a log line would publish the
    /// ability to mint a token for ANY ServiceAccount in the cluster.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaIssuer")
            .field("issuer", &self.issuer)
            .field("default_audience", &self.default_audience)
            .finish_non_exhaustive()
    }
}

/// Load the SA signing keypair from `<data_dir>/pki/sa.key`, generating and
/// persisting one on first boot.
///
/// Mirrors [`crate::pki::load_or_generate_ca`] deliberately, including the
/// directory, so an operator finds every piece of cluster identity in one
/// place. The file holds the 32 raw seed bytes.
///
/// # Errors
///
/// Any filesystem failure, or a key file that is not exactly 32 bytes —
/// which is a truncated or foreign file, and is refused rather than padded
/// into a valid-but-wrong key.
pub fn load_or_generate_sa_key(data_dir: &std::path::Path) -> std::io::Result<SaKeypair> {
    let pki_dir = crate::PkiFile::dir(data_dir);
    let key_path = crate::PkiFile::SaKey.path(data_dir);

    let seed: [u8; 32] = if key_path.exists() {
        let bytes = std::fs::read(&key_path)?;
        <[u8; 32]>::try_from(bytes.as_slice()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "{}: expected a 32-byte ed25519 seed, found {} bytes — \
                     refusing to derive a key from a truncated or foreign file",
                    key_path.display(),
                    bytes.len()
                ),
            )
        })?
    } else {
        std::fs::create_dir_all(&pki_dir)?;
        // Random, not `blake3::derive_key` like the PKI. See the dependency
        // comment in Cargo.toml: the CA's determinism buys a byte-identical
        // kubeconfig and costs nothing, while a derivable SA signing key
        // would let anyone with the source mint a token for any
        // ServiceAccount.
        let mut seed = [0u8; 32];
        getrandom::getrandom(&mut seed).map_err(|e| {
            std::io::Error::other(format!("no OS entropy for the SA signing key: {e}"))
        })?;
        std::fs::write(&key_path, seed)?;
        // 0600: the private half of the cluster's identity. Anyone who can
        // read it can mint a token for any ServiceAccount, including
        // system:masters-bound ones.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600))?;
        }
        seed
    };

    let signing = SigningKey::from_bytes(&seed);
    let verifying = signing.verifying_key();
    Ok(SaKeypair { signing, verifying })
}

#[cfg(test)]
mod keypair_tests {
    use super::{issue, load_or_generate_sa_key, verify};

    /// The key SURVIVES a restart. A fresh key each boot would invalidate
    /// every token already in a running pod, silently.
    #[test]
    fn the_key_is_stable_across_loads() {
        let dir = tempfile::tempdir().expect("tempdir");
        let a = load_or_generate_sa_key(dir.path()).expect("first load generates");
        let b = load_or_generate_sa_key(dir.path()).expect("second load reuses");
        assert_eq!(
            a.signing.to_bytes(),
            b.signing.to_bytes(),
            "a restart must not mint a new identity"
        );

        // And a token minted before the reload still verifies after it.
        let tok = issue(
            &a.signing,
            "https://kubernetes.default.svc",
            "pangea-system",
            "pangea-operator",
            "uid-1",
            &["api".to_string()],
            None,
            1_000,
            3600,
        )
        .expect("issue");
        verify(
            &b.verifying,
            &tok,
            "https://kubernetes.default.svc",
            "api",
            1_100,
        )
        .expect("a token from before the restart must still verify");
    }

    /// A truncated or foreign key file is REFUSED, never padded into a
    /// valid-but-wrong key that would silently reject every live token.
    #[test]
    fn a_wrong_sized_key_file_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("pki")).expect("mkdir");
        std::fs::write(dir.path().join("pki/sa.key"), b"too short").expect("write");
        let err = load_or_generate_sa_key(dir.path()).expect_err("must refuse");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("32-byte"), "{err}");
    }

    /// The key material never appears in a Debug rendering.
    #[test]
    fn debug_never_leaks_the_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let kp = load_or_generate_sa_key(dir.path()).expect("load");
        let rendered = format!("{kp:?}");
        assert_eq!(rendered, "SaKeypair(<redacted>)");
        let hex: String = kp
            .signing
            .to_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert!(
            !rendered.contains(&hex[..8]),
            "key material must not render"
        );
    }
}

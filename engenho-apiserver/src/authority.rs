//! Who signs a node's certificates.
//!
//! A node makes its own keys. The certificates over them come from an
//! [`Authority`]: the CA itself where the node holds it ([`ClusterCa`]), or
//! another member that does. Either way the private keys never leave the node,
//! and one place, [`ClusterCa::sign_leaf`], says what a certificate may hold.

use async_trait::async_trait;
use rcgen::KeyPair;
use serde::{Deserialize, Serialize};

use crate::pki::{
    CTX_CLIENT, CTX_FRONT_PROXY_CLIENT, CTX_SERVER, ClientMaterial, ClusterCa, FrontProxy,
    LeafSeed, PkiError, ServerSanInputs, TlsMaterial, cluster_keypair, server_names,
};
use crate::pki_rotation::Lease;

/// What a certificate is for, which decides everything in it but the key and
/// the span.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeafRole {
    /// The API is served under it, as each of `names`.
    Server {
        /// The names and addresses it answers for.
        names: Vec<String>,
    },
    /// The node's own administrator shows it.
    Admin,
    /// engenho shows it to an API server behind it.
    FrontProxy,
}

/// A certificate asked for, over a key only the asker holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeafAsk {
    /// What it is for.
    pub role: LeafRole,
    /// The raw ed25519 public key.
    pub public_key: Vec<u8>,
    /// From when to when.
    pub lease: Lease,
    /// The member whose machine it is for. Whoever signs writes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<u64>,
}

/// A signed certificate and whose it is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedLeaf {
    /// The certificate.
    pub cert_pem: String,
    /// The authority that signed it.
    pub authority_pem: String,
    /// The lease it was signed under.
    pub lease: Lease,
}

/// Signs a node's certificates.
#[async_trait]
pub trait Authority: Send + Sync {
    /// The system's CA certificate.
    fn ca_cert_pem(&self) -> &str;

    /// What this node derives its own keys from.
    fn leaf_seed(&self) -> &LeafSeed;

    /// Whether anyone could sign as this authority.
    fn is_publicly_derivable(&self) -> bool {
        false
    }

    /// Sign what is asked for.
    ///
    /// # Errors
    /// It could not be signed.
    async fn sign(&self, ask: &LeafAsk) -> Result<SignedLeaf, PkiError>;
}

#[async_trait]
impl Authority for ClusterCa {
    fn ca_cert_pem(&self) -> &str {
        self.cert_pem()
    }

    fn leaf_seed(&self) -> &LeafSeed {
        self.seed()
    }

    fn is_publicly_derivable(&self) -> bool {
        Self::is_publicly_derivable(self)
    }

    async fn sign(&self, ask: &LeafAsk) -> Result<SignedLeaf, PkiError> {
        self.sign_leaf(&LeafAsk {
            member: ask.member.or(self.member()),
            ..ask.clone()
        })
    }
}

/// A key of this node and the certificate it wants over it.
pub(crate) struct Wanted {
    key: KeyPair,
    pub(crate) ask: LeafAsk,
}

impl Wanted {
    fn new(
        context: &str,
        seed: &LeafSeed,
        role: LeafRole,
        lease: &Lease,
    ) -> Result<Self, PkiError> {
        let key = cluster_keypair(context, seed.bytes())?;
        let ask = LeafAsk {
            role,
            public_key: key.public_key_raw().to_vec(),
            lease: *lease,
            member: None,
        };
        Ok(Self { key, ask })
    }

    pub(crate) fn server(
        seed: &LeafSeed,
        san: &ServerSanInputs<'_>,
        lease: &Lease,
    ) -> Result<Self, PkiError> {
        let names = server_names(san)?;
        Self::new(CTX_SERVER, seed, LeafRole::Server { names }, lease)
    }

    pub(crate) fn admin(seed: &LeafSeed, lease: &Lease) -> Result<Self, PkiError> {
        Self::new(CTX_CLIENT, seed, LeafRole::Admin, lease)
    }

    pub(crate) fn front_proxy(seed: &LeafSeed) -> Result<Self, PkiError> {
        Self::new(
            CTX_FRONT_PROXY_CLIENT,
            seed,
            LeafRole::FrontProxy,
            &Lease::standing(2),
        )
    }

    pub(crate) fn into_client(self, signed: &SignedLeaf) -> ClientMaterial {
        ClientMaterial {
            cert_pem: signed.cert_pem.clone(),
            key_pem: self.key.serialize_pem(),
        }
    }

    pub(crate) fn into_server(self, signed: &SignedLeaf) -> TlsMaterial {
        let LeafRole::Server { names: sans } = self.ask.role else {
            unreachable!("only `Wanted::server` is made into server material");
        };
        TlsMaterial {
            cert_chain_pem: [signed.cert_pem.as_str(), "\n", &signed.authority_pem].concat(),
            key_pem: self.key.serialize_pem(),
            ca_cert_pem: signed.authority_pem.clone(),
            sans,
            client_verifier: None,
            live_cert: None,
        }
    }
}

/// The API's server material, signed by `authority`, and the lease it got.
///
/// # Errors
/// A name does not read, or it could not be signed.
pub async fn server_material(
    authority: &dyn Authority,
    san: &ServerSanInputs<'_>,
    lease: &Lease,
) -> Result<(TlsMaterial, Lease), PkiError> {
    let wanted = Wanted::server(authority.leaf_seed(), san, lease)?;
    let signed = authority.sign(&wanted.ask).await?;
    Ok((wanted.into_server(&signed), signed.lease))
}

/// The administrator's client material, signed by `authority`, and the lease
/// it got.
///
/// # Errors
/// It could not be signed.
pub async fn admin_material(
    authority: &dyn Authority,
    lease: &Lease,
) -> Result<(ClientMaterial, Lease), PkiError> {
    let wanted = Wanted::admin(authority.leaf_seed(), lease)?;
    let signed = authority.sign(&wanted.ask).await?;
    Ok((wanted.into_client(&signed), signed.lease))
}

/// What engenho shows an API server behind it, signed by `authority`.
///
/// # Errors
/// It could not be signed.
pub async fn front_proxy(authority: &dyn Authority) -> Result<FrontProxy, PkiError> {
    let wanted = Wanted::front_proxy(authority.leaf_seed())?;
    let signed = authority.sign(&wanted.ask).await?;
    Ok(FrontProxy {
        ca_cert_pem: signed.authority_pem.clone(),
        client: wanted.into_client(&signed),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pki::{LeafSeed, load_or_generate_ca};

    #[tokio::test]
    async fn a_key_made_elsewhere_is_signed_and_the_authority_never_sees_it() {
        let (home, away) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let ca = load_or_generate_ca(home.path()).unwrap();
        let seed = LeafSeed::load_or_generate(away.path()).unwrap();
        let wanted = Wanted::admin(&seed, &Lease::standing(7)).unwrap();
        let asked = serde_json::to_string(&wanted.ask).unwrap();
        let signed = ca
            .sign(&serde_json::from_str(&asked).unwrap())
            .await
            .unwrap();
        let client = wanted.into_client(&signed);
        assert!(!asked.contains(client.key_pem.lines().nth(1).unwrap()));

        let der = rustls_pemfile::certs(&mut client.cert_pem.as_bytes())
            .next()
            .unwrap()
            .unwrap();
        let who = crate::pki::parse_client_cert(&der).unwrap().unwrap();
        assert_eq!(who.common_name, "engenho-admin");
        assert_eq!(who.member, None);
        let verifier = crate::pki::client_verifier(&ca).unwrap();
        verifier
            .verify_client_cert(&der, &[], rustls::pki_types::UnixTime::now())
            .expect("it chains to the system's CA");
        let key = rustls_pemfile::private_key(&mut client.key_pem.as_bytes())
            .unwrap()
            .unwrap();
        let signer = rustls::crypto::ring::sign::any_supported_type(&key).unwrap();
        rustls::sign::CertifiedKey::new(vec![der], signer)
            .keys_match()
            .expect("the certificate is over the key that stayed away");
    }

    struct Only(u64);

    #[async_trait]
    impl crate::still_good::Members for Only {
        async fn has(&self, member: u64) -> bool {
            member == self.0
        }
    }

    #[tokio::test]
    async fn a_certificate_is_good_for_as_long_as_its_machine_is_a_member() {
        let home = tempfile::tempdir().unwrap();
        let ca = load_or_generate_ca(home.path()).unwrap().held_by(7);
        let lease = Lease::standing(1);
        let (client, _) = admin_material(&ca, &lease).await.unwrap();
        let der = rustls_pemfile::certs(&mut client.cert_pem.as_bytes())
            .next()
            .unwrap()
            .unwrap();
        let cert = crate::pki::parse_client_cert(&der).unwrap().unwrap();
        assert_eq!(cert.member, Some(7));
        let creds = crate::RequestCreds {
            client_cert: Some(cert),
            bearer: None,
        };
        let chain = |member| {
            crate::ChainAuthenticator::bootstrap(None)
                .with_members(std::sync::Arc::new(Only(member)))
        };
        let user = chain(7).admit(&creds).await.unwrap();
        assert_eq!(user.username, "engenho-admin");
        let refused = chain(8).admit(&creds).await.unwrap_err();
        assert_eq!(refused, crate::AuthnError::MachineLeft(7));
    }

    #[tokio::test]
    async fn a_key_of_another_length_is_not_signed() {
        let home = tempfile::tempdir().unwrap();
        let ca = load_or_generate_ca(home.path()).unwrap();
        let ask = LeafAsk {
            role: LeafRole::Admin,
            public_key: vec![0; 31],
            lease: Lease::standing(1),
            member: None,
        };
        assert!(ca.sign(&ask).await.is_err());
    }
}

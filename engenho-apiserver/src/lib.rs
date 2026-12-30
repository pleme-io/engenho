//! # engenho-apiserver
//!
//! The HTTP K8s API surface — operators (kubectl, controllers,
//! clients) send REST requests; this server translates them into
//! typed [`engenho_store::ResourceCommand`] proposals through the
//! distributed [`StoreMesh`].
//!
//! ## Layered above
//!
//!   * Layer A (chitchat gossip)            → engenho-revoada
//!   * Layer B (openraft consensus)         → engenho-store
//!   * Layer C (policy)                     → engenho-revoada
//!   * Layer D (BLAKE3+ed25519 chain)       → engenho-revoada/store
//!   * **Layer R7 (HTTP K8s API)**          → this crate
//!
//! ## Architecture
//!
//! Single struct [`ApiServer`] wrapping `Arc<StoreMesh>`. Axum
//! router with kubectl-shaped routes; every handler decomposes
//! into [`engenho_store::ResourceCommand::{Put,Patch,Delete}`] or
//! a local catalog [`StoreMesh::get`]/`list`.
//!
//! ## Traited abstraction
//!
//! [`ResourceHandler`] trait — per-kind CRUD. The default impl
//! [`StoreBackedHandler`] works for any kind (opaque JSON store).
//! Future R7.5+ may add typed handlers per K8s kind using
//! engenho-types for schema validation.

#![warn(clippy::pedantic)]
#![allow(clippy::module_name_repetitions)]

pub mod accept;
pub mod aggregated;
mod answer_age;
pub mod audit;
pub mod authn;
pub mod authority;
pub mod authz;
pub mod coords;
pub mod defaulting;
pub mod discovery;
pub mod error;
pub mod eviction;
pub mod fairness;
pub mod field_validation;
pub mod handler;
pub mod health;
pub mod impersonation;
pub mod list_floor;
pub mod metrics;
pub mod object_body;
pub mod openapi;
pub mod openapi_v2;
pub mod openapi_v3;
pub mod openid;
pub mod outbound_client;
pub mod params;
pub mod pki;
pub mod pki_files;
pub mod pki_inventory;
pub mod pki_rotation;
pub mod pod_logs;
pub mod pod_stream;
pub mod printer;
pub mod proto_transcode;
pub mod proxied;
pub mod removal;
pub mod resource_metrics;
pub mod router;
pub mod sa_token;
pub mod scale;
pub mod schema_validation;
pub mod server;
pub mod still_good;
pub mod table;
pub mod token_holders;
pub mod typed_decode;
pub mod validation;
pub mod watch_end;
pub(crate) mod watch_shape;
pub mod watch_start;
pub mod webhook_admission;
mod yaml;

pub use aggregated::Aggregator;
pub use answer_age::{NewestReads, SAID_AFTER};
pub use authn::{
    AnonymousAuthenticator, Authenticator, AuthnError, BootstrapAdminTokenAuthenticator,
    ChainAuthenticator, RequestCreds, ServiceAccountTokenAuthenticator, X509Authenticator,
};
pub use authority::{Authority, LeafAsk, LeafRole, SignedLeaf};
pub use authz::{
    AllowAllAuthorizer, Attributes, Authorizer, Decision, EffectiveRules, RbacAuthorizer,
    RbacStoreEnv, into_dyn_authorizer, store_env::StoreRbacEnv,
};
pub use coords::{
    RequestInfo, RequestInfoError, RequestTarget, ResourceCoords, parse_resource_path,
    resource_verb,
};
pub use discovery::{
    APIGroup, APIGroupList, APIResource, APIResourceList, APIVersions, GroupVersionForDiscovery,
    ServerAddressByClientCIDR,
};
pub use error::{ApiError, ErrorKind, forbidden_message, status_object};
pub use handler::{
    Door, ResourceHandler, RouterHandlerSink, StoreBackedHandler, handlers_from_catalog,
    handlers_from_catalog_with_admission,
};
pub use health::{ChildLiveness, DrainState, LivenessSource, VersionInfo};
pub use impersonation::Impersonation;
pub use metrics::{
    LastTick, MetricsSnapshot, MetricsSource, ObjectCount, ProofSeen, ReconcileCount,
    ReconcileResult, TieSeen,
};
pub use object_body::{FieldPath, JsonKind, MetaShapeError, ObjectBody};
pub use openapi::ApiDoc;
pub use params::{
    InitialEvents, InvalidListOptions, ListWatchParams, OptionViolation, ResumePoint, Selectors,
    TooLargeResourceVersion, ViolationKind, body_precondition, bookmark_line, gvk_ns_matches,
    status_410_line, to_k8s_watch_line,
};
pub use pki::{
    ClientMaterial, ClusterCa, FRONT_PROXY_NAME, FrontProxy, LeafSeed, PkiError, SanEntry,
    SanParseError, ServerSanInputs, TlsMaterial, VerifiedClientCert, client_verifier,
    client_verifier_of, issue_admin_client_material, issue_admin_client_material_leased,
    issue_server_material, issue_server_material_leased, load_or_generate_ca, load_shared_ca,
    parse_client_cert,
};
pub use pki_files::PkiFile;
pub use pod_logs::{LogChunk, LogQuery, PodLogReader, read_log_over};
pub use pod_stream::{
    PodStreamKind, PodStreamProxy, PodStreamTarget, PodStreamUpstream, dial_kubelet,
    dial_kubelet_over, dial_kubelet_with, kubelet_authority_of_node,
};
pub use router::{BatchProtobuf, RouterState, build};
pub use scale::{
    Scale, ScaleMeta, ScaleSpec, ScaleStatus, UnprojectableScale, label_selector_to_string,
    project_scale,
};
pub use server::{ApiServer, ServerError};
pub use watch_end::{
    AfterGone, Compacted, NO_PROGRESS_RETRY_AFTER_SECONDS, NoProgress, Progressed, Resume,
    WatchEnd, WatchProgress,
};
pub use watch_start::{WatchRefusal, WatchStart};
pub use webhook_admission::{
    StoreWebhookConfigSource, catalog_pluralizer, installed_webhooks, policies_in_force,
};

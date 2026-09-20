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
pub mod audit;
pub mod authn;
pub mod authz;
pub mod coords;
pub mod counters;
pub mod defaulting;
pub mod discovery;
pub mod error;
pub mod field_validation;
pub mod handler;
pub mod health;
pub mod list_floor;
pub mod metrics;
pub mod object_body;
pub mod openapi;
pub mod params;
pub mod pki;
pub mod pod_logs;
pub mod proto_transcode;
pub mod router;
pub mod sa_token;
pub mod scale;
pub mod schema_validation;
pub mod server;
pub mod table;
pub mod typed_decode;
pub mod validation;
pub mod watch_end;
pub mod watch_start;
pub mod webhook_admission;

pub use authn::{
    AnonymousAuthenticator, Authenticator, AuthnError, BootstrapAdminTokenAuthenticator,
    ChainAuthenticator, RequestCreds, ServiceAccountTokenAuthenticator, X509Authenticator,
};
pub use authz::{
    AllowAllAuthorizer, Attributes, Authorizer, Decision, EffectiveRules, RbacAuthorizer,
    RbacStoreEnv, into_dyn_authorizer, store_env::StoreRbacEnv,
};
pub use coords::{
    RequestInfo, RequestInfoError, RequestTarget, ResourceCoords, parse_resource_path,
    resource_verb,
};
pub use counters::{ApiCounters, Direction, Negotiated, WatchEndLabel};
pub use discovery::{
    APIGroup, APIGroupList, APIResource, APIResourceList, APIVersions, GroupVersionForDiscovery,
    ServerAddressByClientCIDR,
};
pub use error::{ApiError, ErrorKind, MethodNotSupported, forbidden_message, status_object};
pub use handler::{
    ALL_VERBS, ResourceHandler, RouterHandlerSink, StoreBackedHandler, Verb, handlers_from_catalog,
    handlers_from_catalog_with_admission, verb_from_rbac,
};
pub use health::{ChildLiveness, DrainState, LivenessSource, VersionInfo};
pub use metrics::{
    LastTick, MetricsSnapshot, MetricsSource, ObjectCount, ProposeRateSample, ProposeVerdict,
    ReconcileCount, ReconcileResult,
};
pub use object_body::{FieldPath, JsonKind, MetaShapeError, ObjectBody};
pub use openapi::ApiDoc;
pub use params::{
    InitialEvents, InvalidListOptions, ListWatchParams, OptionViolation, ResumePoint, Selectors,
    TooLargeResourceVersion, ViolationKind, body_precondition, bookmark_line, gvk_ns_matches,
    status_410_line, to_k8s_watch_line,
};
pub use pki::{
    ClientMaterial, ClusterCa, PkiError, SanEntry, SanParseError, ServerSanInputs, TlsMaterial,
    VerifiedClientCert, client_verifier, issue_admin_client_material, issue_server_material,
    load_or_generate_ca, parse_client_cert,
};
pub use pod_logs::{LogQuery, PodLogReader};
pub use router::{RouterState, build};
pub use scale::{
    Scale, ScaleMeta, ScaleSpec, ScaleStatus, UnprojectableScale, label_selector_to_string,
    project_scale,
};
pub use server::{ApiServer, SHUTDOWN_GRACE, SHUTDOWN_JOIN_BOUND, ServerError, StopSignal};
pub use watch_end::{
    AfterGone, Compacted, NO_PROGRESS_RETRY_AFTER_SECONDS, NoProgress, Progressed, Resume,
    WatchEnd, WatchProgress,
};
pub use watch_start::{WatchRefusal, WatchStart};
pub use webhook_admission::{
    ReqwestWebhookCaller, StoreWebhookConfigSource, catalog_pluralizer, mutating_webhook_plugin,
};

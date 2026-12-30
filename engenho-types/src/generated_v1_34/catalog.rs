//! GENERATED — DO NOT EDIT by hand. Source: engenho-kube-codegen.
//!
//! Runtime-iterable resource catalog — one [`ResourceDescriptor`] per
//! generated kind. The apiserver folds [`RESOURCE_CATALOG`] to build
//! handlers, register routes, and serve discovery; the curated plural
//! (`KindEntry.resource`) flows verbatim into every consumer so there is
//! ONE source of truth for pluralization (no `+s` derivation).
//!
//! Regenerate via `cargo run -p engenho-kube-codegen -- \
//!     --schema engenho-types/vendor/openapi/v1.34.0 \
//!     --output engenho-types/src/generated_v1_34`.
//!
//! Edit src/catalog.rs to add or remove kinds.
use crate::kind::{GroupVersionKind, GroupVersionResource, Scope};
/// A K8s subresource a kind serves under `<plural>/<name>/<sub>`.
///
/// Typed — NOT a string — so a bad combination is unrepresentable: the
/// discovery emitter, the router dispatch, and the store-scoping handler all
/// `match` on this enum, and the compiler refuses any value outside the
/// closed set. `Status` is the `/status` subresource (controller-written
/// status, isolated from spec on write); `Scale` is the autoscaling/v1
/// `/scale` subresource (the projected replica view).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Subresource {
    /// `/status` — get/patch/update the `.status` only (spec untouched).
    Status,
    /// `/scale` — get/patch/update the autoscaling/v1 Scale projection
    /// (`spec.replicas` only).
    Scale,
    /// `/log` — GET a Pod container's stdout/stderr (`kubectl logs`). Read-only
    /// (GET only). Pod-only; the router dispatches it to the kubelet
    /// (single-node: in-process) which reads `backend.logs`.
    Log,
    /// `/token` — POST a `TokenRequest`, receive a signed ServiceAccount JWT
    /// (`kubectl create token`, and every in-cluster client's identity).
    ///
    /// The ONLY create-shaped subresource: status/scale/log are read or
    /// update shapes, so the router's blanket "POST on a subresource is not
    /// a CREATE" rule has exactly this exception. It is also the only one
    /// whose response body is not the stored object — nothing is persisted,
    /// the minted token is returned in `.status.token` and never stored.
    Token,
    /// `/exec` — WebSocket stream relayed to the node kubelet.
    Exec,
    /// `/attach` — WebSocket stream relayed to the node kubelet.
    Attach,
    /// `/portforward` — WebSocket stream relayed to the node kubelet.
    PortForward,
    /// `/eviction` — POST a policy/v1 `Eviction`: delete the pod unless a
    /// PodDisruptionBudget forbids it (429). Create-only, Pod-only.
    Eviction,
    /// `/proxy` — any method, sent on to the pod or the Service.
    Proxy,
    /// `/approval` — PUT/PATCH the conditions of a
    /// `CertificateSigningRequest`'s status and nothing else.
    Approval,
    /// `/finalize` — PUT a Namespace's `spec.finalizers` and nothing else.
    Finalize,
    /// `/ephemeralcontainers` — GET/PUT/PATCH a pod's
    /// `spec.ephemeralContainers` and nothing else.
    EphemeralContainers,
}
/// One runtime row describing a routable/discoverable Kubernetes kind.
///
/// `plural` is the curated URL segment (`KindEntry.resource`) — irregular
/// plurals (e.g. `Endpoints` → `endpoints`) are correct by construction.
/// `api_version` is `"v1"` for the core group, `"<group>/<version>"`
/// otherwise — precomputed so consumers never re-derive it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ResourceDescriptor {
    /// API group (`""` for core/v1).
    pub group: &'static str,
    /// API version (`"v1"`, …).
    pub version: &'static str,
    /// Kind (`"Pod"`, `"Deployment"`, …).
    pub kind: &'static str,
    /// Plural URL segment (`"pods"`, `"endpoints"`, …) — curated, never `+s`.
    pub plural: &'static str,
    /// `true` ⇒ namespaced; `false` ⇒ cluster-scoped.
    pub namespaced: bool,
    /// `"v1"` for core, `"<group>/<version>"` otherwise.
    pub api_version: &'static str,
    /// kubectl short-name aliases (e.g. `["deploy"]`). Empty for kinds
    /// with no upstream short name. Pure registration metadata (NOT in the
    /// OpenAPI schema) — flows into discovery `shortNames`.
    pub short_names: &'static [&'static str],
    /// Singular resource name (lowercase kind) — served as discovery
    /// `singularName`.
    pub singular: &'static str,
    /// kubectl resource categories (e.g. `["all"]`). Empty for kinds in
    /// no category. Flows into discovery `categories`.
    pub categories: &'static [&'static str],
    /// `true` ⇒ this kind has NO vendored OpenAPI v3 schema document and NO
    /// typed struct — it is served as opaque JSON via the generic
    /// `StoreBackedHandler` (e.g.
    /// `apiextensions.k8s.io/v1.CustomResourceDefinition`, stored as plain
    /// JSON). Such kinds are routable + discoverable but absent from the
    /// `/openapi/v3` served set, so the ★★ CATALOG-REFLECTION invariant
    /// (`SERVED (group,version) == non-opaque RESOURCE_CATALOG (group,version)`)
    /// excludes them. `kubectl apply` of an opaque kind needs
    /// `--validate=false` (no schema to validate against); `kubectl explain`
    /// is unavailable. Non-opaque kinds are `false`.
    pub opaque: bool,
    /// The subresources this kind serves under `<plural>/<name>/<sub>`
    /// (`/status`, `/scale`). Typed slice — the SINGLE source the router
    /// dispatch, the store-scoping handler, and discovery all read; no kind
    /// is ever special-cased by name. `&[]` for kinds with no subresource.
    pub subresources: &'static [Subresource],
}
impl ResourceDescriptor {
    /// `true` iff this kind serves the `/status` subresource.
    #[must_use]
    pub fn has_status(&self) -> bool {
        self.subresources.contains(&Subresource::Status)
    }
    /// `true` iff this kind serves the autoscaling/v1 `/scale` subresource.
    #[must_use]
    pub fn has_scale(&self) -> bool {
        self.subresources.contains(&Subresource::Scale)
    }
    /// `true` iff this kind serves the `/log` subresource (Pod only).
    #[must_use]
    pub fn has_log(&self) -> bool {
        self.subresources.contains(&Subresource::Log)
    }
    /// The Group/Version/Kind triple for this descriptor.
    #[must_use]
    pub const fn to_gvk(&self) -> GroupVersionKind {
        GroupVersionKind {
            group: self.group,
            version: self.version,
            kind: self.kind,
        }
    }
    /// The Group/Version/Resource triple for this descriptor.
    #[must_use]
    pub const fn to_gvr(&self) -> GroupVersionResource {
        GroupVersionResource {
            group: self.group,
            version: self.version,
            resource: self.plural,
        }
    }
    /// The runtime [`Scope`] for this descriptor.
    #[must_use]
    pub const fn scope(&self) -> Scope {
        if self.namespaced {
            Scope::Namespaced
        } else {
            Scope::Cluster
        }
    }
}
/// Every routable/discoverable kind, in `KIND_CATALOG` order.
pub const RESOURCE_CATALOG: &[ResourceDescriptor] = &[
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "Pod",
        plural: "pods",
        namespaced: true,
        api_version: "v1",
        short_names: &["po"],
        singular: "pod",
        categories: &["all"],
        opaque: false,
        subresources: &[
            Subresource::Status,
            Subresource::Log,
            Subresource::Exec,
            Subresource::Attach,
            Subresource::PortForward,
            Subresource::Eviction,
            Subresource::Proxy,
            Subresource::EphemeralContainers,
        ],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "Service",
        plural: "services",
        namespaced: true,
        api_version: "v1",
        short_names: &["svc"],
        singular: "service",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status, Subresource::Proxy],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "ConfigMap",
        plural: "configmaps",
        namespaced: true,
        api_version: "v1",
        short_names: &["cm"],
        singular: "configmap",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "Secret",
        plural: "secrets",
        namespaced: true,
        api_version: "v1",
        short_names: &[],
        singular: "secret",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "Namespace",
        plural: "namespaces",
        namespaced: false,
        api_version: "v1",
        short_names: &["ns"],
        singular: "namespace",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status, Subresource::Finalize],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "ServiceAccount",
        plural: "serviceaccounts",
        namespaced: true,
        api_version: "v1",
        short_names: &["sa"],
        singular: "serviceaccount",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Token],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "Node",
        plural: "nodes",
        namespaced: false,
        api_version: "v1",
        short_names: &["no"],
        singular: "node",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "PersistentVolume",
        plural: "persistentvolumes",
        namespaced: false,
        api_version: "v1",
        short_names: &["pv"],
        singular: "persistentvolume",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "PersistentVolumeClaim",
        plural: "persistentvolumeclaims",
        namespaced: true,
        api_version: "v1",
        short_names: &["pvc"],
        singular: "persistentvolumeclaim",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "Endpoints",
        plural: "endpoints",
        namespaced: true,
        api_version: "v1",
        short_names: &["ep"],
        singular: "endpoints",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "discovery.k8s.io",
        version: "v1",
        kind: "EndpointSlice",
        plural: "endpointslices",
        namespaced: true,
        api_version: "discovery.k8s.io/v1",
        short_names: &[],
        singular: "endpointslice",
        categories: &[],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "apps",
        version: "v1",
        kind: "Deployment",
        plural: "deployments",
        namespaced: true,
        api_version: "apps/v1",
        short_names: &["deploy"],
        singular: "deployment",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status, Subresource::Scale],
    },
    ResourceDescriptor {
        group: "apps",
        version: "v1",
        kind: "ReplicaSet",
        plural: "replicasets",
        namespaced: true,
        api_version: "apps/v1",
        short_names: &["rs"],
        singular: "replicaset",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status, Subresource::Scale],
    },
    ResourceDescriptor {
        group: "apps",
        version: "v1",
        kind: "StatefulSet",
        plural: "statefulsets",
        namespaced: true,
        api_version: "apps/v1",
        short_names: &["sts"],
        singular: "statefulset",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status, Subresource::Scale],
    },
    ResourceDescriptor {
        group: "apps",
        version: "v1",
        kind: "DaemonSet",
        plural: "daemonsets",
        namespaced: true,
        api_version: "apps/v1",
        short_names: &["ds"],
        singular: "daemonset",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "rbac.authorization.k8s.io",
        version: "v1",
        kind: "Role",
        plural: "roles",
        namespaced: true,
        api_version: "rbac.authorization.k8s.io/v1",
        short_names: &[],
        singular: "role",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "rbac.authorization.k8s.io",
        version: "v1",
        kind: "ClusterRole",
        plural: "clusterroles",
        namespaced: false,
        api_version: "rbac.authorization.k8s.io/v1",
        short_names: &[],
        singular: "clusterrole",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "rbac.authorization.k8s.io",
        version: "v1",
        kind: "RoleBinding",
        plural: "rolebindings",
        namespaced: true,
        api_version: "rbac.authorization.k8s.io/v1",
        short_names: &[],
        singular: "rolebinding",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "rbac.authorization.k8s.io",
        version: "v1",
        kind: "ClusterRoleBinding",
        plural: "clusterrolebindings",
        namespaced: false,
        api_version: "rbac.authorization.k8s.io/v1",
        short_names: &[],
        singular: "clusterrolebinding",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "apiextensions.k8s.io",
        version: "v1",
        kind: "CustomResourceDefinition",
        plural: "customresourcedefinitions",
        namespaced: false,
        api_version: "apiextensions.k8s.io/v1",
        short_names: &["crd", "crds"],
        singular: "customresourcedefinition",
        categories: &["api-extensions"],
        opaque: true,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "admissionregistration.k8s.io",
        version: "v1",
        kind: "MutatingWebhookConfiguration",
        plural: "mutatingwebhookconfigurations",
        namespaced: false,
        api_version: "admissionregistration.k8s.io/v1",
        short_names: &[],
        singular: "mutatingwebhookconfiguration",
        categories: &["api-extensions"],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "admissionregistration.k8s.io",
        version: "v1",
        kind: "ValidatingWebhookConfiguration",
        plural: "validatingwebhookconfigurations",
        namespaced: false,
        api_version: "admissionregistration.k8s.io/v1",
        short_names: &[],
        singular: "validatingwebhookconfiguration",
        categories: &["api-extensions"],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "admissionregistration.k8s.io",
        version: "v1",
        kind: "ValidatingAdmissionPolicy",
        plural: "validatingadmissionpolicies",
        namespaced: false,
        api_version: "admissionregistration.k8s.io/v1",
        short_names: &[],
        singular: "validatingadmissionpolicy",
        categories: &["api-extensions"],
        opaque: true,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "admissionregistration.k8s.io",
        version: "v1",
        kind: "ValidatingAdmissionPolicyBinding",
        plural: "validatingadmissionpolicybindings",
        namespaced: false,
        api_version: "admissionregistration.k8s.io/v1",
        short_names: &[],
        singular: "validatingadmissionpolicybinding",
        categories: &["api-extensions"],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "admissionregistration.k8s.io",
        version: "v1beta1",
        kind: "MutatingAdmissionPolicy",
        plural: "mutatingadmissionpolicies",
        namespaced: false,
        api_version: "admissionregistration.k8s.io/v1beta1",
        short_names: &[],
        singular: "mutatingadmissionpolicy",
        categories: &["api-extensions"],
        opaque: true,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "admissionregistration.k8s.io",
        version: "v1beta1",
        kind: "MutatingAdmissionPolicyBinding",
        plural: "mutatingadmissionpolicybindings",
        namespaced: false,
        api_version: "admissionregistration.k8s.io/v1beta1",
        short_names: &[],
        singular: "mutatingadmissionpolicybinding",
        categories: &["api-extensions"],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "ReplicationController",
        plural: "replicationcontrollers",
        namespaced: true,
        api_version: "v1",
        short_names: &["rc"],
        singular: "replicationcontroller",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status, Subresource::Scale],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "PodTemplate",
        plural: "podtemplates",
        namespaced: true,
        api_version: "v1",
        short_names: &[],
        singular: "podtemplate",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "LimitRange",
        plural: "limitranges",
        namespaced: true,
        api_version: "v1",
        short_names: &["limits"],
        singular: "limitrange",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "ResourceQuota",
        plural: "resourcequotas",
        namespaced: true,
        api_version: "v1",
        short_names: &["quota"],
        singular: "resourcequota",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "",
        version: "v1",
        kind: "Event",
        plural: "events",
        namespaced: true,
        api_version: "v1",
        short_names: &["ev"],
        singular: "event",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "batch",
        version: "v1",
        kind: "Job",
        plural: "jobs",
        namespaced: true,
        api_version: "batch/v1",
        short_names: &[],
        singular: "job",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "batch",
        version: "v1",
        kind: "CronJob",
        plural: "cronjobs",
        namespaced: true,
        api_version: "batch/v1",
        short_names: &["cj"],
        singular: "cronjob",
        categories: &["all"],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "apps",
        version: "v1",
        kind: "ControllerRevision",
        plural: "controllerrevisions",
        namespaced: true,
        api_version: "apps/v1",
        short_names: &[],
        singular: "controllerrevision",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "autoscaling",
        version: "v2",
        kind: "HorizontalPodAutoscaler",
        plural: "horizontalpodautoscalers",
        namespaced: true,
        api_version: "autoscaling/v2",
        short_names: &["hpa"],
        singular: "horizontalpodautoscaler",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "policy",
        version: "v1",
        kind: "PodDisruptionBudget",
        plural: "poddisruptionbudgets",
        namespaced: true,
        api_version: "policy/v1",
        short_names: &["pdb"],
        singular: "poddisruptionbudget",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "networking.k8s.io",
        version: "v1",
        kind: "Ingress",
        plural: "ingresses",
        namespaced: true,
        api_version: "networking.k8s.io/v1",
        short_names: &["ing"],
        singular: "ingress",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "networking.k8s.io",
        version: "v1",
        kind: "IngressClass",
        plural: "ingressclasses",
        namespaced: false,
        api_version: "networking.k8s.io/v1",
        short_names: &[],
        singular: "ingressclass",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "networking.k8s.io",
        version: "v1",
        kind: "NetworkPolicy",
        plural: "networkpolicies",
        namespaced: true,
        api_version: "networking.k8s.io/v1",
        short_names: &["netpol"],
        singular: "networkpolicy",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "networking.k8s.io",
        version: "v1",
        kind: "IPAddress",
        plural: "ipaddresses",
        namespaced: false,
        api_version: "networking.k8s.io/v1",
        short_names: &["ip"],
        singular: "ipaddress",
        categories: &[],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "networking.k8s.io",
        version: "v1",
        kind: "ServiceCIDR",
        plural: "servicecidrs",
        namespaced: false,
        api_version: "networking.k8s.io/v1",
        short_names: &[],
        singular: "servicecidr",
        categories: &[],
        opaque: true,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "storage.k8s.io",
        version: "v1",
        kind: "StorageClass",
        plural: "storageclasses",
        namespaced: false,
        api_version: "storage.k8s.io/v1",
        short_names: &["sc"],
        singular: "storageclass",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "storage.k8s.io",
        version: "v1",
        kind: "CSINode",
        plural: "csinodes",
        namespaced: false,
        api_version: "storage.k8s.io/v1",
        short_names: &[],
        singular: "csinode",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "storage.k8s.io",
        version: "v1",
        kind: "CSIDriver",
        plural: "csidrivers",
        namespaced: false,
        api_version: "storage.k8s.io/v1",
        short_names: &[],
        singular: "csidriver",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "storage.k8s.io",
        version: "v1",
        kind: "VolumeAttachment",
        plural: "volumeattachments",
        namespaced: false,
        api_version: "storage.k8s.io/v1",
        short_names: &[],
        singular: "volumeattachment",
        categories: &[],
        opaque: false,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "storage.k8s.io",
        version: "v1",
        kind: "CSIStorageCapacity",
        plural: "csistoragecapacities",
        namespaced: true,
        api_version: "storage.k8s.io/v1",
        short_names: &[],
        singular: "csistoragecapacity",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "node.k8s.io",
        version: "v1",
        kind: "RuntimeClass",
        plural: "runtimeclasses",
        namespaced: false,
        api_version: "node.k8s.io/v1",
        short_names: &[],
        singular: "runtimeclass",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "scheduling.k8s.io",
        version: "v1",
        kind: "PriorityClass",
        plural: "priorityclasses",
        namespaced: false,
        api_version: "scheduling.k8s.io/v1",
        short_names: &["pc"],
        singular: "priorityclass",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "coordination.k8s.io",
        version: "v1",
        kind: "Lease",
        plural: "leases",
        namespaced: true,
        api_version: "coordination.k8s.io/v1",
        short_names: &[],
        singular: "lease",
        categories: &[],
        opaque: false,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "authentication.k8s.io",
        version: "v1",
        kind: "TokenReview",
        plural: "tokenreviews",
        namespaced: false,
        api_version: "authentication.k8s.io/v1",
        short_names: &[],
        singular: "tokenreview",
        categories: &[],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "authorization.k8s.io",
        version: "v1",
        kind: "SubjectAccessReview",
        plural: "subjectaccessreviews",
        namespaced: false,
        api_version: "authorization.k8s.io/v1",
        short_names: &[],
        singular: "subjectaccessreview",
        categories: &[],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "authorization.k8s.io",
        version: "v1",
        kind: "SelfSubjectAccessReview",
        plural: "selfsubjectaccessreviews",
        namespaced: false,
        api_version: "authorization.k8s.io/v1",
        short_names: &[],
        singular: "selfsubjectaccessreview",
        categories: &[],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "authorization.k8s.io",
        version: "v1",
        kind: "SelfSubjectRulesReview",
        plural: "selfsubjectrulesreviews",
        namespaced: false,
        api_version: "authorization.k8s.io/v1",
        short_names: &[],
        singular: "selfsubjectrulesreview",
        categories: &[],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "authorization.k8s.io",
        version: "v1",
        kind: "LocalSubjectAccessReview",
        plural: "localsubjectaccessreviews",
        namespaced: true,
        api_version: "authorization.k8s.io/v1",
        short_names: &[],
        singular: "localsubjectaccessreview",
        categories: &[],
        opaque: true,
        subresources: &[],
    },
    ResourceDescriptor {
        group: "certificates.k8s.io",
        version: "v1",
        kind: "CertificateSigningRequest",
        plural: "certificatesigningrequests",
        namespaced: false,
        api_version: "certificates.k8s.io/v1",
        short_names: &["csr"],
        singular: "certificatesigningrequest",
        categories: &[],
        opaque: true,
        subresources: &[Subresource::Status, Subresource::Approval],
    },
    ResourceDescriptor {
        group: "apiregistration.k8s.io",
        version: "v1",
        kind: "APIService",
        plural: "apiservices",
        namespaced: false,
        api_version: "apiregistration.k8s.io/v1",
        short_names: &[],
        singular: "apiservice",
        categories: &[],
        opaque: true,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "flowcontrol.apiserver.k8s.io",
        version: "v1",
        kind: "FlowSchema",
        plural: "flowschemas",
        namespaced: false,
        api_version: "flowcontrol.apiserver.k8s.io/v1",
        short_names: &[],
        singular: "flowschema",
        categories: &[],
        opaque: true,
        subresources: &[Subresource::Status],
    },
    ResourceDescriptor {
        group: "flowcontrol.apiserver.k8s.io",
        version: "v1",
        kind: "PriorityLevelConfiguration",
        plural: "prioritylevelconfigurations",
        namespaced: false,
        api_version: "flowcontrol.apiserver.k8s.io/v1",
        short_names: &[],
        singular: "prioritylevelconfiguration",
        categories: &[],
        opaque: true,
        subresources: &[Subresource::Status],
    },
];

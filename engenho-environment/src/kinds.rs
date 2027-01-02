//! The kinds a maker has hands for, each carried as the JSON it is.
//!
//! An object is handed on whole: a field this crate does not know, such as an
//! owner, is neither read nor lost.

use std::borrow::Cow;
use std::marker::PhantomData;

use engenho_types::client::{DeleteOptions, DeletePreconditions, KubeClient, ListOptions};
use engenho_types::error::KubeError;
use engenho_types::kind::{GroupVersionKind, GroupVersionResource, KubeResource, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{MARK, roads};

/// Where a kind is served.
pub trait Known: Clone + Send + Sync + 'static {
    /// Its group, version and kind.
    const GVK: GroupVersionKind;
    /// Its group, version and plural.
    const GVR: GroupVersionResource;
    /// Whether it is in a namespace.
    const SCOPE: Scope;
}

/// One object of a kind.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(transparent, bound = "")]
pub struct Thing<K> {
    value: Value,
    #[serde(skip)]
    kind: PhantomData<K>,
}

impl<K> Thing<K> {
    /// The object as the API holds it.
    #[must_use]
    pub const fn value(&self) -> &Value {
        &self.value
    }

    /// The text at a JSON pointer, or none of it.
    #[must_use]
    pub fn text(&self, at: &str) -> &str {
        self.value
            .pointer(at)
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    fn some(&self, at: &str) -> Option<&str> {
        Some(self.text(at)).filter(|text| !text.is_empty())
    }
}

impl<K> From<Value> for Thing<K> {
    fn from(value: Value) -> Self {
        Self {
            value,
            kind: PhantomData,
        }
    }
}

impl<K: Known> KubeResource for Thing<K> {
    const GVK: GroupVersionKind = K::GVK;
    const GVR: GroupVersionResource = K::GVR;
    const SCOPE: Scope = K::SCOPE;

    fn name(&self) -> Cow<'_, str> {
        self.text("/metadata/name").into()
    }

    fn namespace(&self) -> Option<Cow<'_, str>> {
        self.some("/metadata/namespace").map(Cow::from)
    }

    fn resource_version(&self) -> Option<Cow<'_, str>> {
        self.some("/metadata/resourceVersion").map(Cow::from)
    }
}

/// The annotation in which a network policy says whether anything holds it.
const HELD: &str = "engenho.io/network-policy-enforcement";

/// The annotation in which a namespace says that it has no road out.
const AIRGAP: &str = "engenho.io/airgap";

/// One thing that carries the mark of an environment.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Found {
    /// Its kind.
    pub kind: String,
    /// Where it is, unless it is in no namespace.
    pub namespace: Option<String>,
    /// What it is called there.
    pub name: String,
    /// Whether it says it is ready.
    pub ready: bool,
    /// Whether it says that a kernel holds it, as a network policy does.
    pub held: bool,
    /// Whether it was asked to go.
    pub going: bool,
    /// What its first program ended with, when it has ended.
    pub exit: Option<i64>,
    /// The sides whose road that program found open.
    pub open: Vec<&'static str>,
    /// Whether that program said that nothing inside answered it.
    pub silent: bool,
    /// The roads that program was told to try.
    pub roads: Vec<String>,
    /// The machine it runs on.
    pub host: Option<String>,
    /// The address it has of its own.
    pub address: Option<String>,
    /// When its first program ended, in seconds.
    pub ended: Option<u64>,
    /// What closes the environment, as it is there: the rules of a network
    /// policy, or what a namespace says of its airgap.
    pub closes: Value,
    /// Which one it is, among all that ever had its name.
    #[serde(skip)]
    pub uid: String,
}

impl<K: Known> From<&Thing<K>> for Found {
    fn from(thing: &Thing<K>) -> Self {
        let ready =
            |condition: &Value| condition["type"] == "Ready" && condition["status"] == "True";
        let exit = thing
            .value
            .pointer("/status/containerStatuses/0/state/terminated/exitCode")
            .and_then(Value::as_i64);
        Self {
            exit,
            open: exit.map(roads::open_by).unwrap_or_default(),
            silent: exit == Some(roads::SILENT.into()),
            roads: roads_of(&thing.value["spec"]["containers"][0]["command"]),
            host: thing.some("/status/hostIP").map(str::to_owned),
            address: thing.some("/status/podIP").map(str::to_owned),
            ended: crate::at(thing.text("/status/containerStatuses/0/state/terminated/finishedAt")),
            closes: match K::GVK.kind {
                "NetworkPolicy" => thing.value["spec"].clone(),
                "Namespace" => thing.value["metadata"]["annotations"][AIRGAP].clone(),
                _ => Value::Null,
            },
            kind: K::GVK.kind.to_owned(),
            namespace: thing.some("/metadata/namespace").map(str::to_owned),
            name: thing.text("/metadata/name").to_owned(),
            ready: thing.value["status"]["conditions"]
                .as_array()
                .is_some_and(|all| all.iter().any(ready)),
            held: thing.value["metadata"]["annotations"][HELD] == "Installed",
            going: thing.some("/metadata/deletionTimestamp").is_some(),
            uid: thing.text("/metadata/uid").to_owned(),
        }
    }
}

/// What follows each `--road` of a command.
fn roads_of(command: &Value) -> Vec<String> {
    let words: Vec<&str> = command
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    words
        .windows(2)
        .filter(|pair| pair[0] == "--road")
        .map(|pair| pair[1].to_owned())
        .collect()
}

async fn look_for<K: Known, C: KubeClient>(
    client: &C,
    uid: &str,
    found: &mut Vec<Found>,
) -> Result<(), KubeError> {
    let marked = ListOptions {
        label_selector: [MARK, "=", uid].concat(),
        ..ListOptions::default()
    };
    let all = client.list::<Thing<K>>(None, &marked).await?;
    let ours = |thing: &&Thing<K>| thing.value["metadata"]["labels"][MARK] == uid;
    found.extend(all.items.iter().filter(ours).map(Found::from));
    Ok(())
}

async fn make_one<K: Known, C: KubeClient>(client: &C, object: &Value) -> Result<(), KubeError> {
    client
        .create(&Thing::<K>::from(object.clone()))
        .await
        .map(drop)
}

async fn remove_one<K: Known, C: KubeClient>(client: &C, thing: &Found) -> Result<(), KubeError> {
    let this_one = DeleteOptions {
        preconditions: Some(DeletePreconditions {
            uid: Some(thing.uid.clone()),
            ..DeletePreconditions::default()
        }),
        ..DeleteOptions::default()
    };
    match client
        .delete::<Thing<K>>(thing.namespace.as_deref(), &thing.name, &this_one)
        .await
    {
        Err(KubeError::NotFound(_)) => Ok(()),
        done => done,
    }
}

macro_rules! kind {
    ($(#[$doc:meta])* $name:ident $group:literal $resource:literal $scope:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug)]
        pub struct $name;

        impl Known for $name {
            const GVK: GroupVersionKind = GroupVersionKind {
                group: $group,
                version: "v1",
                kind: stringify!($name),
            };
            const GVR: GroupVersionResource = GroupVersionResource {
                group: $group,
                version: "v1",
                resource: $resource,
            };
            const SCOPE: Scope = Scope::$scope;
        }
    };
}

macro_rules! made {
    ($($name:ident $group:literal $resource:literal $scope:ident),+ $(,)?) => {
        $(kind!($name $group $resource $scope);)+

        /// Every kind a maker makes, which is every kind it looks for.
        pub const MADE: &[&str] = &[$(stringify!($name)),+];

        /// All that carries the mark `uid`, of every kind a maker makes.
        pub(crate) async fn look<C: KubeClient>(
            client: &C,
            uid: &str,
        ) -> Result<Vec<Found>, KubeError> {
            let mut found = Vec::new();
            $(look_for::<$name, C>(client, uid, &mut found).await?;)+
            Ok(found)
        }

        pub(crate) async fn make<C: KubeClient>(
            client: &C,
            object: &Value,
        ) -> Result<(), KubeError> {
            match object["kind"].as_str().unwrap_or_default() {
                $(stringify!($name) => make_one::<$name, C>(client, object).await,)+
                other => Err(no_hands(other)),
            }
        }

        pub(crate) async fn remove<C: KubeClient>(
            client: &C,
            thing: &Found,
        ) -> Result<(), KubeError> {
            match thing.kind.as_str() {
                $(stringify!($name) => remove_one::<$name, C>(client, thing).await,)+
                other => Err(no_hands(other)),
            }
        }
    };
}

fn no_hands(kind: &str) -> KubeError {
    KubeError::Encode(["this maker has no hands for the kind ", kind].concat())
}

kind!(
    /// One declaration of a whole environment.
    Environment "engenho.io" "environments" Cluster
);

made!(
    Namespace "" "namespaces" Cluster,
    NetworkPolicy "networking.k8s.io" "networkpolicies" Namespaced,
    ResourceQuota "" "resourcequotas" Namespaced,
    Service "" "services" Namespaced,
    Pod "" "pods" Namespaced,
);

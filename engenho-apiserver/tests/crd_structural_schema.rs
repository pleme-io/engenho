use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::schema_validation::Enforcement;
use engenho_apiserver::{ApiServer, ResourceHandler, StoreBackedHandler};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::{Value, json};

const CRD: &str = include_str!("fixtures/pangea-infrastructuretemplate-v1alpha1.json");
const LIVE: &str = include_str!("fixtures/pangea-template-live.json");

struct Served {
    _store: Arc<StoreMesh>,
    server: ApiServer,
    client: reqwest::Client,
    plural: String,
    group: String,
    version: String,
}

fn crd() -> Value {
    serde_json::from_str(CRD).expect("the CRD fixture parses")
}

fn live() -> Value {
    serde_json::from_str(LIVE).expect("the live object fixture parses")
}

fn text(v: &Value, key: &str) -> String {
    v[key].as_str().expect("a string field").to_string()
}

async fn serve(enforcement: Enforcement, cluster: &str) -> Served {
    let crd = crd();
    let store = Arc::new(
        StoreMesh::start(
            1,
            "in-process://1".into(),
            InProcessRouter::new(),
            default_config(cluster).unwrap(),
        )
        .await
        .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
        .propose(ResourceCommand::put(
            ResourceKey::cluster_scoped("", "v1", "Namespace", "default".to_string()),
            json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "default"}}),
            Reason::Operator,
        ))
        .await
        .unwrap();
    let handler: Arc<dyn ResourceHandler> = Arc::new(
        StoreBackedHandler::new(
            store.clone(),
            text(&crd, "group"),
            text(&crd, "version"),
            text(&crd, "kind"),
            text(&crd, "plural"),
            true,
        )
        .with_crd_schema(crd["openAPIV3Schema"].clone())
        .with_crd_schema_enforcement(enforcement)
        .with_namespace_lifecycle(),
    );
    let server = ApiServer::start("127.0.0.1:0".parse().unwrap(), vec![handler], None)
        .await
        .unwrap();
    Served {
        _store: store,
        server,
        client: reqwest::Client::new(),
        plural: text(&crd, "plural"),
        group: text(&crd, "group"),
        version: text(&crd, "version"),
    }
}

impl Served {
    fn collection(&self) -> String {
        format!(
            "http://{}/apis/{}/{}/namespaces/default/{}",
            self.server.local_addr(),
            self.group,
            self.version,
            self.plural
        )
    }

    async fn create(&self, body: &Value) -> (u16, Value) {
        let response = self
            .client
            .post(self.collection())
            .json(body)
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        (code, response.json().await.unwrap_or(Value::Null))
    }

    async fn apply(&self, body: &Value) -> (u16, Value) {
        let name = body["metadata"]["name"].as_str().unwrap();
        let url = format!(
            "{}/{name}?fieldManager=engenho-node-manifests&force=true",
            self.collection()
        );
        let response = self
            .client
            .patch(url)
            .header("Content-Type", "application/apply-patch+yaml")
            .body(serde_json::to_vec(body).unwrap())
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        (code, response.json().await.unwrap_or(Value::Null))
    }
}

fn residue() -> Value {
    let mut object = live();
    object["metadata"]["name"] = json!("estate-eks-access-residue");
    object["spec"]["variableRefs"]["cluster_endpoint"] = json!({"templateRef": {}});
    object
}

fn causes(status: &Value) -> Vec<(String, String)> {
    let mut found: Vec<(String, String)> = status["details"]["causes"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .map(|c| (text(c, "field"), text(c, "reason")))
        .collect();
    found.sort();
    found
}

#[tokio::test]
async fn a_template_reference_without_a_name_is_refused_as_upstream_refuses_it() {
    let served = serve(Enforcement::Structural, "crd-structural-refused").await;
    for (code, status) in [
        served.create(&residue()).await,
        served.apply(&residue()).await,
    ] {
        assert_eq!(code, 422, "{status}");
        assert_eq!(status["kind"], "Status");
        assert_eq!(status["status"], "Failure");
        assert_eq!(status["reason"], "Invalid");
        assert_eq!(status["code"], 422);
        assert_eq!(status["details"]["name"], "estate-eks-access-residue");
        assert_eq!(status["details"]["group"], "pangea.pleme.io");
        assert_eq!(status["details"]["kind"], "InfrastructureTemplate");
        assert_eq!(
            causes(&status),
            [
                ("<nil>".to_string(), "FieldValueInvalid".to_string()),
                (
                    "spec.variableRefs.cluster_endpoint.outputKey".to_string(),
                    "FieldValueRequired".to_string()
                ),
                (
                    "spec.variableRefs.cluster_endpoint.templateRef.name".to_string(),
                    "FieldValueRequired".to_string()
                ),
            ]
        );
        assert!(
            text(&status, "message").starts_with(
                "InfrastructureTemplate.pangea.pleme.io \"estate-eks-access-residue\" is invalid: ["
            ),
            "{status}"
        );
    }
}

#[tokio::test]
async fn the_live_template_is_admitted_unchanged() {
    let served = serve(Enforcement::Structural, "crd-structural-admitted").await;
    let (code, stored) = served.create(&live()).await;
    assert_eq!(code, 201, "{stored}");
    assert_eq!(stored["spec"], live()["spec"]);
}

#[tokio::test]
async fn the_earlier_check_and_the_off_switch_still_store_the_residue() {
    for (enforcement, cluster) in [
        (Enforcement::TypesOnly, "crd-structural-types-only"),
        (Enforcement::Off, "crd-structural-off"),
    ] {
        let served = serve(enforcement, cluster).await;
        let (code, stored) = served.create(&residue()).await;
        assert_eq!(code, 201, "{enforcement:?}: {stored}");
    }
}

#[tokio::test]
async fn an_unknown_field_is_pruned_before_it_is_stored() {
    let served = serve(Enforcement::Structural, "crd-structural-pruned").await;
    let mut object = live();
    object["metadata"]["name"] = json!("pruned");
    object["spec"]["notInTheSchema"] = json!(true);
    object["spec"]["variableRefs"]["cluster_name"]["templateRef"]["bogus"] = json!(1);
    let (code, stored) = served.create(&object).await;
    assert_eq!(code, 201, "{stored}");
    assert!(stored["spec"].get("notInTheSchema").is_none(), "{stored}");
    assert_eq!(
        stored["spec"]["variableRefs"]["cluster_name"]["templateRef"],
        json!({"name": "estate-eks-cluster"})
    );
}

#[tokio::test]
async fn an_apply_that_drops_a_reference_removes_the_whole_entry() {
    let served = serve(Enforcement::Structural, "crd-structural-ssa-drop").await;
    let full = live();
    let (code, stored) = served.apply(&full).await;
    assert!(code == 200 || code == 201, "{code}: {stored}");
    let mut narrowed = full.clone();
    narrowed["spec"]["variableRefs"]
        .as_object_mut()
        .unwrap()
        .remove("cluster_endpoint");
    let (code, stored) = served.apply(&narrowed).await;
    assert_eq!(code, 200, "{stored}");
    assert_eq!(
        stored["spec"]["variableRefs"],
        narrowed["spec"]["variableRefs"]
    );
}

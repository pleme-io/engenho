#![allow(dead_code)]

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use reqwest::{Method, StatusCode};
use serde_json::Value;

/// The API of one daemon, asked as its administrator.
pub struct Api {
    pub client: reqwest::Client,
    pub at: SocketAddr,
    pub token: String,
}

impl Api {
    pub fn of(at: SocketAddr, data_dir: &Path) -> Self {
        let token = engenho_apiserver::PkiFile::AdminToken.path(data_dir);
        Self {
            client: reqwest::Client::new(),
            at,
            token: std::fs::read_to_string(token).unwrap().trim().to_owned(),
        }
    }

    pub fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, ["http://", &self.at.to_string(), path].concat())
            .bearer_auth(&self.token)
    }

    pub async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> (StatusCode, Value) {
        let mut request = self.request(method.clone(), path);
        if let Some(body) = body {
            request = if method == Method::PATCH {
                request
                    .header("content-type", "application/merge-patch+json")
                    .body(body.to_string())
            } else {
                request.json(body)
            };
        }
        let answer = request.send().await.unwrap();
        (answer.status(), answer.json().await.unwrap_or(Value::Null))
    }

    pub async fn text(&self, path: &str) -> (StatusCode, String) {
        let answer = self.request(Method::GET, path).send().await.unwrap();
        (answer.status(), answer.text().await.unwrap())
    }

    pub async fn make(&self, path: &str, body: &Value) -> Value {
        let (status, said) = self.send(Method::POST, path, Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{path}: {said}");
        said
    }

    pub async fn read(&self, path: &str) -> Value {
        let (status, said) = self.send(Method::GET, path, None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {said}");
        said
    }

    /// Wait until `path` is served as `seen` wants it.
    pub async fn until(&self, path: &str, seen: impl Fn(&Value) -> bool) -> Value {
        let mut last = Value::Null;
        for _ in 0..600 {
            let (status, said) = self.send(Method::GET, path, None).await;
            if status == StatusCode::OK && seen(&said) {
                return said;
            }
            last = said;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{path} never came to what was waited for: {last}");
    }
}

//! Acting as somebody else: the `Impersonate-*` headers.
//!
//! Who asks must hold the verb `impersonate` on every part of whom it wants to
//! be. What follows is judged, done and seen as that person; the record of the
//! API names both.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::HeaderMap;
use axum::http::header::HeaderName;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use engenho_types::auth::{GROUP_AUTHENTICATED, UserInfo};

use crate::authz::{Attributes, Authorizer};
use crate::error::{ApiError, forbidden_message};

const PREFIX: &str = "impersonate-";
const USER: &str = "impersonate-user";
const GROUP: &str = "impersonate-group";
const UID: &str = "impersonate-uid";
const EXTRA: &str = "impersonate-extra-";
const ANONYMOUS: &str = "system:anonymous";
const UNAUTHENTICATED: &str = "system:unauthenticated";
const AUTHENTICATION: &str = "authentication.k8s.io";

/// Whether a request may act as somebody else.
///
/// `Served` is the default and upstream's behaviour. `Refused` answers every
/// request that asks for it 403: the headers are never passed over, since the
/// request would then run with the rights of who sent it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Impersonation {
    #[default]
    #[allow(missing_docs)]
    Served,
    #[allow(missing_docs)]
    Refused,
}

/// Who a request was made as, for the record of the API.
#[derive(Clone, Debug)]
pub struct ActedAs(pub UserInfo);

fn texts(headers: &HeaderMap, name: &str) -> Vec<String> {
    headers
        .get_all(name)
        .iter()
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
        .collect()
}

fn asked(headers: &HeaderMap) -> Result<Option<UserInfo>, ApiError> {
    let username = texts(headers, USER).into_iter().next().unwrap_or_default();
    let uid = texts(headers, UID).into_iter().next().unwrap_or_default();
    let groups = texts(headers, GROUP);
    let mut extra: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for name in headers.keys() {
        if let Some(key) = name.as_str().strip_prefix(EXTRA) {
            let key = percent_encoding::percent_decode_str(key)
                .decode_utf8_lossy()
                .to_lowercase();
            extra
                .entry(key)
                .or_default()
                .extend(texts(headers, name.as_str()));
        }
    }
    if username.is_empty() {
        if headers.keys().any(|n| n.as_str().starts_with(PREFIX)) {
            return Err(ApiError::Internal(
                "groups, a uid or extras are asked for without impersonating a user".into(),
            ));
        }
        return Ok(None);
    }
    Ok(Some(UserInfo {
        username,
        uid,
        groups,
        extra,
    }))
}

fn account(username: &str) -> Option<(&str, &str)> {
    let (namespace, name) = username
        .strip_prefix("system:serviceaccount:")?
        .split_once(':')?;
    (!namespace.is_empty() && !name.is_empty() && !name.contains(':')).then_some((namespace, name))
}

fn needed(by: &UserInfo, whom: &UserInfo) -> Vec<Attributes> {
    let of = |group: &str, resource: &str, name: &str| Attributes {
        user: by.clone(),
        verb: "impersonate".into(),
        group: group.into(),
        version: if group.is_empty() { "" } else { "v1" }.into(),
        resource: resource.into(),
        subresource: None,
        namespace: None,
        name: Some(name.into()),
        non_resource_url: None,
    };
    let mut all = vec![match account(&whom.username) {
        Some((namespace, name)) => Attributes {
            namespace: Some(namespace.into()),
            ..of("", "serviceaccounts", name)
        },
        None => of("", "users", &whom.username),
    }];
    all.extend(whom.groups.iter().map(|g| of("", "groups", g)));
    if !whom.uid.is_empty() {
        all.push(of(AUTHENTICATION, "uids", &whom.uid));
    }
    for (key, values) in &whom.extra {
        all.extend(values.iter().map(|value| Attributes {
            subresource: Some(key.clone()),
            ..of(AUTHENTICATION, "userextras", value)
        }));
    }
    all
}

fn whole(mut whom: UserInfo) -> UserInfo {
    if whom.groups.is_empty()
        && let Some((namespace, _)) = account(&whom.username)
    {
        whom.groups = crate::sa_token::groups_for(namespace);
    }
    let own = if whom.username == ANONYMOUS {
        UNAUTHENTICATED
    } else {
        GROUP_AUTHENTICATED
    };
    let named = |g: &String| g == GROUP_AUTHENTICATED || g == UNAUTHENTICATED;
    if !whom.groups.iter().any(named) {
        whom.groups.push(own.into());
    }
    whom
}

/// The layer between who is it and what may it: the request goes on as whom
/// it asks to be, or is refused.
pub async fn act_as(
    authorizer: Arc<dyn Authorizer>,
    served: Impersonation,
    mut req: axum::http::Request<Body>,
    next: Next,
) -> Response {
    let whom = match asked(req.headers()) {
        Ok(None) => return next.run(req).await,
        Ok(Some(whom)) => whom,
        Err(e) => return e.into_response(),
    };
    let by = req
        .extensions()
        .get::<UserInfo>()
        .cloned()
        .unwrap_or_else(UserInfo::anonymous);
    if served == Impersonation::Refused {
        return refused("impersonation is refused here: runtime.impersonation".into());
    }
    for part in needed(&by, &whom) {
        if !authorizer.authorize(&part).await.is_allow() {
            return refused(forbidden_message(&part));
        }
    }
    let whom = whole(whom);
    let asked_with: Vec<HeaderName> = req
        .headers()
        .keys()
        .filter(|n| n.as_str().starts_with(PREFIX))
        .cloned()
        .collect();
    for name in asked_with {
        req.headers_mut().remove(name);
    }
    req.extensions_mut().insert(whom.clone());
    let mut response = next.run(req).await;
    response.extensions_mut().insert(ActedAs(whom));
    response
}

fn refused(why: String) -> Response {
    let mut response = ApiError::AuthzForbidden(why).into_response();
    response
        .extensions_mut()
        .insert(crate::audit::Authorization::Forbid);
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(rows: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (name, value) in rows {
            h.append(*name, value.parse().unwrap());
        }
        h
    }

    #[test]
    fn every_part_of_whom_is_asked_for_is_a_right_of_its_own() {
        let whom = asked(&headers(&[
            ("impersonate-user", "jane"),
            ("impersonate-group", "dev"),
            ("impersonate-group", "ops"),
            ("impersonate-uid", "7"),
            ("impersonate-extra-scopes%2fa", "view"),
        ]))
        .unwrap()
        .unwrap();
        let keys: Vec<(String, String)> = needed(&UserInfo::anonymous(), &whom)
            .iter()
            .map(|a| (a.resource_key(), a.name.clone().unwrap()))
            .collect();
        let want = [
            ("users", "jane"),
            ("groups", "dev"),
            ("groups", "ops"),
            ("uids", "7"),
            ("userextras/scopes/a", "view"),
        ];
        assert_eq!(
            keys,
            want.map(|(a, b)| (a.to_string(), b.to_string())).to_vec()
        );
    }

    #[test]
    fn an_account_is_an_account_with_its_groups() {
        let whom = asked(&headers(&[(
            "impersonate-user",
            "system:serviceaccount:shop:web",
        )]))
        .unwrap()
        .unwrap();
        let needs = needed(&UserInfo::anonymous(), &whom);
        assert_eq!(needs.len(), 1);
        assert_eq!(needs[0].resource, "serviceaccounts");
        assert_eq!(needs[0].namespace.as_deref(), Some("shop"));
        assert_eq!(whole(whom).groups, crate::sa_token::groups_for("shop"));
    }

    #[test]
    fn groups_without_a_user_are_no_request() {
        assert!(asked(&headers(&[("impersonate-group", "system:masters")])).is_err());
        assert!(asked(&headers(&[("accept", "x")])).unwrap().is_none());
    }
}

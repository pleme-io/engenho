//! A request that asks to be taken for somebody else.
//!
//! The headers `Impersonate-User`, `-Uid`, `-Group` and `-Extra-*` name whom.
//! The sender needs the verb `impersonate` on each part it names; then the
//! request is judged, run and answered as that other, and with none of the
//! sender's own rights. What is asked badly or not allowed is refused: a request
//! that went on as its sender would do with all rights what was meant to be tried
//! with few.

use std::collections::BTreeMap;

use axum::http::HeaderMap;
use engenho_types::auth::{GROUP_AUTHENTICATED, UserInfo};

use crate::authz::{Attributes, Authorizer};
use crate::error::{ApiError, forbidden_message};

const PREFIX: &str = "impersonate-";
const USER: &str = "impersonate-user";
const UID: &str = "impersonate-uid";
const GROUP: &str = "impersonate-group";
const EXTRA: &str = "impersonate-extra-";

const ACCOUNT: &str = "system:serviceaccount:";
const ACCOUNTS: &str = "system:serviceaccounts";
const ANONYMOUS: &str = "system:anonymous";

/// Who asked, where the request ran as somebody else.
#[derive(Clone, Debug)]
pub(crate) struct AskedBy(pub UserInfo);

fn namespace_and_name(user: &str) -> Option<(&str, &str)> {
    let (namespace, name) = user.strip_prefix(ACCOUNT)?.split_once(':')?;
    (!namespace.is_empty() && !name.is_empty() && !name.contains(':')).then_some((namespace, name))
}

/// Whom the headers name, if anyone.
fn named(headers: &HeaderMap) -> Result<Option<UserInfo>, ApiError> {
    let mut who = UserInfo::default();
    let mut extra: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut asked = false;
    for (name, value) in headers {
        let name = name.as_str();
        if !name.starts_with(PREFIX) {
            continue;
        }
        asked = true;
        let value = value
            .to_str()
            .map_err(|_| ApiError::BadRequest([name, " is no text"].concat()))?
            .to_owned();
        match name {
            USER => who.username = value,
            UID => who.uid = value,
            GROUP => who.groups.push(value),
            _ => match name.strip_prefix(EXTRA) {
                Some(key) if !key.is_empty() => {
                    extra.entry(key.to_owned()).or_default().push(value)
                }
                _ => return Err(ApiError::BadRequest(["there is no header ", name].concat())),
            },
        }
    }
    if !asked {
        return Ok(None);
    }
    if who.username.is_empty() {
        return Err(ApiError::BadRequest(
            "a uid, a group or an extra is asked for and Impersonate-User names nobody".into(),
        ));
    }
    who.extra = extra;
    Ok(Some(who))
}

/// Each part of `who` as the right that `sender` needs for it.
fn needs(sender: &UserInfo, who: &UserInfo) -> Vec<Attributes> {
    let may = |group: &str, resource: &str, name: &str| Attributes {
        user: sender.clone(),
        verb: "impersonate".into(),
        group: group.into(),
        version: "v1".into(),
        resource: resource.into(),
        subresource: None,
        namespace: None,
        name: Some(name.into()),
        non_resource_url: None,
    };
    const AUTHENTICATION: &str = "authentication.k8s.io";
    let mut all = vec![match namespace_and_name(&who.username) {
        Some((namespace, name)) => Attributes {
            namespace: Some(namespace.into()),
            ..may("", "serviceaccounts", name)
        },
        None => may("", "users", &who.username),
    }];
    all.extend(who.groups.iter().map(|group| may("", "groups", group)));
    if !who.uid.is_empty() {
        all.push(may(AUTHENTICATION, "uids", &who.uid));
    }
    for (key, values) in &who.extra {
        all.extend(values.iter().map(|value| Attributes {
            subresource: Some(key.clone()),
            ..may(AUTHENTICATION, "userextras", value)
        }));
    }
    all
}

/// The groups somebody is in without saying so.
fn with_own_groups(mut who: UserInfo) -> UserInfo {
    if who.groups.is_empty()
        && let Some((namespace, _)) = namespace_and_name(&who.username)
    {
        who.groups = vec![ACCOUNTS.into(), [ACCOUNTS, ":", namespace].concat()];
    }
    if who.username != ANONYMOUS && !who.groups.iter().any(|group| group == GROUP_AUTHENTICATED) {
        who.groups.push(GROUP_AUTHENTICATED.into());
    }
    who
}

/// Whom a request of `sender` is to be taken for; nobody else, when it does not
/// ask.
///
/// # Errors
/// When it is asked badly, or the sender may not.
pub(crate) async fn asked(
    headers: &HeaderMap,
    sender: &UserInfo,
    authorizer: &dyn Authorizer,
) -> Result<Option<UserInfo>, ApiError> {
    let Some(who) = named(headers)? else {
        return Ok(None);
    };
    for right in needs(sender, &who) {
        if !authorizer.authorize(&right).await.is_allow() {
            return Err(ApiError::AuthzForbidden(forbidden_message(&right)));
        }
    }
    Ok(Some(with_own_groups(who)))
}

/// Takes the headers away, so that nothing behind this acts on them again.
pub(crate) fn forget(headers: &mut HeaderMap) {
    let asked: Vec<_> = headers
        .keys()
        .filter(|name| name.as_str().starts_with(PREFIX))
        .cloned()
        .collect();
    for name in asked {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(all: &[(&'static str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in all {
            headers.append(*name, value.parse().unwrap());
        }
        headers
    }

    #[test]
    fn every_part_that_is_named_needs_a_right_of_its_own() {
        let who = named(&headers(&[
            (USER, "system:serviceaccount:shop:web"),
            (GROUP, "a"),
            (GROUP, "b"),
            (UID, "u"),
            ("impersonate-extra-scope", "s"),
        ]));
        let who = who.ok().flatten().unwrap();
        let rights: Vec<(String, Option<String>, Option<String>)> = needs(&UserInfo::admin(), &who)
            .into_iter()
            .map(|right| (right.resource_key(), right.namespace, right.name))
            .collect();
        let right = |resource: &str, namespace: Option<&str>, name: &str| {
            (
                resource.to_owned(),
                namespace.map(str::to_owned),
                Some(name.to_owned()),
            )
        };
        assert_eq!(
            rights,
            [
                right("serviceaccounts", Some("shop"), "web"),
                right("groups", None, "a"),
                right("groups", None, "b"),
                right("uids", None, "u"),
                right("userextras/scope", None, "s"),
            ]
        );
    }

    #[test]
    fn who_names_nobody_or_says_an_unknown_part_is_refused() {
        assert!(matches!(named(&headers(&[("accept", "x")])), Ok(None)));
        for bad in [
            (GROUP, "system:masters"),
            (UID, "u"),
            ("impersonate-extra-scope", "s"),
            ("impersonate-", "x"),
            ("impersonate-nobody", "x"),
        ] {
            assert!(named(&headers(&[bad])).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn an_account_is_in_its_groups_and_the_sender_gives_none_of_its_own() {
        let groups = |user: &str, said: &[&str]| {
            let who = UserInfo {
                username: user.into(),
                groups: said.iter().map(|group| (*group).to_owned()).collect(),
                ..UserInfo::default()
            };
            with_own_groups(who).groups
        };
        assert_eq!(
            groups("system:serviceaccount:shop:web", &[]),
            [ACCOUNTS, "system:serviceaccounts:shop", GROUP_AUTHENTICATED]
        );
        assert_eq!(groups("jane", &["dev"]), ["dev", GROUP_AUTHENTICATED]);
        assert!(groups(ANONYMOUS, &[]).is_empty());
    }
}

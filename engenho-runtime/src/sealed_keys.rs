//! The keys of this machine that a copy of the store is worth little without,
//! kept beside the copies.
//!
//! They are sealed in the `age` format to those who may open them, so a copy
//! gives nothing away and a person needs no engenho to open it. Who may open
//! them stands beside them in clear: whoever finds the copies knows whom to
//! ask.

use std::collections::BTreeMap;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use engenho_apiserver::PkiFile;
use engenho_store::copies::Place;
use engenho_store::{KEY_FILE, keys_dir_for};

use crate::runtime::STORE_DIR;

const WHERE: &str = "keys";
const ENDS: &str = ".age";
const WHO: &str = "keys/who-can-open-them.json";

/// Who may open them: an `age` recipient, and what its holder is called.
pub(crate) type Holders = BTreeMap<String, String>;

/// Each file, by the name it has in the sealed bundle. What another member
/// signed for this machine alone is not among them.
fn files(data_dir: &Path) -> Vec<(String, PathBuf)> {
    let keys = keys_dir_for(&data_dir.join(STORE_DIR)).join(KEY_FILE);
    PkiFile::ALL
        .into_iter()
        .filter(|file| *file != PkiFile::Signed)
        .map(|file| (["pki/", file.name()].concat(), file.path(data_dir)))
        .chain([(["store/", KEY_FILE].concat(), keys)])
        .collect()
}

fn no(why: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.into())
}

fn there(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        read => read.map(Some),
    }
}

fn bundle(data_dir: &Path) -> io::Result<Vec<u8>> {
    let mut all = BTreeMap::new();
    for (name, path) in files(data_dir) {
        if let Some(bytes) = there(&path)? {
            all.insert(name, B64.encode(bytes));
        }
    }
    serde_json::to_vec(&all).map_err(io::Error::other)
}

fn seal(holders: &Holders, bytes: &[u8]) -> io::Result<Vec<u8>> {
    let mut to = Vec::new();
    for (recipient, who) in holders {
        let recipient: age::x25519::Recipient = recipient.parse().map_err(|why| {
            no([
                "runtime.store_keys_sealed_to: what ",
                who,
                " holds is no age recipient: ",
                why,
            ]
            .concat())
        })?;
        to.push(recipient);
    }
    let to = to.iter().map(|one| one as &dyn age::Recipient);
    let sealer = age::Encryptor::with_recipients(to).map_err(io::Error::other)?;
    let mut sealed = Vec::new();
    let mut writer = sealer.wrap_output(&mut sealed)?;
    writer.write_all(bytes)?;
    writer.finish()?;
    Ok(sealed)
}

fn open(with: &Path, sealed: &[u8]) -> io::Result<Vec<u8>> {
    let named = |why: &str| no([&with.display().to_string(), " ", why].concat());
    let text = std::fs::read_to_string(with).map_err(|e| named(&e.to_string()))?;
    let keys = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::parse::<age::x25519::Identity>)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|why| named(&["holds no age key: ", why].concat()))?;
    let keys = keys.iter().map(|key| key as &dyn age::Identity);
    let mut opened = Vec::new();
    age::Decryptor::new(sealed)
        .and_then(|sealed| sealed.decrypt(keys))
        .map_err(|why| {
            named(
                &[
                    "does not open the keys beside the copies: ",
                    &why.to_string(),
                ]
                .concat(),
            )
        })?
        .read_to_end(&mut opened)?;
    Ok(opened)
}

/// Keep the keys at `place`, unless the same ones are there already for the
/// same holders. Whether they were written.
pub(crate) async fn keep(
    place: &dyn Place,
    data_dir: &Path,
    holders: &Holders,
    now_ms: u64,
) -> io::Result<bool> {
    let bytes = bundle(data_dir)?;
    let who = serde_json::to_vec_pretty(holders).map_err(io::Error::other)?;
    let mark = blake3::hash(&[bytes.as_slice(), &who].concat()).to_hex();
    let ends = ["-", &mark[..16], ENDS].concat();
    let newest = newest(place).await?;
    if newest.is_some_and(|name| name.ends_with(&ends)) {
        return Ok(false);
    }
    let sealed = seal(holders, &bytes)?;
    place.put(WHO, who).await?;
    place
        .put(&format!("{WHERE}/{now_ms:020}{ends}"), sealed)
        .await?;
    Ok(true)
}

async fn newest(place: &dyn Place) -> io::Result<Option<String>> {
    let mut names = place.names().await?;
    names.retain(|name| {
        name.strip_prefix(WHERE)
            .is_some_and(|rest| rest.starts_with('/') && rest.ends_with(ENDS))
    });
    Ok(names.into_iter().max())
}

/// Give a machine that holds no store the keys that lie beside the copies.
/// How many it lacked. What it holds itself is never written over.
pub(crate) async fn take_back(
    place: &dyn Place,
    data_dir: &Path,
    opened_with: &Path,
) -> io::Result<usize> {
    let Some(newest) = newest(place).await? else {
        return Ok(0);
    };
    let opened = open(opened_with, &place.get(&newest).await?)?;
    let kept: BTreeMap<String, String> =
        serde_json::from_slice(&opened).map_err(io::Error::other)?;
    let mut lacks = Vec::new();
    for (name, path) in files(data_dir) {
        let Some(bytes) = kept.get(&name) else {
            continue;
        };
        let bytes = B64.decode(bytes).map_err(io::Error::other)?;
        match there(&path)? {
            Some(own) if own == bytes => {}
            Some(_) => {
                let path = path.display().to_string();
                return Err(no([
                    &path,
                    " is another key than the one beside the copies",
                ]
                .concat()));
            }
            None => lacks.push((path, bytes)),
        }
    }
    for (path, bytes) in &lacks {
        write(path, bytes)?;
    }
    Ok(lacks.len())
}

fn write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let public = path.extension().is_some_and(|kind| kind == "crt");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    let mode = if public { 0o644 } else { 0o600 };
    engenho_substrate::write_atomic_mode(path, bytes, mode).map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use age::secrecy::ExposeSecret as _;
    use engenho_store::copies::Directory;

    struct Holder {
        file: PathBuf,
        recipient: String,
    }

    fn holder(at: &Path, name: &str) -> Holder {
        let key = age::x25519::Identity::generate();
        let file = at.join(name);
        let text = ["# a key\n", key.to_string().expose_secret(), "\n"].concat();
        std::fs::write(&file, text).unwrap();
        Holder {
            file,
            recipient: key.to_public().to_string(),
        }
    }

    fn machine(at: &Path) -> PathBuf {
        let data = at.join("machine");
        PkiFile::CaKey.write(&data, b"the key of the ca").unwrap();
        PkiFile::CaCert.write(&data, b"its certificate").unwrap();
        PkiFile::Signed
            .write(&data, b"for this machine alone")
            .unwrap();
        write(
            &keys_dir_for(&data.join(STORE_DIR)).join(KEY_FILE),
            &[7; 32],
        )
        .unwrap();
        data
    }

    #[tokio::test]
    async fn the_keys_are_opened_by_each_holder_and_by_nobody_else() {
        let tmp = tempfile::tempdir().unwrap();
        let (one, two) = (holder(tmp.path(), "one"), holder(tmp.path(), "two"));
        let stranger = holder(tmp.path(), "stranger");
        let far = tmp.path().join("far");
        std::fs::create_dir(&far).unwrap();
        let place = Directory(far.clone());
        let data = machine(tmp.path());
        let holders: Holders = [
            (one.recipient.clone(), "one".into()),
            (two.recipient, "two".into()),
        ]
        .into();
        assert!(keep(&place, &data, &holders, 1).await.unwrap());
        assert!(
            !keep(&place, &data, &holders, 2).await.unwrap(),
            "the same ones again"
        );

        let name = newest(&place).await.unwrap().unwrap();
        let sealed = place.get(&name).await.unwrap();
        let secret = B64.encode("the key of the ca");
        assert!(
            !sealed
                .windows(secret.len())
                .any(|part| part == secret.as_bytes())
        );
        let who = String::from_utf8(place.get(WHO).await.unwrap()).unwrap();
        assert!(who.contains("\"one\"") && who.contains("\"two\""), "{who}");

        for (at, with) in [("a", &one.file), ("b", &two.file)] {
            let new = tmp.path().join(at);
            assert_eq!(take_back(&place, &new, with).await.unwrap(), 3);
            assert_eq!(bundle(&new).unwrap(), bundle(&data).unwrap());
            assert!(!PkiFile::Signed.path(&new).exists());
            assert_eq!(take_back(&place, &new, with).await.unwrap(), 0);
        }
        let new = tmp.path().join("c");
        let why = take_back(&place, &new, &stranger.file).await.unwrap_err();
        assert!(why.to_string().contains("does not open the keys"), "{why}");
        assert!(!new.exists());

        let only: Holders = [(one.recipient, "one".into())].into();
        assert!(
            keep(&place, &data, &only, 3).await.unwrap(),
            "other holders"
        );
        assert!(take_back(&place, &new, &two.file).await.is_err());
    }

    #[tokio::test]
    async fn a_key_the_machine_has_is_not_written_over() {
        let tmp = tempfile::tempdir().unwrap();
        let one = holder(tmp.path(), "one");
        let far = tmp.path().join("far");
        std::fs::create_dir(&far).unwrap();
        let place = Directory(far);
        let holders: Holders = [(one.recipient, "one".into())].into();
        keep(&place, &machine(tmp.path()), &holders, 1)
            .await
            .unwrap();

        let other = tmp.path().join("other");
        PkiFile::CaKey.write(&other, b"its own").unwrap();
        let why = take_back(&place, &other, &one.file).await.unwrap_err();
        assert!(why.to_string().contains("ca.key"), "{why}");
        assert_eq!(
            std::fs::read(PkiFile::CaKey.path(&other)).unwrap(),
            b"its own"
        );
        assert!(!PkiFile::CaCert.path(&other).exists(), "all or none");
    }

    #[tokio::test]
    async fn a_holder_who_gave_no_recipient_is_named() {
        let tmp = tempfile::tempdir().unwrap();
        let holders: Holders = [("not a key".into(), "ana".into())].into();
        let data = machine(tmp.path());
        let why = keep(&Directory(tmp.path().into()), &data, &holders, 1)
            .await
            .unwrap_err();
        assert!(why.to_string().contains("what ana holds"), "{why}");
    }
}

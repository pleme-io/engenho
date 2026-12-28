//! The macOS sandbox, as `kakoi` decided it.
//!
//! blue names each path with one word; [`profile`] writes that in the sandbox's
//! own language, and [`hold_on_exec`] applies it in the child before `exec`.
//! The calls are not in Apple's headers, so an absent one is [`ready`] saying
//! no, and `kakoi` then refuses the pod.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// What a container is held to.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    /// Whether it reaches the network.
    pub network: bool,
    /// Its paths; a later rule wins over an earlier one.
    pub rules: Vec<Rule>,
}

/// One path and what may be done there.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rule {
    /// The path, and what lies under it.
    pub path: String,
    /// What may be done.
    pub word: Word,
}

/// What a rule allows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Word {
    /// Nothing but its metadata.
    Hidden,
    /// Reading.
    Read,
    /// Reading, changing, and its unix sockets.
    Write,
    /// Starting a program.
    Run,
    /// A device: reading, writing and its controls.
    Device,
}

const OPENING: &str = r#"(version 1)
(deny default)
(allow process-fork)
(allow sysctl-read)
(allow signal (target same-sandbox))
(allow process-info* (target same-sandbox))
(allow ipc-posix* ipc-sysv*)
(allow file-ioctl (regex #"^/dev/ttys[0-9]+$"))
(allow mach-lookup
  (global-name "com.apple.system.opendirectoryd.libinfo")
  (global-name "com.apple.system.opendirectoryd.membership")
  (global-name "com.apple.system.notification_center")
  (global-name "com.apple.system.logger")
  (global-name "com.apple.logd")
  (global-name "com.apple.trustd")
  (global-name "com.apple.trustd.agent")
  (global-name "com.apple.SystemConfiguration.configd"))
"#;

const CLOSING: &str = r#"(allow file-read* (literal "/"))
(allow file-read-metadata)
"#;

/// The profile that holds a container to `held`.
///
/// The sandbox judges the path a link leads to, so each path is followed first.
/// A denial names the same operations its later allowance does: a denial of one
/// operation outlives an allowance of the group it belongs to.
///
/// # Errors
/// A path the sandbox's language cannot carry.
pub fn profile(held: &Held) -> std::io::Result<String> {
    let mut text = String::from(OPENING);
    if held.network {
        text.push_str("(allow network*)\n(allow system-socket)\n");
    }
    for rule in &held.rules {
        let verb = match rule.word {
            Word::Hidden => "(deny file-read* file-write* network-outbound",
            Word::Read => "(allow file-read*",
            Word::Write => "(allow file-read* file-write* network-outbound network-bind",
            Word::Run => "(allow process-exec*",
            Word::Device => "(allow file-read* file-write-data file-ioctl",
        };
        let path = quoted(&followed(Path::new(&rule.path)))?;
        writeln!(text, "{verb} (literal {path}) (subpath {path}))")
            .map_err(std::io::Error::other)?;
    }
    text.push_str(CLOSING);
    Ok(text)
}

/// `path` with its links followed as far as it exists.
fn followed(path: &Path) -> PathBuf {
    path.ancestors()
        .find_map(|there| {
            let real = there.canonicalize().ok()?;
            let rest = path.strip_prefix(there).ok()?;
            Some(if rest.as_os_str().is_empty() {
                real
            } else {
                real.join(rest)
            })
        })
        .unwrap_or_else(|| path.to_path_buf())
}

fn quoted(path: &Path) -> std::io::Result<String> {
    let refuse = |why: &str| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            [&path.to_string_lossy(), " ", why].concat(),
        )
    };
    let text = path
        .to_str()
        .ok_or_else(|| refuse("is not text, so the sandbox cannot name it"))?;
    if text.chars().any(char::is_control) {
        return Err(refuse("holds a control character"));
    }
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        if matches!(c, '"' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('"');
    Ok(out)
}

/// Whether this system offers the sandbox.
#[must_use]
pub fn ready() -> bool {
    #[cfg(target_os = "macos")]
    {
        mac::calls().is_some()
    }
    #[cfg(not(target_os = "macos"))]
    {
        false
    }
}

/// Arrange for the child to be held to `held` before it becomes its program.
///
/// # Errors
/// A profile the system refuses, or a system with no such sandbox. The program
/// is then never started: it would run with nothing held.
#[cfg(target_os = "macos")]
pub fn hold_on_exec(cmd: &mut tokio::process::Command, held: &Held) -> std::io::Result<()> {
    let compiled = mac::compile(&profile(held)?)?;
    #[allow(unsafe_code)]
    unsafe {
        cmd.pre_exec(move || compiled.apply());
    }
    Ok(())
}

/// Arrange for the child to be held, which only macOS can do.
///
/// # Errors
/// Always, so nothing runs that was meant to be held.
#[cfg(all(not(target_os = "macos"), not(target_os = "linux")))]
pub fn hold_on_exec(_cmd: &mut tokio::process::Command, _held: &Held) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "the sandbox is a macOS facility",
    ))
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
mod mac {
    use std::ffi::{CStr, CString, c_char, c_int, c_void};
    use std::sync::OnceLock;

    type Compile =
        unsafe extern "C" fn(*const c_char, *const c_void, *mut *mut c_char) -> *mut c_void;
    type Apply = unsafe extern "C" fn(*mut c_void) -> c_int;

    #[derive(Clone, Copy)]
    pub struct Calls {
        compile: Compile,
        apply: Apply,
    }

    pub fn calls() -> Option<Calls> {
        static CALLS: OnceLock<Option<Calls>> = OnceLock::new();
        *CALLS.get_or_init(|| {
            let library =
                unsafe { libc::dlopen(c"/usr/lib/libsandbox.1.dylib".as_ptr(), libc::RTLD_NOW) };
            if library.is_null() {
                return None;
            }
            let compile = unsafe { libc::dlsym(library, c"sandbox_compile_string".as_ptr()) };
            let apply = unsafe { libc::dlsym(library, c"sandbox_apply".as_ptr()) };
            if compile.is_null() || apply.is_null() {
                return None;
            }
            Some(unsafe {
                Calls {
                    compile: std::mem::transmute::<*mut c_void, Compile>(compile),
                    apply: std::mem::transmute::<*mut c_void, Apply>(apply),
                }
            })
        })
    }

    pub struct Compiled {
        profile: *mut c_void,
        apply: Apply,
    }

    // The profile is only read after it is made, by the one child that applies it.
    unsafe impl Send for Compiled {}
    unsafe impl Sync for Compiled {}

    impl Compiled {
        pub fn apply(&self) -> std::io::Result<()> {
            if unsafe { (self.apply)(self.profile) } == 0 {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error())
            }
        }
    }

    pub fn compile(profile: &str) -> std::io::Result<Compiled> {
        let Some(calls) = calls() else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "this version of macOS does not offer the sandbox",
            ));
        };
        let text = CString::new(profile)?;
        let mut why: *mut c_char = std::ptr::null_mut();
        let made = unsafe { (calls.compile)(text.as_ptr(), std::ptr::null(), &raw mut why) };
        if made.is_null() {
            let said = if why.is_null() {
                "the sandbox refused the profile and did not say why".to_string()
            } else {
                unsafe { CStr::from_ptr(why) }
                    .to_string_lossy()
                    .into_owned()
            };
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, said));
        }
        Ok(Compiled {
            profile: made,
            apply: calls.apply,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(path: &str, word: Word) -> Rule {
        Rule {
            path: path.to_string(),
            word,
        }
    }

    fn held(network: bool, rules: Vec<Rule>) -> Held {
        Held { network, rules }
    }

    #[test]
    fn a_profile_denies_first_and_keeps_the_order_it_is_given() {
        let text = profile(&held(
            false,
            vec![
                rule("/no-such-home", Word::Hidden),
                rule("/no-such-home/vol", Word::Write),
            ],
        ))
        .unwrap();
        assert!(text.starts_with("(version 1)\n(deny default)\n"), "{text}");
        let deny =
            text.find("(deny file-read* file-write* network-outbound (literal \"/no-such-home\")");
        let allow = text.find("(allow file-read* file-write* network-outbound network-bind (literal \"/no-such-home/vol\")");
        assert!(deny.is_some() && allow.is_some() && deny < allow, "{text}");
        assert!(!text.contains("(allow network*)"), "{text}");
        assert!(
            profile(&held(true, vec![]))
                .unwrap()
                .contains("(allow network*)")
        );
    }

    #[test]
    fn a_path_cannot_end_its_own_quote() {
        let text = profile(&held(
            false,
            vec![rule(r#"/x") (allow default) ("#, Word::Read)],
        ))
        .unwrap();
        assert!(
            text.contains(r#"(literal "/x\") (allow default) (")"#),
            "{text}"
        );
        assert!(profile(&held(false, vec![rule("/x\ny", Word::Read)])).is_err());
    }

    #[test]
    fn a_path_is_followed_to_where_it_leads_even_when_its_end_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().canonicalize().unwrap().join("real");
        std::fs::create_dir(&real).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert_eq!(followed(&link.join("later/file")), real.join("later/file"));
        assert_eq!(followed(&link), real);
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn a_held_program_writes_its_volume_and_reads_nothing_beside_it() {
        assert!(ready());
        let dir = tempfile::tempdir().unwrap();
        let volume = dir.path().join("volume");
        std::fs::create_dir(&volume).unwrap();
        std::fs::write(dir.path().join("secret"), "s").unwrap();
        let holds = held(
            false,
            vec![
                rule("/", Word::Read),
                rule(&dir.path().to_string_lossy(), Word::Hidden),
                rule(&volume.to_string_lossy(), Word::Write),
                rule("/bin", Word::Run),
            ],
        );
        let run = async |script: &str| {
            let mut cmd = tokio::process::Command::new("/bin/bash");
            cmd.arg("-c").arg(script).current_dir(&volume);
            hold_on_exec(&mut cmd, &holds).unwrap();
            cmd.output().await.unwrap().status.success()
        };
        assert!(run("echo x > made && test -s made").await);
        assert!(!run("read x < ../secret").await);
        assert!(!run("/usr/bin/true").await);
        assert!(!run("exec 3<>/dev/tcp/127.0.0.1/9").await);
    }
}

//! The log of one container, kept to a size, and gone once its pod is.
//!
//! A log that would grow past its limit is set aside under `<path>.rotated`,
//! in place of the one set aside before it, and goes on in a new file. Readers
//! count bytes from the start of what is still held when the log was opened,
//! so one that follows it reads on across the two files.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// What the kubelet keeps of one log, before it starts the next file.
pub const MOST_BYTES: u64 = 10 * 1024 * 1024;

#[derive(Debug)]
pub struct LogFile {
    path: PathBuf,
    file: File,
    most: u64,
    /// Bytes in `file`.
    here: u64,
    /// Bytes in the file set aside.
    aside: u64,
    /// How many bytes came before `file`, all told.
    before: u64,
}

fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path.as_os_str());
    name.push(suffix);
    name.into()
}

fn rotated(path: &Path) -> PathBuf {
    beside(path, ".rotated")
}

fn absent_is_fine(done: std::io::Result<()>) -> std::io::Result<()> {
    match done {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        done => done,
    }
}

impl LogFile {
    /// The log of a new run. That of the run before it is kept as `.previous`.
    pub fn start(path: &Path, most: u64) -> std::io::Result<Self> {
        absent_is_fine(std::fs::rename(path, beside(path, ".previous")))?;
        absent_is_fine(std::fs::remove_file(rotated(path)))?;
        Self::resume(path, most)
    }

    /// The log of a run that goes on.
    pub fn resume(path: &Path, most: u64) -> std::io::Result<Self> {
        let file = File::options().create(true).append(true).open(path)?;
        let aside = match std::fs::metadata(rotated(path)) {
            Ok(found) => found.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        Ok(Self {
            here: file.metadata()?.len(),
            path: path.to_path_buf(),
            file,
            most,
            aside,
            before: aside,
        })
    }

    /// Append whole `records`.
    pub fn append(&mut self, records: &[u8]) -> std::io::Result<()> {
        let more = records.len() as u64;
        if self.here > 0 && self.here + more > self.most {
            self.rotate()?;
        }
        self.file.write_all(records)?;
        self.here += more;
        Ok(())
    }

    fn rotate(&mut self) -> std::io::Result<()> {
        std::fs::rename(&self.path, rotated(&self.path))?;
        self.file = File::options().create(true).append(true).open(&self.path)?;
        self.before += self.here;
        self.aside = std::mem::take(&mut self.here);
        Ok(())
    }

    /// What is held from byte `from` on. The files are opened now, so a
    /// rotation that follows takes nothing from who reads them.
    pub fn from(&self, from: u64) -> std::io::Result<Held> {
        let oldest = self.before - self.aside;
        let from = from.clamp(oldest, self.before + self.here);
        let mut files = Vec::new();
        if from < self.before {
            let mut aside = File::open(rotated(&self.path))?;
            aside.seek(SeekFrom::Start(from - oldest))?;
            files.push(aside);
        }
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(from.saturating_sub(self.before)))?;
        files.push(file);
        Ok(Held { from, files })
    }
}

/// Part of a log, opened and not yet read.
#[derive(Debug)]
pub struct Held {
    /// The first byte there is: later than the one asked for when that one is
    /// no longer held.
    pub from: u64,
    files: Vec<File>,
}

impl Held {
    pub fn read(self) -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        for mut file in self.files {
            file.read_to_end(&mut bytes)?;
        }
        Ok(bytes)
    }
}

/// Remove from `dir` every log of a pod that is not in `pods`, each named
/// `<namespace>_<pod>`. A file that is named like no container's log stays.
pub fn forget(dir: &Path, pods: &BTreeSet<String>) -> std::io::Result<usize> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let mut gone = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(pod) = name.to_str().and_then(pod_of) else {
            continue;
        };
        if pods.contains(pod) || !entry.file_type()?.is_file() {
            continue;
        }
        absent_is_fine(std::fs::remove_file(entry.path()))?;
        gone += 1;
    }
    Ok(gone)
}

/// `<namespace>_<pod>` of a log named `<namespace>_<pod>_<container>`. Neither
/// a namespace nor a pod can have a `_` in its name.
fn pod_of(name: &str) -> Option<&str> {
    let namespace = name.find('_')?;
    let pod = name[namespace + 1..].find('_')?;
    let end = namespace + 1 + pod;
    (namespace > 0 && pod > 0 && end + 1 < name.len()).then(|| &name[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(log: &LogFile, from: u64) -> (u64, String) {
        let held = log.from(from).unwrap();
        (held.from, String::from_utf8(held.read().unwrap()).unwrap())
    }

    #[test]
    fn a_log_never_holds_more_than_two_files_of_its_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ns_pod_app");
        let mut log = LogFile::start(&path, 100).unwrap();
        for _ in 0..1000 {
            log.append(b"0123456789\n").unwrap();
        }
        let sizes: Vec<u64> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|f| f.unwrap().metadata().unwrap().len())
            .collect();
        assert_eq!(sizes.len(), 2);
        assert!(sizes.iter().all(|size| *size <= 100), "{sizes:?}");
    }

    #[test]
    fn who_follows_a_log_reads_each_line_once_across_a_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ns_pod_app");
        let mut log = LogFile::start(&path, 64).unwrap();
        let (mut at, mut heard, mut said) = (0, String::new(), String::new());
        for n in 0..200 {
            let line = format!("line {n}\n");
            log.append(line.as_bytes()).unwrap();
            said.push_str(&line);
            if n % 5 == 0 {
                let (from, more) = text(&log, at);
                assert_eq!(from, at);
                at += more.len() as u64;
                heard.push_str(&more);
            }
            if n == 100 {
                let held = log.from(0).unwrap().read().unwrap();
                drop(log);
                log = LogFile::resume(&path, 64).unwrap();
                assert_eq!(log.from(0).unwrap().read().unwrap(), held);
                at = held.len() as u64;
            }
        }
        let (_, rest) = text(&log, at);
        heard.push_str(&rest);
        assert_eq!(heard, said);
    }

    #[test]
    fn a_part_that_is_gone_is_passed_over_and_the_reader_is_told_where_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = LogFile::start(&dir.path().join("ns_pod_app"), 4).unwrap();
        for line in ["a1\n", "b2\n", "c3\n"] {
            log.append(line.as_bytes()).unwrap();
        }
        assert_eq!(text(&log, 0), (3, "b2\nc3\n".into()));
        assert_eq!(text(&log, 6), (6, "c3\n".into()));
        assert_eq!(text(&log, 99), (9, String::new()));
    }

    #[test]
    fn a_reader_that_opened_the_log_loses_nothing_to_a_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = LogFile::start(&dir.path().join("ns_pod_app"), 4).unwrap();
        log.append(b"a1\n").unwrap();
        log.append(b"b2\n").unwrap();
        let held = log.from(0).unwrap();
        log.append(b"c3\n").unwrap();
        log.append(b"d4\n").unwrap();
        assert_eq!(held.read().unwrap(), b"a1\nb2\n");
    }

    #[test]
    fn the_logs_of_a_pod_that_is_gone_go_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let kept = [
            "ns_web-0_app",
            "ns_web-0_app.previous",
            "ns_web-0_app.rotated",
            "ns_web-0_ns_web-0_app",
            "not-a-log",
            "ns_web",
            "ns_web_",
        ];
        let gone = ["ns_web-1_app", "ns_web-1_app.previous", "other_web-0_app"];
        for name in kept.iter().chain(&gone) {
            std::fs::write(dir.path().join(name), "x").unwrap();
        }
        std::fs::create_dir(dir.path().join("ns_dir_app")).unwrap();
        let pods = BTreeSet::from(["ns_web-0".to_string()]);
        assert_eq!(forget(dir.path(), &pods).unwrap(), gone.len());
        for name in kept {
            assert!(dir.path().join(name).exists(), "{name}");
        }
        assert!(dir.path().join("ns_dir_app").exists());
        assert_eq!(forget(&dir.path().join("absent"), &pods).unwrap(), 0);
    }
}

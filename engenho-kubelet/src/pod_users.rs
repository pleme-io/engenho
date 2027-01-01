//! The users a native pod has of its own (`hostUsers: false`): its ids from 0
//! on are other ids of the machine, so root inside is nobody outside.

use serde::{Deserialize, Serialize};

/// The ids of the machine a pod's ids stand for, as `kakoi::own_users` chose.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Users {
    /// What its 0 is outside.
    pub first: u32,
    /// How many it has.
    pub count: u32,
}

impl Users {
    /// What `id` of the pod is outside, where files have their owners.
    #[must_use]
    pub const fn outside(self, id: u32) -> u32 {
        self.first.saturating_add(id)
    }

    /// Make the namespace, for a child to go into.
    ///
    /// A process with threads can not make one for itself, and one that made it
    /// can not say who it stands for. So a child makes it and waits, and is
    /// ended once it is held here.
    ///
    /// # Errors
    ///
    /// What the kernel said: a machine that allows none, or a daemon that has
    /// not these ids to give.
    #[cfg(target_os = "linux")]
    #[allow(unsafe_code)]
    pub fn make(self) -> std::io::Result<std::fs::File> {
        use std::io::Read as _;
        use std::os::fd::{AsRawFd as _, OwnedFd};

        let (made, says) = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)?;
        let child = match unsafe { libc::fork() } {
            -1 => return Err(std::io::Error::last_os_error()),
            // Only calls that are safe after a fork from here to `_exit`.
            0 => unsafe {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                let failed = if libc::unshare(libc::CLONE_NEWUSER) == 0 {
                    0
                } else {
                    *libc::__errno_location()
                };
                let said = failed.to_ne_bytes();
                libc::write(says.as_raw_fd(), said.as_ptr().cast(), said.len());
                loop {
                    libc::pause();
                }
            },
            child => child,
        };
        drop::<OwnedFd>(says);
        let namespace = (|| {
            let mut said = [0; size_of::<i32>()];
            std::fs::File::from(made).read_exact(&mut said)?;
            match i32::from_ne_bytes(said) {
                0 => {}
                failed => return Err(std::io::Error::from_raw_os_error(failed)),
            }
            let of = std::path::PathBuf::from("/proc").join(child.to_string());
            let map = ["0", &self.first.to_string(), &self.count.to_string()].join(" ");
            std::fs::write(of.join("uid_map"), &map)?;
            std::fs::write(of.join("gid_map"), &map)?;
            std::fs::File::open(of.join("ns/user"))
        })();
        unsafe {
            libc::kill(child, libc::SIGKILL);
            libc::waitpid(child, std::ptr::null_mut(), 0);
        }
        namespace
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_of_a_pod_is_another_outside() {
        let users = Users {
            first: 1_000_000,
            count: 65_536,
        };
        assert_eq!(users.outside(0), 1_000_000);
        assert_eq!(users.outside(65_532), 1_065_532);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_machine_that_cannot_give_the_ids_says_so_and_leaves_no_process() {
        let children = || {
            std::fs::read_to_string("/proc/thread-self/children")
                .unwrap_or_default()
                .split_whitespace()
                .count()
        };
        let before = children();
        let past_the_last = Users {
            first: u32::MAX,
            count: 2,
        };
        assert!(past_the_last.make().is_err());
        assert_eq!(children(), before);
    }
}

use std::io;
use std::mem;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

use pyo3::prelude::*;

/// Owns the readable notification counter for one event loop.
pub(super) struct EventFd(OwnedFd);

impl EventFd {
    /// Allocates a nonblocking Linux or FreeBSD eventfd.
    pub(super) fn new() -> PyResult<Self> {
        // SAFETY: eventfd accepts these flags and returns a fresh descriptor on success.
        let raw = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if raw < 0 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: the freshly created descriptor is owned solely by this value.
        Ok(Self(unsafe { OwnedFd::from_raw_fd(raw) }))
    }

    /// Returns the descriptor for registration with the event loop.
    pub(super) fn fileno(&self) -> i32 {
        self.0.as_raw_fd()
    }

    /// Increments the counter when write is true, or clears it when write is false.
    pub(super) fn access(&self, write: bool) -> io::Result<()> {
        eventfd_io(self.fileno(), write)
    }
}

/// Reads or increments an eventfd counter, retrying interruptions.
fn eventfd_io(fd: i32, write: bool) -> io::Result<()> {
    let mut counter = 1u64;
    loop {
        // SAFETY: eventfd consumes or produces exactly eight bytes and the buffer is a live u64.
        let result = unsafe {
            if write {
                libc::write(fd, (&counter as *const u64).cast(), mem::size_of::<u64>())
            } else {
                libc::read(fd, (&mut counter as *mut u64).cast(), mem::size_of::<u64>())
            }
        };
        if result >= 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        match error.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => return Ok(()),
            _ => return Err(error),
        }
    }
}

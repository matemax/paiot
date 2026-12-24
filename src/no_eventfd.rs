use std::io;

use pyo3::exceptions::PyNotImplementedError;
use pyo3::prelude::*;

/// An uninhabited eventfd handle on targets without eventfd.
pub(super) enum EventFd {}

impl EventFd {
    /// Reports that this platform cannot create an eventfd.
    pub(super) fn new() -> PyResult<Self> {
        Err(PyNotImplementedError::new_err(
            "eventfd is unavailable on this platform",
        ))
    }

    /// Returns the descriptor for event loop registration.
    pub(super) fn fileno(&self) -> i32 {
        match *self {}
    }

    /// Increments the counter when write is true, or clears it when write is false.
    pub(super) fn access(&self, _write: bool) -> io::Result<()> {
        match *self {}
    }
}

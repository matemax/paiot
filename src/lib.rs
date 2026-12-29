#[cfg(any(target_os = "linux", target_os = "freebsd"))]
mod eventfd;
#[cfg(not(any(target_os = "linux", target_os = "freebsd")))]
#[path = "no_eventfd.rs"]
mod eventfd;
mod future;
mod pool;
mod queue;

use pyo3::prelude::*;

const EVENTFD_SUPPORTED: bool = cfg!(any(target_os = "linux", target_os = "freebsd"));

/// Registers the native pool, future and availability of eventfd in the extension module.
#[pymodule(gil_used = true)]
fn _core(_py: Python<'_>, module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<future::Future>()?;
    module.add_class::<pool::NativePool>()?;
    module.add("EVENTFD_SUPPORTED", EVENTFD_SUPPORTED)?;
    queue::register(module)?;
    Ok(())
}

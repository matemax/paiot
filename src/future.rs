use std::collections::HashSet;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};

use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyTuple;
use pyo3::{ffi, PyTraverseError, PyVisit};

static CONTEXT_KEYWORDS: PyOnceLock<Py<PyTuple>> = PyOnceLock::new();
static COPY_CONTEXT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

const PENDING: u8 = 0;
const PUBLISHING: u8 = 1;
const FINISHED: u8 = 2;
const CANCELLED: u8 = 3;

type Outcome = Result<Py<PyAny>, Py<PyAny>>;

/// An asyncio awaitable with an atomic status, a single-assignment outcome, and loop-owned callbacks.
#[pyclass(module = "paiot._core", weakref)]
pub(crate) struct Future {
    loop_: Py<PyAny>,
    state: AtomicU8,
    outcome: OnceLock<Outcome>,
    callbacks: Mutex<Vec<Py<PyTuple>>>,
    cancel_message: OnceLock<Option<Py<PyAny>>>,
    blocking: AtomicBool,
}

impl Future {
    /// Creates a pending future bound to the supplied event loop.
    pub(crate) fn new(loop_: Py<PyAny>) -> Self {
        Self {
            loop_,
            state: AtomicU8::new(PENDING),
            outcome: OnceLock::new(),
            callbacks: Mutex::default(),
            cancel_message: OnceLock::new(),
            blocking: AtomicBool::new(false),
        }
    }

    /// Claims the pending future and returns whether this writer can publish its outcome.
    fn begin_publish(&self) -> bool {
        self.state
            .compare_exchange(PENDING, PUBLISHING, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Publishes the callable's result under the GIL if the future is still pending.
    pub(crate) fn finish(&self, py: Python<'_>, result: PyResult<Py<PyAny>>) {
        let outcome = result.map_err(|mut error| {
            if error.is_instance_of::<PyStopIteration>(py) {
                let wrapped = PyRuntimeError::new_err("executor callable raised StopIteration");
                wrapped.set_cause(py, Some(error));
                error = wrapped;
            }
            error.into_value(py).into_any()
        });
        if self.begin_publish() {
            let stored = self.outcome.set(outcome);
            debug_assert!(stored.is_ok());
            self.state.store(FINISHED, Ordering::Release);
        }
    }

    /// Schedules this future's registered callbacks on its event loop.
    pub(crate) fn dispatch(future: &Bound<'_, Self>) -> PyResult<()> {
        let this = future.borrow();
        let callbacks = mem::take(&mut *this.callbacks.lock().unwrap());
        if callbacks.is_empty() {
            return Ok(());
        }
        let py = future.py();
        for callback in callbacks {
            this.schedule(future, callback.bind(py))?;
        }
        Ok(())
    }

    /// Schedules one registration using the callback and context stored in its tuple.
    fn schedule(
        &self,
        future: &Bound<'_, Self>,
        registration: &Bound<'_, PyTuple>,
    ) -> PyResult<()> {
        let py = future.py();
        let names = CONTEXT_KEYWORDS.get_or_try_init(py, || {
            PyTuple::new(py, [pyo3::intern!(py, "context")]).map(Bound::unbind)
        })?;
        let callback = registration.get_borrowed_item(0)?;
        let context = registration.get_borrowed_item(1)?;
        let args = [
            self.loop_.as_ptr(),
            callback.as_ptr(),
            future.as_ptr(),
            context.as_ptr(),
        ];
        let method = pyo3::intern!(py, "call_soon");
        // SAFETY: the receiver, two positional arguments, and one keyword value
        // stay alive for the call. Vectorcall returns a new reference or a Python error.
        unsafe {
            let result =
                ffi::PyObject_VectorcallMethod(method.as_ptr(), args.as_ptr(), 3, names.as_ptr());
            Bound::from_owned_ptr_or_err(py, result)?;
        }
        Ok(())
    }

    /// Returns the published outcome or the appropriate asyncio state error.
    fn get_outcome(&self, py: Python<'_>) -> PyResult<&Outcome> {
        match self.state.load(Ordering::Acquire) {
            FINISHED => {
                if let Some(outcome) = self.outcome.get() {
                    return Ok(outcome);
                }
            }
            CANCELLED => {
                return Err(PyErr::from_value(
                    self._make_cancelled_error(py)?.into_bound(py),
                ))
            }
            _ => {}
        }
        let class = py.import("asyncio")?.getattr("InvalidStateError")?;
        Err(PyErr::from_value(class))
    }
}

#[pymethods]
impl Future {
    /// Returns whether the callable has completed or the future was cancelled.
    fn done(&self) -> bool {
        matches!(self.state.load(Ordering::Acquire), FINISHED | CANCELLED)
    }

    /// Returns whether the future was cancelled.
    pub(crate) fn cancelled(&self) -> bool {
        self.state.load(Ordering::Acquire) == CANCELLED
    }

    /// Cancels a pending future with an optional message and reports whether it changed state.
    #[pyo3(signature = (msg=None))]
    pub(crate) fn cancel(this: &Bound<'_, Self>, msg: Option<Py<PyAny>>) -> PyResult<bool> {
        let future = this.borrow();
        if !future.begin_publish() {
            return Ok(false);
        }
        let stored = future.cancel_message.set(msg);
        debug_assert!(stored.is_ok());
        future.state.store(CANCELLED, Ordering::Release);
        Self::dispatch(this)?;
        Ok(true)
    }

    /// Returns a cancellation exception with the stored optional message.
    fn _make_cancelled_error(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let class = py.import("asyncio")?.getattr("CancelledError")?;
        let instance = match self.cancel_message.get().and_then(Option::as_ref) {
            Some(msg) => class.call1((msg,))?,
            None => class.call0()?,
        };
        Ok(instance.unbind())
    }

    /// Returns the callable's value or raises its exception.
    fn result(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self.get_outcome(py)? {
            Ok(value) => Ok(value.clone_ref(py)),
            Err(error) => Err(PyErr::from_value(error.bind(py).clone())),
        }
    }

    /// Returns the callable's exception, or None after successful completion.
    fn exception(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        Ok(self
            .get_outcome(py)?
            .as_ref()
            .err()
            .map(|err| err.clone_ref(py)))
    }

    /// Returns the event loop that owns this future.
    fn get_loop(&self, py: Python<'_>) -> Py<PyAny> {
        self.loop_.clone_ref(py)
    }

    /// Registers a callback together with its explicit or current context.
    #[pyo3(signature = (callback, *, context=None))]
    fn add_done_callback(
        this: &Bound<'_, Self>,
        callback: Py<PyAny>,
        context: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let py = this.py();
        let context = match context {
            Some(context) => context,
            None => {
                let copy_context = COPY_CONTEXT.get_or_try_init(py, || {
                    py.import("contextvars")?
                        .getattr("copy_context")
                        .map(Bound::unbind)
                })?;
                copy_context.call0(py)?
            }
        };
        let entry = PyTuple::new(py, [callback, context])?;
        let future = this.borrow();
        {
            let mut callbacks = future.callbacks.lock().unwrap();
            if !future.done() {
                callbacks.push(entry.unbind());
                return Ok(());
            }
        }
        Self::dispatch(this)?;
        future.schedule(this, &entry)
    }

    /// Removes pending registrations equal to the supplied callback and returns their count.
    fn remove_done_callback(&self, py: Python<'_>, callback: &Bound<'_, PyAny>) -> PyResult<usize> {
        // Equality may execute Python and reenter this future, so compare a snapshot.
        let snapshot = self
            .callbacks
            .lock()
            .unwrap()
            .iter()
            .map(|entry| entry.clone_ref(py))
            .collect::<Vec<_>>();
        let mut matches = HashSet::new();
        for entry in &snapshot {
            let registered = entry.bind(py).get_item(0)?;
            if registered.is(callback) || registered.eq(callback)? {
                matches.insert(entry.as_ptr());
            }
        }
        let mut callbacks = self.callbacks.lock().unwrap();
        let before = callbacks.len();
        callbacks.retain(|entry| !matches.contains(&entry.as_ptr()));
        Ok(before - callbacks.len())
    }

    /// Returns the asyncio marker used to recognize an await on this future.
    #[getter]
    fn _asyncio_future_blocking(&self) -> bool {
        self.blocking.load(Ordering::Relaxed)
    }

    /// Updates the asyncio marker consumed by the event-loop task.
    #[setter(_asyncio_future_blocking)]
    fn set_asyncio_future_blocking(&self, blocking: bool) {
        self.blocking.store(blocking, Ordering::Relaxed);
    }

    /// Returns an independent await iterator over this future.
    fn __await__(this: Py<Self>) -> Await {
        Await { future: Some(this) }
    }

    /// Visits Python references held by this future for cyclic garbage collection.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.loop_)?;
        if let Some(Ok(value) | Err(value)) = self.outcome.get() {
            visit.call(value)?;
        }
        if let Some(message) = self.cancel_message.get() {
            visit.call(message)?;
        }
        for entry in self.callbacks.lock().unwrap().iter() {
            visit.call(entry)?;
        }
        Ok(())
    }

    /// Releases the future's result, cancellation message and callback references during collection.
    fn __clear__(&mut self) {
        self.outcome.take();
        self.cancel_message.take();
        self.callbacks.get_mut().unwrap().clear();
    }
}

/// Drives one await, holding the future until the iterator is exhausted or discarded.
#[pyclass]
struct Await {
    future: Option<Py<Future>>,
}

#[pymethods]
impl Await {
    /// Returns this await iterator.
    fn __iter__(this: PyRef<'_, Self>) -> PyRef<'_, Self> {
        this
    }

    /// Yields a pending future to asyncio or returns its value through StopIteration.
    fn __next__(mut this: PyRefMut<'_, Self>) -> PyResult<Option<Py<Future>>> {
        let py = this.py();
        let Some(reference) = &this.future else {
            return Ok(None);
        };
        let future = reference.borrow(py);
        if future.done() {
            let result = future.result(py);
            drop(future);
            this.future.take();
            return Err(PyStopIteration::new_err((result?,)));
        }
        if future.blocking.swap(true, Ordering::Relaxed) {
            return Err(PyRuntimeError::new_err("await wasn't used with future"));
        }
        Ok(Some(reference.clone_ref(py)))
    }

    /// Visits the referenced future so an awaiting task can be cyclically collected.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.future)
    }
}

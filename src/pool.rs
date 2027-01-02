use std::collections::VecDeque;
use std::io;
use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

use crate::eventfd::EventFd;
use crate::future::Future;

/// Input for one positional call or an iterable of arguments for unary calls.
enum JobInput {
    Single(Py<PyTuple>),
    Many(Py<PyAny>),
}

/// An executor submission with its Python callable, input and destination future.
struct Job {
    callable: Py<PyAny>,
    input: JobInput,
    future: Py<Future>,
}

impl Job {
    /// Calls the Python function with this job's input and returns its result or the first error.
    fn call(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let callable = self.callable.bind(py);
        match &self.input {
            JobInput::Single(args) => callable.call1(args.bind(py)).map(Bound::unbind),
            JobInput::Many(items) => {
                let results = PyList::empty(py);
                for item in items.bind(py).try_iter()? {
                    results.append(callable.call1((item?,))?)?;
                }
                Ok(results.into_any().unbind())
            }
        }
    }
}

/// The work queue state, protected by the pool's mutex.
#[derive(Default)]
struct Queue {
    jobs: VecDeque<Job>,
    closed: bool,
}

/// Buffers ready Future objects and optionally signals an eventfd.
struct Completions {
    ready: AtomicBool,
    futures: Mutex<Vec<Py<Future>>>,
    eventfd: Option<EventFd>,
}

impl Completions {
    /// Creates a completion queue with an optional descriptor for notifications.
    fn new(eventfd: bool) -> PyResult<Self> {
        Ok(Self {
            ready: AtomicBool::new(false),
            futures: Mutex::default(),
            eventfd: eventfd.then(EventFd::new).transpose()?,
        })
    }

    /// Enqueues a finished future and signals only the transition from an empty batch.
    fn push(&self, future: Py<Future>) {
        let mut batch = self.futures.lock().unwrap();
        let was_empty = batch.is_empty();
        batch.push(future);
        if was_empty {
            self.ready.store(true, Ordering::Release);
            if let Some(fd) = &self.eventfd {
                fd.access(true).expect("could not signal executor eventfd");
            }
        }
    }

    /// Takes the ready batch, clearing the readiness flag and the optional eventfd counter.
    fn take(&self) -> io::Result<Vec<Py<Future>>> {
        if !self.ready.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }
        let mut batch = self.futures.lock().unwrap();
        if let Some(fd) = &self.eventfd {
            fd.access(false)?;
        }
        self.ready.store(false, Ordering::Release);
        Ok(mem::take(&mut *batch))
    }
}

/// Shared work queue and condition variable, with a queue for completed jobs.
struct Shared {
    queue: Mutex<Queue>,
    work_available: Condvar,
    completed: Completions,
}

impl Shared {
    /// Waits for the next job, returning None once the closed work queue is empty.
    fn next_job(&self) -> Option<Job> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            if let Some(job) = queue.jobs.pop_front() {
                return Some(job);
            }
            if queue.closed {
                return None;
            }
            queue = self.work_available.wait(queue).unwrap();
        }
    }

    /// Stops accepting jobs, wakes idle workers and optionally returns queued jobs to cancel.
    fn close(&self, cancel_futures: bool) -> VecDeque<Job> {
        let mut queue = self.queue.lock().unwrap();
        queue.closed = true;
        self.work_available.notify_all();
        if cancel_futures {
            mem::take(&mut queue.jobs)
        } else {
            VecDeque::new()
        }
    }
}

/// Owns the Rust worker handles and the shared submission and completion state.
#[pyclass(module = "paiot._core")]
pub(crate) struct NativePool {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
}

/// Runs Python jobs on one attached thread state, detaching from the GIL while waiting for work.
fn worker(shared: Arc<Shared>) {
    Python::attach(|py| {
        let mut completed = None;
        while let Some(job) = py.detach(|| {
            if let Some(future) = completed.take() {
                shared.completed.push(future);
            }
            shared.next_job()
        }) {
            completed = Python::attach(|py| {
                let state = job.future.borrow(py);
                if !state.cancelled() {
                    state.finish(py, job.call(py));
                }
                drop(state);
                Some(job.future)
            });
        }
    });
}

/// Joins every worker without holding the GIL and reports any worker panic.
fn join_workers(py: Python<'_>, workers: Vec<JoinHandle<()>>) -> PyResult<()> {
    let failed = py.detach(|| {
        let mut failed = false;
        for worker in workers {
            failed |= worker.join().is_err();
        }
        failed
    });
    if failed {
        return Err(PyRuntimeError::new_err("an executor worker panicked"));
    }
    Ok(())
}

#[pymethods]
impl NativePool {
    /// Starts a pool with the requested worker count and completion notification mode.
    #[new]
    fn new(py: Python<'_>, max_workers: usize, eventfd: bool) -> PyResult<Self> {
        if max_workers == 0 {
            return Err(PyValueError::new_err("max_workers must be positive"));
        }
        let shared = Arc::new(Shared {
            queue: Mutex::default(),
            work_available: Condvar::new(),
            completed: Completions::new(eventfd)?,
        });
        let mut workers = Vec::new();
        for index in 0..max_workers {
            let state = Arc::clone(&shared);
            match thread::Builder::new()
                .name(format!("paiot-{index}"))
                .spawn(move || worker(state))
            {
                Ok(handle) => workers.push(handle),
                Err(error) => {
                    shared.close(false);
                    join_workers(py, workers)?;
                    return Err(error.into());
                }
            }
        }
        Ok(Self { shared, workers })
    }

    /// Returns the completion descriptor, or None in polling mode.
    fn fileno(&self) -> Option<i32> {
        self.shared.completed.eventfd.as_ref().map(EventFd::fileno)
    }

    /// Submits a single call or a batch and returns a future bound to the supplied event loop.
    #[pyo3(signature = (loop_, callable, args, many = false))]
    fn submit(
        &self,
        py: Python<'_>,
        loop_: Py<PyAny>,
        callable: Py<PyAny>,
        args: Bound<'_, PyAny>,
        many: bool,
    ) -> PyResult<Py<Future>> {
        if !callable.bind(py).is_callable() {
            return Err(PyTypeError::new_err("executor requires a callable"));
        }
        let input = if many {
            JobInput::Many(args.unbind())
        } else {
            JobInput::Single(args.cast_into::<PyTuple>()?.unbind())
        };
        let future = Py::new(py, Future::new(loop_))?;
        let mut queue = self.shared.queue.lock().unwrap();
        if queue.closed {
            return Err(PyRuntimeError::new_err(
                "cannot schedule work after shutdown",
            ));
        }
        queue.jobs.push_back(Job {
            callable,
            input,
            future: future.clone_ref(py),
        });
        self.shared.work_available.notify_one();
        Ok(future)
    }

    /// Dispatches a completion batch on its event loop and returns the number of drained jobs.
    fn drain(&self, py: Python<'_>) -> PyResult<usize> {
        let batch = self.shared.completed.take()?;
        let count = batch.len();
        for future in batch {
            Future::dispatch(future.bind(py))?;
        }
        Ok(count)
    }

    /// Closes submissions, optionally cancels queued jobs, and joins the workers.
    fn shutdown(&mut self, py: Python<'_>, cancel_futures: bool) -> PyResult<()> {
        let mut result = Ok(());
        for job in self.shared.close(cancel_futures) {
            if let Err(error) = Future::cancel(job.future.bind(py), None) {
                result = Err(error);
            }
        }
        join_workers(py, mem::take(&mut self.workers))?;
        result
    }
}

impl Drop for NativePool {
    /// Closes the work queue if Python releases the native pool during setup or teardown.
    fn drop(&mut self) {
        self.shared.close(false);
    }
}

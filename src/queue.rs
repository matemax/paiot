use std::collections::VecDeque;
use std::mem;

use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyList, PyType};
use pyo3::{PyTraverseError, PyVisit};

create_exception!(
    paiot,
    QueueShutDown,
    PyException,
    "The queue has been shut down."
);

const GETTER: usize = 0;
const PUTTER: usize = 1;
const JOINER: usize = 2;

type Objects = VecDeque<Py<PyAny>>;

static QUEUE_EMPTY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static QUEUE_FULL: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static QUEUE_SHUT_DOWN: PyOnceLock<Py<PyType>> = PyOnceLock::new();

/// Registers the queue core and exports the asyncio exception classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    let asyncio = py.import("asyncio")?;
    let empty = QUEUE_EMPTY.get_or_try_init(py, || {
        Ok::<_, PyErr>(asyncio.getattr("QueueEmpty")?.cast_into()?.unbind())
    })?;
    let full = QUEUE_FULL.get_or_try_init(py, || {
        Ok::<_, PyErr>(asyncio.getattr("QueueFull")?.cast_into()?.unbind())
    })?;
    let shut_down = QUEUE_SHUT_DOWN.get_or_try_init(py, || -> PyResult<_> {
        if let Ok(exception) = asyncio.getattr("QueueShutDown") {
            Ok(exception.cast_into()?.unbind())
        } else {
            Ok(py.get_type::<QueueShutDown>().unbind())
        }
    })?;
    module.add_class::<QueueCore>()?;
    module.add("QueueEmpty", empty)?;
    module.add("QueueFull", full)?;
    module.add("QueueShutDown", shut_down)?;
    Ok(())
}

/// Creates a fresh instance of a queue exception registered during module initialization.
fn queue_error(py: Python<'_>, exception: &PyOnceLock<Py<PyType>>) -> PyErr {
    PyErr::from_type(exception.get(py).unwrap().bind(py).clone(), ())
}

/// Holds one event loop's FIFO data, waiter queues and unfinished task count.
#[pyclass(name = "_QueueCore", module = "paiot._core", subclass)]
struct QueueCore {
    items: Objects,
    waiters: [Objects; 3],
    maxsize: isize,
    unfinished: usize,
    shutdown: bool,
}

impl QueueCore {
    /// Returns whether a getter, putter or joiner still needs to wait.
    fn should_wait(&self, kind: usize) -> PyResult<bool> {
        match kind {
            GETTER => Ok(self.items.is_empty() && !self.shutdown),
            PUTTER => Ok(self.full() && !self.shutdown),
            JOINER => Ok(self.unfinished > 0),
            _ => Err(PyValueError::new_err("invalid queue waiter kind")),
        }
    }

    /// Signals up to count of the oldest live waiters of the given kind.
    fn wake_up_to(this: &Bound<'_, Self>, kind: usize, mut count: usize) -> PyResult<()> {
        while count > 0 {
            let waiter = this.borrow_mut().waiters[kind].pop_front();
            let Some(waiter) = waiter else {
                return Ok(());
            };
            count -= usize::from(wake(waiter.bind(this.py()))?);
        }
        Ok(())
    }

    /// Tries to remove the oldest item and wakes a putter if this freed a slot.
    fn pop(this: &Bound<'_, Self>) -> PyResult<Option<Py<PyAny>>> {
        let (item, waiting) = {
            let mut queue = this.borrow_mut();
            let Some(item) = queue.items.pop_front() else {
                if queue.shutdown {
                    return Err(queue_error(this.py(), &QUEUE_SHUT_DOWN));
                }
                return Ok(None);
            };
            (item, !queue.waiters[PUTTER].is_empty())
        };
        if waiting {
            Self::wake_up_to(this, PUTTER, 1)?;
        }
        Ok(Some(item))
    }
}

/// Signals one pending Future and returns whether a wakeup was scheduled.
fn wake(waiter: &Bound<'_, PyAny>) -> PyResult<bool> {
    if waiter.call_method0("done")?.is_truthy()? {
        return Ok(false);
    }
    waiter.call_method1("set_result", (waiter.py().None(),))?;
    Ok(true)
}

/// Signals every pending Future in the supplied batch.
fn wake_all(py: Python<'_>, waiters: Objects) -> PyResult<()> {
    for waiter in waiters {
        wake(waiter.bind(py))?;
    }
    Ok(())
}

#[pymethods]
impl QueueCore {
    /// Creates an empty FIFO with the given capacity, or no limit if maxsize is nonpositive.
    #[new]
    #[pyo3(signature = (maxsize=0))]
    fn new(maxsize: isize) -> Self {
        Self {
            items: Objects::new(),
            waiters: Default::default(),
            maxsize,
            unfinished: 0,
            shutdown: false,
        }
    }

    /// Returns the configured capacity.
    #[getter]
    fn maxsize(&self) -> isize {
        self.maxsize
    }

    /// Returns the number of items ready for retrieval.
    fn qsize(&self) -> usize {
        self.items.len()
    }

    /// Returns whether the queue contains no items.
    fn empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Returns whether the configured positive capacity has been filled.
    fn full(&self) -> bool {
        self.maxsize > 0 && self.items.len() >= self.maxsize as usize
    }

    /// Enqueues an item immediately or raises QueueFull or QueueShutDown.
    fn put_nowait(this: &Bound<'_, Self>, item: Py<PyAny>) -> PyResult<()> {
        if Self::_try_put(this, item)? {
            return Ok(());
        }
        Err(queue_error(this.py(), &QUEUE_FULL))
    }

    /// Tries to enqueue an item immediately and returns false when the queue is full.
    fn _try_put(this: &Bound<'_, Self>, item: Py<PyAny>) -> PyResult<bool> {
        let waiting = {
            let mut queue = this.borrow_mut();
            if queue.shutdown {
                return Err(queue_error(this.py(), &QUEUE_SHUT_DOWN));
            }
            if queue.full() {
                return Ok(false);
            }
            queue.items.push_back(item);
            queue.unfinished += 1;
            !queue.waiters[GETTER].is_empty()
        };
        if waiting {
            Self::wake_up_to(this, GETTER, 1)?;
        }
        Ok(true)
    }

    /// Removes and returns the oldest item immediately or raises QueueEmpty or QueueShutDown.
    fn get_nowait(this: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Self::pop(this)?.ok_or_else(|| queue_error(this.py(), &QUEUE_EMPTY))
    }

    /// Tries to pop one item and wraps it in a tuple to distinguish a queued None from an empty queue.
    fn _try_get(this: &Bound<'_, Self>) -> PyResult<Option<(Py<PyAny>,)>> {
        Ok(Self::pop(this)?.map(|item| (item,)))
    }

    /// Removes up to n ready items, or returns None when the open queue is empty.
    fn _try_get_many(this: &Bound<'_, Self>, n: isize) -> PyResult<Option<Py<PyList>>> {
        if n <= 0 {
            return Err(PyValueError::new_err("n must be positive"));
        }
        let (items, waiting) = {
            let mut queue = this.borrow_mut();
            let count = queue.items.len().min(n as usize);
            if count == 0 {
                if queue.shutdown {
                    return Err(queue_error(this.py(), &QUEUE_SHUT_DOWN));
                }
                return Ok(None);
            }
            let items = queue.items.drain(..count).collect::<Vec<_>>();
            (items, !queue.waiters[PUTTER].is_empty())
        };
        let count = items.len();
        let list = PyList::new(this.py(), items)?.unbind();
        if waiting {
            Self::wake_up_to(this, PUTTER, count)?;
        }
        Ok(Some(list))
    }

    /// Marks one previously enqueued item complete and wakes joiners after the last completion.
    fn task_done(this: &Bound<'_, Self>) -> PyResult<()> {
        let joiners = {
            let mut queue = this.borrow_mut();
            if queue.unfinished == 0 {
                return Err(PyValueError::new_err("task_done() called too many times"));
            }
            queue.unfinished -= 1;
            if queue.unfinished != 0 || queue.waiters[JOINER].is_empty() {
                return Ok(());
            }
            mem::take(&mut queue.waiters[JOINER])
        };
        wake_all(this.py(), joiners)
    }

    /// Rejects new items, optionally discards queued items, and wakes affected waiters.
    #[pyo3(signature = (immediate=false))]
    fn shutdown(this: &Bound<'_, Self>, immediate: bool) -> PyResult<()> {
        let (items, getters, putters, joiners) = {
            let mut queue = this.borrow_mut();
            queue.shutdown = true;
            let items = if immediate {
                mem::take(&mut queue.items)
            } else {
                Objects::new()
            };
            queue.unfinished = queue.unfinished.saturating_sub(items.len());
            let getters = mem::take(&mut queue.waiters[GETTER]);
            let putters = mem::take(&mut queue.waiters[PUTTER]);
            let joiners = if queue.unfinished == 0 {
                mem::take(&mut queue.waiters[JOINER])
            } else {
                Objects::new()
            };
            (items, getters, putters, joiners)
        };
        drop(items);
        let py = this.py();
        wake_all(py, getters)?;
        wake_all(py, putters)?;
        wake_all(py, joiners)
    }

    /// Returns whether there are items that have not yet been marked complete.
    fn _has_unfinished(&self) -> bool {
        self.unfinished > 0
    }

    /// Registers the supplied Future if the operation of this kind would still wait.
    fn _add_waiter(&mut self, kind: usize, waiter: Py<PyAny>) -> PyResult<bool> {
        if !self.should_wait(kind)? {
            return Ok(false);
        }
        self.waiters[kind].push_back(waiter);
        Ok(true)
    }

    /// Removes a cancelled waiter and transfers any consumed wakeup to the next eligible waiter.
    fn _cancel_waiter(
        this: &Bound<'_, Self>,
        kind: usize,
        waiter: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        waiter.call_method0("cancel")?;
        let should_wait = {
            let mut queue = this.borrow_mut();
            let should_wait = queue.should_wait(kind)?;
            let waiters = &mut queue.waiters[kind];
            if let Some(position) = waiters
                .iter()
                .position(|entry| entry.as_ptr() == waiter.as_ptr())
            {
                waiters.remove(position);
            }
            should_wait
        };
        if kind != JOINER && !should_wait && !waiter.call_method0("cancelled")?.is_truthy()? {
            Self::wake_up_to(this, kind, 1)?;
        }
        Ok(())
    }

    /// Visits queued items and waiter Futures so the garbage collector can detect cycles.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for object in self.items.iter().chain(self.waiters.iter().flatten()) {
            visit.call(object)?;
        }
        Ok(())
    }

    /// Releases the queue's references during garbage collection.
    fn __clear__(&mut self) {
        self.items.clear();
        for waiters in &mut self.waiters {
            waiters.clear();
        }
    }
}

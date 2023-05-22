use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

/// A bounded MPMC queue backed by `Mutex<VecDeque<T>>` and two `Condvar`s.
///
/// This is the baseline for benchmarks. Under high contention every push and
/// pop serialises through the mutex, causing throughput to collapse — the
/// comparison with [`crate::MpmcQueue`] demonstrates the value of the
/// lock-free design.
pub struct MutexQueue<T> {
    capacity: usize,
    inner: Mutex<VecDeque<T>>,
    not_full: Condvar,
    not_empty: Condvar,
}

impl<T> MutexQueue<T> {
    pub fn new(capacity: usize) -> Self {
        MutexQueue {
            capacity,
            inner: Mutex::new(VecDeque::with_capacity(capacity)),
            not_full: Condvar::new(),
            not_empty: Condvar::new(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Pushes `value`, blocking if the queue is full.
    pub fn push(&self, value: T) -> Result<(), T> {
        let mut guard = self.inner.lock().unwrap();
        while guard.len() >= self.capacity {
            guard = self.not_full.wait(guard).unwrap();
        }
        guard.push_back(value);
        self.not_empty.notify_one();
        Ok(())
    }

    /// Attempts to push without blocking. Returns `Err(value)` if full.
    pub fn try_push(&self, value: T) -> Result<(), T> {
        let mut guard = self.inner.lock().unwrap();
        if guard.len() >= self.capacity {
            return Err(value);
        }
        guard.push_back(value);
        self.not_empty.notify_one();
        Ok(())
    }

    /// Pops a value, blocking if the queue is empty.
    pub fn pop(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();
        while guard.is_empty() {
            guard = self.not_empty.wait(guard).unwrap();
        }
        let value = guard.pop_front().unwrap();
        self.not_full.notify_one();
        Some(value)
    }

    /// Attempts to pop without blocking. Returns `None` if empty.
    pub fn try_pop(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();
        if let Some(value) = guard.pop_front() {
            self.not_full.notify_one();
            Some(value)
        } else {
            None
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.lock().unwrap().is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.inner.lock().unwrap().len() >= self.capacity
    }
}

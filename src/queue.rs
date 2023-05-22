use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;

// Each slot tracks its own generation via `sequence`.
// Empty: sequence == index (ready for the next producer at ticket `index`).
// Full:  sequence == index + 1 (ready for the consumer).
// After a pop, sequence advances by `capacity` so the same slot is reusable
// next round without any CAS — that's the whole trick.
struct Slot<T> {
    sequence: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

/// Bounded MPMC queue — Vyukov ticket algorithm.
///
/// Producers and consumers each claim slots via `fetch_add` on separate counters.
/// `tail` and `head` are cache-padded so a push never invalidates the consumer's
/// cache line. Capacity must be a power of two (≥ 2); `new` panics otherwise.
pub struct MpmcQueue<T> {
    buffer: Box<[Slot<T>]>,
    mask: usize,
    capacity: usize,
    tail: CachePadded<AtomicUsize>, // producers
    head: CachePadded<AtomicUsize>, // consumers
}

// SAFETY: sequence-number protocol ensures exclusive per-slot access at all times.
unsafe impl<T: Send> Send for MpmcQueue<T> {}
unsafe impl<T: Send> Sync for MpmcQueue<T> {}

impl<T> MpmcQueue<T> {
    /// Panics if `capacity` is not a power of two ≥ 2.
    pub fn new(capacity: usize) -> Self {
        assert!(
            capacity >= 2 && capacity.is_power_of_two(),
            "capacity must be a power of two >= 2, got {}",
            capacity
        );
        let buffer = (0..capacity)
            .map(|i| Slot {
                sequence: AtomicUsize::new(i), // seq == index → slot is empty
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();

        MpmcQueue {
            buffer,
            mask: capacity - 1,
            capacity,
            tail: CachePadded::new(AtomicUsize::new(0)),
            head: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Approximate — may be stale under concurrent access.
    #[inline]
    pub fn len(&self) -> usize {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Relaxed);
        tail.wrapping_sub(head).min(self.capacity)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        self.len() >= self.capacity
    }

    /// Enqueue `value`, spinning until a slot is free.
    pub fn push(&self, value: T) -> Result<(), T> {
        let pos = self.tail.fetch_add(1, Ordering::Relaxed);
        let slot = &self.buffer[pos & self.mask];

        // Spin until seq == pos (slot is empty and ours).
        // If seq < pos the queue is full; a consumer will free it shortly.
        // spin_loop() emits PAUSE/YIELD — keeps the bus quiet while we wait.
        // yield_now() is deliberately avoided: sched_yield parks for a full
        // OS timeslice (~100 µs on macOS), killing SPSC throughput by ~7×.
        loop {
            let seq = slot.sequence.load(Ordering::Acquire);
            if seq == pos {
                break;
            }
            std::hint::spin_loop();
        }

        // SAFETY: unique `pos` from fetch_add; Acquire above syncs with consumer's Release.
        unsafe { (*slot.value.get()).write(value); }

        slot.sequence.store(pos.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Dequeue a value, spinning until one is available.
    pub fn pop(&self) -> Option<T> {
        let pos = self.head.fetch_add(1, Ordering::Relaxed);
        let slot = &self.buffer[pos & self.mask];
        let expected = pos.wrapping_add(1);

        // Spin until seq == pos+1 (producer has finished writing).
        loop {
            let seq = slot.sequence.load(Ordering::Acquire);
            if seq == expected {
                break;
            }
            std::hint::spin_loop();
        }

        // SAFETY: unique `pos`; Acquire above provides happens-before with producer's Release.
        let value = unsafe { (*slot.value.get()).assume_init_read() };

        slot.sequence
            .store(pos.wrapping_add(self.capacity), Ordering::Release);
        Some(value)
    }

    #[inline]
    pub fn try_push(&self, value: T) -> Result<(), T> {
        self.push(value)
    }

    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        self.pop()
    }
}

impl<T> Drop for MpmcQueue<T> {
    fn drop(&mut self) {
        // SAFETY: &mut self — no concurrent access possible.
        // Drop every item in [head, tail) that is actually full (seq == pos+1).
        let head = *self.head.get_mut();
        let tail = *self.tail.get_mut();
        let mut pos = head;
        while pos != tail {
            let slot = &self.buffer[pos & self.mask];
            if slot.sequence.load(Ordering::Relaxed) == pos.wrapping_add(1) {
                unsafe { (*slot.value.get()).assume_init_drop() }
            }
            pos = pos.wrapping_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    #[should_panic]
    fn zero_capacity_panics() {
        MpmcQueue::<u32>::new(0);
    }

    #[test]
    #[should_panic]
    fn one_capacity_panics() {
        MpmcQueue::<u32>::new(1);
    }

    #[test]
    #[should_panic]
    fn non_power_of_two_panics() {
        MpmcQueue::<u32>::new(3);
    }

    #[test]
    fn single_threaded_roundtrip() {
        let q = MpmcQueue::new(4);
        q.push(10u32).unwrap();
        q.push(20u32).unwrap();
        assert_eq!(q.pop(), Some(10));
        assert_eq!(q.pop(), Some(20));
    }

    #[test]
    fn fifo_ordering_single_thread() {
        let q = MpmcQueue::new(8);
        for i in 0u32..8 {
            q.push(i).unwrap();
        }
        for i in 0u32..8 {
            assert_eq!(q.pop(), Some(i));
        }
    }

    #[test]
    fn len_capacity_empty_full() {
        let q = MpmcQueue::<u32>::new(4);
        assert_eq!(q.capacity(), 4);
        assert_eq!(q.len(), 0);
        assert!(q.is_empty());
        assert!(!q.is_full());

        q.push(1).unwrap();
        assert_eq!(q.len(), 1);
        assert!(!q.is_empty());

        q.push(2).unwrap();
        q.push(3).unwrap();
        q.push(4).unwrap();
        assert!(q.is_full());
    }

    #[test]
    fn wraps_around_correctly() {
        let q = MpmcQueue::new(4);
        for round in 0..2u32 {
            for i in 0u32..4 {
                q.push(round * 4 + i).unwrap();
            }
            for i in 0u32..4 {
                assert_eq!(q.pop(), Some(round * 4 + i));
            }
        }
    }

    #[test]
    fn drop_runs_item_destructors() {
        use std::sync::atomic::{AtomicUsize, Ordering as Ord};
        static DROPS: AtomicUsize = AtomicUsize::new(0);

        struct Counted;
        impl Drop for Counted {
            fn drop(&mut self) {
                DROPS.fetch_add(1, Ord::Relaxed);
            }
        }

        {
            let q = MpmcQueue::new(4);
            q.push(Counted).ok();
            q.push(Counted).ok();
        }
        assert_eq!(DROPS.load(Ord::Relaxed), 2);
    }

    #[test]
    fn multithreaded_spsc() {
        let q = Arc::new(MpmcQueue::new(16));
        let n = 50_000u64;

        let prod = {
            let q = Arc::clone(&q);
            thread::spawn(move || {
                for i in 0..n {
                    q.push(i).unwrap();
                }
            })
        };
        let cons = {
            let q = Arc::clone(&q);
            thread::spawn(move || {
                for expected in 0..n {
                    assert_eq!(q.pop(), Some(expected));
                }
            })
        };
        prod.join().unwrap();
        cons.join().unwrap();
    }

    #[test]
    fn multithreaded_mpmc_sum() {
        use std::sync::atomic::{AtomicU64, Ordering as Ord};

        let q = Arc::new(MpmcQueue::new(64));
        let sum = Arc::new(AtomicU64::new(0));
        let n_pairs = 4usize;
        let items = 10_000usize;

        let producers: Vec<_> = (0..n_pairs)
            .map(|_| {
                let q = Arc::clone(&q);
                thread::spawn(move || {
                    for i in 1u64..=(items as u64) {
                        q.push(i).unwrap();
                    }
                })
            })
            .collect();

        let consumers: Vec<_> = (0..n_pairs)
            .map(|_| {
                let q = Arc::clone(&q);
                let s = Arc::clone(&sum);
                thread::spawn(move || {
                    for _ in 0..items {
                        let v = q.pop().unwrap();
                        s.fetch_add(v, Ord::Relaxed);
                    }
                })
            })
            .collect();

        for t in producers {
            t.join().unwrap();
        }
        for t in consumers {
            t.join().unwrap();
        }

        // n_pairs producers each send 1..=items → triangular sum × n_pairs
        let expected = n_pairs as u64 * (items as u64 * (items as u64 + 1) / 2);
        assert_eq!(sum.load(Ord::Relaxed), expected);
    }
}

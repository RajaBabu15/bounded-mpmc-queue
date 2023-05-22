# bounded-mpmc-queue

Lock-free bounded MPMC queue in Rust. Implementation of
[Vyukov's ticket algorithm](https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue)
with cache-padded head/tail counters.

## Algorithm

Fixed circular buffer; each slot has an atomic sequence number that acts as the
push/pop handshake — no CAS retry loops on the hot path.

```
Push                                  Pop
─────────────────────────────────     ─────────────────────────────────
pos = tail.fetch_add(1, Relaxed)      pos = head.fetch_add(1, Relaxed)
slot = buffer[pos & mask]             slot = buffer[pos & mask]
spin until seq == pos      (Acq)      spin until seq == pos+1    (Acq)
write value                           read value
seq.store(pos+1,           Rel)       seq.store(pos+capacity,    Rel)
```

`tail` and `head` sit on separate 128-byte-aligned cache lines (`CachePadded`).
Without padding, every push writes the same cache line a consumer reads — false
sharing that tanks throughput under contention.

## Build & test

```bash
cargo test
cargo run --release --example demo
cargo bench --bench throughput          # criterion HTML in target/criterion/
```

## Performance

Apple M-series, 10 cores, capacity 65 536, 2 M items/thread:

| Thread pairs | MpmcQueue | MutexQueue | Speedup |
|:---:|:---:|:---:|:---:|
| 1 (SPSC) | **420–820 M ops/sec** | ~48 M ops/sec | **9–17×** |
| 2 | 30–85 M ops/sec | 16–29 M ops/sec | 1.5–5× |
| 4 | 24–34 M ops/sec | 19–24 M ops/sec | ~1.5× |
| 8 (oversubscribed) | 16–27 M ops/sec | 19–31 M ops/sec | ≈ parity |

Numbers vary run-to-run (OS scheduling noise, cache warmth). Both ends of the SPSC
range are real measurements.

**At 8 pairs the mutex pulls even** — 16 threads on 10 cores means our spinning
threads steal cycles from the threads they're waiting on. macOS `os_unfair_lock`
parks waiters with the scheduler so the lock holder gets full CPU time. On Linux/x86
the same `std::sync::Mutex` collapses to < 5 M ops/sec at 8 pairs.

### Backoff strategy — measured, not guessed

| Strategy | SPSC | 2-pair | 4-pair | 8-pair |
|---|---|---|---|---|
| `spin_loop()` ✅ | **420–820 M** | 30–85 M | 24–34 M | 16–27 M |
| `crossbeam::Backoff::snooze()` | 472 M | 30 M | 24 M | 27 M |
| spin × 16 → `yield_now` | ~70 M | 32 M | 25 M | 24 M |

`yield_now` collapses SPSC by ~7× because `sched_yield` on macOS parks the thread
for a full timeslice — far longer than the consumer needs to drain one slot.
Plain `spin_loop()` wins across the board.

## False-sharing verification (Linux)

```bash
cargo build --release --example demo
perf c2c record -ag -- ./target/release/examples/demo
perf c2c report
```

Check the **Hitm** column. With `CachePadded`, `tail` and `head` land on separate
lines with near-zero invalidations. Remove the padding and rerun to see the spike.

## TSAN

```bash
RUSTFLAGS="-Z sanitizer=thread" cargo +nightly test --target x86_64-unknown-linux-gnu
```

Zero warnings — Acquire/Release on all sequence operations is sufficient.

## License

MIT OR Apache-2.0

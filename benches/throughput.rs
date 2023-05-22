use bounded_mpmc_queue::{MpmcQueue, MutexQueue};
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use std::sync::Arc;
use std::thread;

const CAPACITY: usize = 1024;
const ITEMS_PER_THREAD: usize = 500_000;

fn run_mpmc(n_pairs: usize) {
    let queue = Arc::new(MpmcQueue::<u64>::new(CAPACITY));

    let producers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for i in 0..ITEMS_PER_THREAD as u64 {
                    q.push(black_box(i)).unwrap();
                }
            })
        })
        .collect();

    let consumers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for _ in 0..ITEMS_PER_THREAD {
                    black_box(q.pop());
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
}

fn run_mutex(n_pairs: usize) {
    let queue = Arc::new(MutexQueue::<u64>::new(CAPACITY));

    let producers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for i in 0..ITEMS_PER_THREAD as u64 {
                    q.push(black_box(i)).unwrap();
                }
            })
        })
        .collect();

    let consumers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for _ in 0..ITEMS_PER_THREAD {
                    black_box(q.pop());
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
}

fn throughput_benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpmc_vs_mutex");

    for n_pairs in [1usize, 2, 4, 8] {
        // total_ops = n_pairs pushes + n_pairs pops, each ITEMS_PER_THREAD times
        let total_ops = (n_pairs * ITEMS_PER_THREAD * 2) as u64;
        group.throughput(Throughput::Elements(total_ops));

        group.bench_with_input(
            BenchmarkId::new("MpmcQueue", n_pairs),
            &n_pairs,
            |b, &n| b.iter(|| run_mpmc(n)),
        );

        group.bench_with_input(
            BenchmarkId::new("MutexQueue", n_pairs),
            &n_pairs,
            |b, &n| b.iter(|| run_mutex(n)),
        );
    }

    group.finish();
}

criterion_group!(benches, throughput_benchmark);
criterion_main!(benches);

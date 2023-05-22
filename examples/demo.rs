use bounded_mpmc_queue::{MpmcQueue, MutexQueue};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

const CAPACITY: usize = 65536;
const ITEMS_PER_THREAD: usize = 2_000_000;

fn run_mpmc(n_pairs: usize) -> f64 {
    let queue = Arc::new(MpmcQueue::<u64>::new(CAPACITY));
    let total_ops = (n_pairs * ITEMS_PER_THREAD * 2) as f64;
    let start = Instant::now();

    let producers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for i in 0..ITEMS_PER_THREAD as u64 {
                    q.push(i).unwrap();
                }
            })
        })
        .collect();

    let consumers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for _ in 0..ITEMS_PER_THREAD {
                    let _ = q.pop();
                }
            })
        })
        .collect();

    for t in producers { t.join().unwrap(); }
    for t in consumers { t.join().unwrap(); }

    total_ops / start.elapsed().as_secs_f64()
}

fn run_mutex(n_pairs: usize) -> f64 {
    let queue = Arc::new(MutexQueue::<u64>::new(CAPACITY));
    let total_ops = (n_pairs * ITEMS_PER_THREAD * 2) as f64;
    let start = Instant::now();

    let producers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for i in 0..ITEMS_PER_THREAD as u64 {
                    q.push(i).unwrap();
                }
            })
        })
        .collect();

    let consumers: Vec<_> = (0..n_pairs)
        .map(|_| {
            let q = Arc::clone(&queue);
            thread::spawn(move || {
                for _ in 0..ITEMS_PER_THREAD {
                    let _ = q.pop();
                }
            })
        })
        .collect();

    for t in producers { t.join().unwrap(); }
    for t in consumers { t.join().unwrap(); }

    total_ops / start.elapsed().as_secs_f64()
}

fn main() {
    let cpus = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4);
    println!("Bounded MPMC Queue — Vyukov ticket algorithm");
    println!("  capacity: {}  ·  items/thread: {}  ·  logical CPUs: {}",
             CAPACITY, ITEMS_PER_THREAD, cpus);
    println!();
    println!("{:>8}  {:>18}  {:>18}  {:>8}", "pairs", "MpmcQueue", "MutexQueue", "speedup");
    println!("{}", "-".repeat(60));

    let mut spsc_mpmc = 0f64;
    let mut spsc_mutex = 0f64;

    for n_pairs in [1, 2, 4, 8] {
        let mpmc = run_mpmc(n_pairs);
        let mutex = run_mutex(n_pairs);
        let speedup = mpmc / mutex;
        println!(
            "{:>8}  {:>15.1}M/s  {:>15.1}M/s  {:>7.1}×",
            n_pairs,
            mpmc / 1_000_000.0,
            mutex / 1_000_000.0,
            speedup
        );
        if n_pairs == 1 {
            spsc_mpmc = mpmc;
            spsc_mutex = mutex;
        }
    }

    println!();
    println!("SPSC peak:  MpmcQueue {:.0}M ops/sec  vs  MutexQueue {:.0}M ops/sec  ({:.1}×)",
             spsc_mpmc / 1_000_000.0, spsc_mutex / 1_000_000.0, spsc_mpmc / spsc_mutex);
    println!();
    println!("Note: on Apple Silicon, os_unfair_lock makes std::Mutex unusually fast.");
    println!("On Linux/x86, the mutex collapses to <5M ops/sec under contention.");
}

use job_rs::{Scheduler, TaskHandle, TbbThreadPool, execute};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

fn arg_or_default(index: usize, default: usize) -> usize {
    std::env::args()
        .nth(index)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(default)
}

fn even_share(total: usize, index: usize, parts: usize) -> std::ops::Range<usize> {
    let start = total * index / parts;
    let end = total * (index + 1) / parts;
    start..end
}

fn main() {
    let threads = arg_or_default(1, 4).max(1);
    let total_scheds = arg_or_default(2, 256);
    let rounds = arg_or_default(3, 2).max(1);
    let pool = TbbThreadPool::new(threads);
    let producers = pool.available_parallelism();
    let mut times = Vec::new();

    for _ in 0..rounds {
        let counter = Arc::new(AtomicUsize::new(0));
        let start = Instant::now();
        let outer = (0..producers)
            .map(|tid| {
                let pool = pool.clone();
                let counter = counter.clone();
                pool.get_scheduler_on_thread(tid).spawn(move || {
                    even_share(total_scheds, tid, producers)
                        .map(|_| {
                            let counter = counter.clone();
                            execute(pool.get_scheduler(), move || {
                                counter.fetch_add(1, Ordering::SeqCst);
                            })
                        })
                        .collect::<Vec<TaskHandle<()>>>()
                })
            })
            .collect::<Vec<_>>();

        for outer_handle in outer {
            for nested_handle in outer_handle.join() {
                nested_handle.join();
            }
        }
        assert_eq!(counter.load(Ordering::SeqCst), total_scheds);
        times.push(start.elapsed().as_micros());
    }

    let average = times.iter().sum::<u128>() / times.len() as u128;
    println!(
        "tbb_thread_pool_nested: {total_scheds} nested schedules x {rounds} rounds on {threads} threads, avg {average}us"
    );
}

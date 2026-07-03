use job_rs::{Scheduler, StaticThreadPool, collect_sequence, schedule_all};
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
    let outer_pool = StaticThreadPool::new(threads);
    let nested_pool = StaticThreadPool::new(threads);
    let mut times = Vec::new();

    for _ in 0..rounds {
        let start = Instant::now();
        let outer = (0..threads)
            .map(|tid| {
                let nested_pool = nested_pool.clone();
                outer_pool.get_scheduler_on_thread(tid).spawn(move || {
                    collect_sequence(schedule_all(
                        nested_pool.scheduler(),
                        even_share(total_scheds, tid, threads),
                    ))
                    .expect("nested schedule_all failed")
                    .expect("nested schedule_all stopped")
                    .len()
                })
            })
            .collect::<Vec<_>>();
        let completed = outer.into_iter().map(|handle| handle.join()).sum::<usize>();

        assert_eq!(completed, total_scheds);
        times.push(start.elapsed().as_micros());
    }

    let average = times.iter().sum::<u128>() / times.len() as u128;
    println!(
        "static_thread_pool_bulk_enqueue_nested: {total_scheds} nested scheduled items x {rounds} rounds on {threads} workers, avg {average}us"
    );
}

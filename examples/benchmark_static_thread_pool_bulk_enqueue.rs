use job_rs::{StaticThreadPool, collect_sequence, schedule_all};
use std::thread;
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
    let pool = StaticThreadPool::new(threads);
    let mut times = Vec::new();

    for _ in 0..rounds {
        let start = Instant::now();
        let producers = (0..threads)
            .map(|tid| {
                let pool = pool.clone();
                thread::spawn(move || {
                    collect_sequence(schedule_all(
                        pool.scheduler(),
                        even_share(total_scheds, tid, threads),
                    ))
                    .expect("schedule_all failed")
                    .expect("schedule_all stopped")
                    .len()
                })
            })
            .collect::<Vec<_>>();
        let completed = producers
            .into_iter()
            .map(|producer| producer.join().expect("producer panicked"))
            .sum::<usize>();

        assert_eq!(completed, total_scheds);
        times.push(start.elapsed().as_micros());
    }

    let average = times.iter().sum::<u128>() / times.len() as u128;
    println!(
        "static_thread_pool_bulk_enqueue: {total_scheds} scheduled items x {rounds} rounds on {threads} producers, avg {average}us"
    );
}

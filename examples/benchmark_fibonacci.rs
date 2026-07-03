use job_rs::{
    AnySender, SenderExt, ThreadScheduler, get_parallel_scheduler, just, starts_on, sync_wait,
    when_all,
};
use std::convert::Infallible;
use std::time::Instant;

fn serial_fib(n: u64) -> u64 {
    if n < 2 {
        n
    } else {
        serial_fib(n - 1) + serial_fib(n - 2)
    }
}

fn fib_sender(cutoff: u64, n: u64, scheduler: ThreadScheduler) -> AnySender<u64, Infallible> {
    if n < 2 || n < cutoff {
        just(serial_fib(n)).boxed()
    } else {
        let left = starts_on(scheduler, fib_sender(cutoff, n - 1, scheduler));
        let right = starts_on(scheduler, fib_sender(cutoff, n - 2, scheduler));

        when_all((left, right)).then(|(a, b)| a + b).boxed()
    }
}

fn arg_or_default(index: usize, default: u64) -> u64 {
    std::env::args()
        .nth(index)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let cutoff = arg_or_default(1, 10);
    let n = arg_or_default(2, 16);
    let nruns = arg_or_default(3, 2).max(1);
    let warmup = usize::from(nruns > 1);
    let expected = serial_fib(n);
    let mut times = Vec::new();
    let mut result = 0;

    for _ in 0..nruns {
        let start = Instant::now();
        result = sync_wait(fib_sender(cutoff, n, get_parallel_scheduler()))
            .expect("fibonacci sender failed")
            .expect("fibonacci sender stopped");
        times.push(start.elapsed().as_millis());
    }

    assert_eq!(result, expected);
    let measured = &times[warmup..];
    let average = measured.iter().sum::<u128>() / measured.len() as u128;
    println!("Avg time: {average}ms. Result: {result}");
}

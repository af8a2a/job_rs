use job_rs::{Completion, MaxwellConfig, StaticThreadPool, run_maxwell_on_scheduler};

fn arg_or_default(index: usize, default: usize) -> usize {
    std::env::args()
        .nth(index)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let threads = arg_or_default(1, 4).max(1);
    let config = MaxwellConfig::new(arg_or_default(2, 32), arg_or_default(3, 8));
    let pool = StaticThreadPool::new(threads);
    let summary = match run_maxwell_on_scheduler(pool.get_scheduler(), config) {
        Completion::Value(summary) => summary,
        Completion::Error(never) => match never {},
        Completion::Stopped => panic!("thread-pool maxwell stopped"),
    };

    assert!(summary.ez_energy > 0.0);
    assert!(!summary.observed_gpu_context);
    println!(
        "CPU (thread pool): threads={threads} N={} iterations={} Ez={:.6e} H={:.6e}",
        summary.n, summary.iterations, summary.ez_energy, summary.h_energy
    );
}

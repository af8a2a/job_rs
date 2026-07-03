use job_rs::{Completion, MaxwellConfig, NvexecStreamContext, run_maxwell_on_scheduler};

fn arg_or_default(index: usize, default: usize) -> usize {
    std::env::args()
        .nth(index)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let streams = arg_or_default(1, 2).max(1);
    let config = MaxwellConfig::new(arg_or_default(2, 32), arg_or_default(3, 8));
    let stream = NvexecStreamContext::with_threads(streams);
    let summary = match run_maxwell_on_scheduler(stream.get_scheduler(), config) {
        Completion::Value(summary) => summary,
        Completion::Error(never) => match never {},
        Completion::Stopped => panic!("multi-stream maxwell stopped"),
    };

    assert!(summary.observed_gpu_context);
    assert!(summary.ez_energy > 0.0);
    println!(
        "GPU (portable multi-stream): streams={streams} N={} iterations={} Ez={:.6e} H={:.6e}",
        summary.n, summary.iterations, summary.ez_energy, summary.h_energy
    );
}

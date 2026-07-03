use job_rs::{
    Completion, MaxwellConfig, NvexecStreamContext, run_maxwell_distributed_on_scheduler,
};

fn arg_or_default(index: usize, default: usize) -> usize {
    std::env::args()
        .nth(index)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let partitions = arg_or_default(1, 4).max(1);
    let config = MaxwellConfig::new(arg_or_default(2, 32), arg_or_default(3, 8));
    let stream = NvexecStreamContext::with_threads(partitions);
    let distributed =
        match run_maxwell_distributed_on_scheduler(stream.get_scheduler(), config, partitions) {
            Completion::Value(summary) => summary,
            Completion::Error(never) => match never {},
            Completion::Stopped => panic!("distributed maxwell stopped"),
        };

    assert!(distributed.summary.observed_gpu_context);
    assert!(distributed.summary.ez_energy > 0.0);
    assert_eq!(distributed.partitions.len(), partitions);
    println!(
        "GPU (portable distributed): partitions={partitions} N={} iterations={} Ez={:.6e} H={:.6e}",
        distributed.summary.n,
        distributed.summary.iterations,
        distributed.summary.ez_energy,
        distributed.summary.h_energy
    );
}

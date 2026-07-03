use job_rs::{
    Completion, InlineScheduler, MaxwellConfig, run_maxwell_on_scheduler, run_maxwell_serial,
};

fn arg_or_default(index: usize, default: usize) -> usize {
    std::env::args()
        .nth(index)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let config = MaxwellConfig::new(arg_or_default(1, 32), arg_or_default(2, 8));
    let serial = run_maxwell_serial(config);
    let inline = match run_maxwell_on_scheduler(InlineScheduler, config) {
        Completion::Value(summary) => summary,
        Completion::Error(never) => match never {},
        Completion::Stopped => panic!("inline maxwell stopped"),
    };

    assert!((serial.ez_energy - inline.ez_energy).abs() <= 1.0e-12);
    assert!(inline.ez_energy > 0.0);
    println!(
        "CPU (serial/inline): N={} iterations={} Ez={:.6e} H={:.6e}",
        inline.n, inline.iterations, inline.ez_energy, inline.h_energy
    );
}

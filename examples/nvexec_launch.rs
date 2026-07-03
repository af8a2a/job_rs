use job_rs::{
    NvexecLaunchConfig, NvexecStreamContext, SenderExt, just, nvexec_is_on_gpu, nvexec_launch,
    sync_wait,
};

fn main() {
    let stream = NvexecStreamContext::new();
    let input = (1..=2048).collect::<Vec<i32>>();
    let config = NvexecLaunchConfig {
        grid_size: 16,
        block_size: 128,
    };
    let result = sync_wait(
        nvexec_launch(
            job_rs::on(stream.get_scheduler(), just(input)),
            config,
            |config, values| {
                assert!(nvexec_is_on_gpu());
                for value in values.iter_mut().take(config.grid_size * config.block_size) {
                    *value *= 2;
                }
            },
        )
        .then(|values| values.into_iter().sum::<i32>()),
    )
    .expect("nvexec launch failed")
    .expect("nvexec launch stopped");

    let benchmark = (1..=2048).map(|value| value * 2).sum::<i32>();
    println!("result: {result}");
    println!("benchmark: {benchmark}");
    assert_eq!(result, benchmark);
}

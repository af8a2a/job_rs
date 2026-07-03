use job_rs::{
    EnvError, SenderExt, StaticThreadPool, get_scheduler, get_stop_token, just, schedule,
    starts_on, sync_wait, when_all,
};

fn main() {
    let pool = StaticThreadPool::new(8);
    let scheduler = pool.scheduler();

    let begin = schedule(scheduler.clone());
    let hi_again = begin.then(|()| {
        println!("Hello world! Have an int.");
        13
    });
    let add_42 = hi_again.then(|value| value + 42);
    let value = sync_wait(add_42)
        .expect("sender failed")
        .expect("sender stopped");

    println!("Result: {value}");

    let recovered_scheduler = sync_wait(get_scheduler())
        .expect("scheduler query failed")
        .expect("scheduler query stopped");
    let y = get_scheduler().let_value(|scheduler| {
        starts_on(
            scheduler,
            just(()).then(|()| {
                println!("from root scheduler");
                42
            }),
        )
        .map_error(|never| -> EnvError { match never {} })
    });
    let _ = sync_wait(y).expect("sender failed");

    let joined = when_all((
        just(42).map_error(|never| -> EnvError { match never {} }),
        get_scheduler(),
        get_stop_token(),
    ));
    let _ = sync_wait(joined).expect("sender failed");

    let _ = sync_wait(schedule(recovered_scheduler)).expect("sender failed");
}

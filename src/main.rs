use job_rs::{SenderExt, get_parallel_scheduler, just, on, sync_wait, when_all};

fn main() {
    fn square(value: i32) -> i32 {
        value * value
    }

    let scheduler = get_parallel_scheduler();
    let work = when_all((
        on(scheduler, just(0).then(square)),
        on(scheduler, just(1).then(square)),
        on(scheduler, just(2).then(square)),
    ));

    let (i, j, k) = sync_wait(work)
        .expect("sender failed")
        .expect("sender stopped");
    println!("{i} {j} {k}");
}

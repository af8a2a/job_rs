use job_rs::{
    CompletionBehavior, InlineScheduler, SenderExt, StaticThreadPool, get_completion_behavior,
    get_parallel_scheduler, just_from, schedule, starts_on, sync_wait,
};
use std::thread;

fn main() {
    let pool = StaticThreadPool::new(3);
    let main_thread = thread::current().id();

    assert_eq!(
        get_completion_behavior::<job_rs::SetValue, _>(&schedule(pool.scheduler())),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );
    assert_eq!(
        get_completion_behavior::<job_rs::SetValue, _>(&schedule(get_parallel_scheduler())),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );

    let worker_thread = sync_wait(
        starts_on(pool.scheduler(), just_from(|| thread::current().id()))
            .continues_on(InlineScheduler),
    )
    .expect("problem example failed")
    .expect("problem example stopped");

    assert_ne!(worker_thread, main_thread);
}

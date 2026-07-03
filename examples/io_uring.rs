use job_rs::{
    IoUringContext, SenderExt, finally, just, schedule, schedule_after, schedule_at, sync_wait,
    when_all, when_any,
};
use std::thread;
use std::time::{Duration, Instant};

fn main() {
    let context = IoUringContext::new();
    let context2 = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let scheduler2 = context2.get_scheduler();

    let io_context = context.clone();
    let io_thread = thread::spawn(move || io_context.run_until_stopped());
    let io_context2 = context2.clone();
    let io_thread2 = thread::spawn(move || io_context2.run_until_stopped());

    sync_wait(when_any((
        schedule_after(scheduler.clone(), Duration::from_millis(5)).then(|()| {
            println!("Hello, 1!");
        }),
        schedule_after(scheduler2.clone(), Duration::from_millis(10))
            .then(|()| {
                println!("Hello, 2!");
            })
            .upon_stopped(|| {
                println!("Hello, 2, stopped.");
            }),
    )))
    .expect("io_uring when_any failed")
    .expect("io_uring when_any stopped");

    sync_wait(when_all((
        schedule(scheduler.clone()).then(|()| {
            println!("Hello, 0!");
        }),
        schedule_after(scheduler.clone(), Duration::from_millis(5)).then(|()| {
            println!("Hello, 1!");
        }),
        finally(
            schedule_after(scheduler2.clone(), Duration::from_millis(10)),
            just(()).then({
                let context = context.clone();
                move |()| context.request_stop()
            }),
        )
        .then(|()| {
            println!("Stop context 1.");
        }),
        finally(
            schedule_after(scheduler.clone(), Duration::from_millis(10)),
            just(()).then({
                let context2 = context2.clone();
                move |()| context2.request_stop()
            }),
        )
        .then(|()| {
            println!("Stop context 2.");
        }),
    )))
    .expect("io_uring when_all failed")
    .expect("io_uring when_all stopped");

    io_thread.join().expect("io context thread panicked");
    io_thread2.join().expect("io context 2 thread panicked");

    sync_wait(schedule(scheduler.clone()).upon_stopped(|| {
        println!("The context is stopped!");
    }))
    .expect("stopped io_uring schedule failed")
    .expect("stopped io_uring schedule did not map to value");

    context.reset();
    let io_context = context.clone();
    let io_thread = thread::spawn(move || io_context.run_until_stopped());
    let deadline = Instant::now() + Duration::from_millis(5);
    sync_wait(schedule_at(scheduler.clone(), deadline).then(|()| {
        println!("Hello, schedule_at!");
    }))
    .expect("io_uring schedule_at failed")
    .expect("io_uring schedule_at stopped");
    context.request_stop();
    io_thread.join().expect("reset io context thread panicked");
}

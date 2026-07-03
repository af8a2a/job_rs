use job_rs::{AsyncScope, SenderExt, StaticThreadPool, schedule, sync_wait, when_all};

fn main() {
    let pool = StaticThreadPool::new(1);
    let scheduler = pool.scheduler();
    let scope = AsyncScope::new();

    println!("\nspawn void\n==========");
    scope.spawn(schedule(scheduler.clone()).then(|()| println!("void")));
    sync_wait(scope.on_empty()).expect("scope failed");
    println!("scope is empty");

    println!("\nspawn void and 42\n=================");
    scope.spawn(schedule(scheduler.clone()).then(|()| println!("void")));
    let forty_two = scope.spawn_future(schedule(scheduler).then(|()| 42));
    let print_forty_two = forty_two.then(|value| println!("{value}"));
    let all_done = when_all((scope.on_empty(), print_forty_two)).then(|((), ())| {
        println!("\nall done");
    });

    sync_wait(all_done).expect("scope failed");
}

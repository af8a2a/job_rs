use job_rs::{AsyncScope, SenderExt, StaticThreadPool, continues_on, just, starts_on, sync_wait};

fn legacy_read_from_socket(socket: usize) -> String {
    format!("Hello, world! socket={socket}")
}

fn process_read_data(data: String) {
    println!("Processing '{data}'");
}

fn main() {
    let work_pool = StaticThreadPool::new(8);
    let io_pool = StaticThreadPool::new(1);
    let scope = AsyncScope::new();

    for socket in 0..10 {
        let work_scheduler = work_pool.scheduler();
        let read = just(socket).then(legacy_read_from_socket);
        let flow = starts_on(io_pool.scheduler(), read)
            .let_value(move |data| continues_on(just(data), work_scheduler.clone()))
            .then(process_read_data);

        scope.spawn(flow);
    }

    sync_wait(scope.on_empty()).expect("scope failed");
}

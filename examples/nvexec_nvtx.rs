use job_rs::{NvexecStreamContext, NvtxEventKind, NvtxLog, SenderExt, just_from, sync_wait};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn main() {
    let stream = NvexecStreamContext::new();
    let scheduler = stream.get_scheduler();
    let log = NvtxLog::new();
    let said_hello = Arc::new(AtomicBool::new(false));

    let inner = job_rs::on(
        scheduler.clone(),
        just_from({
            let said_hello = said_hello.clone();
            move || {
                assert!(job_rs::nvexec_is_on_gpu());
                println!("hello!");
                said_hello.store(true, Ordering::SeqCst);
            }
        })
        .then(|()| {
            assert!(job_rs::nvexec_is_on_gpu());
            println!("bye!");
        }),
    );

    let work = job_rs::on(scheduler, job_rs::just(()))
        .nvtx_push("manual push", log.clone())
        .nvtx_scoped("scope", inner, log.clone())
        .nvtx_pop(log.clone());

    sync_wait(work)
        .expect("nvexec nvtx failed")
        .expect("nvexec nvtx stopped");
    assert!(said_hello.load(Ordering::SeqCst));

    let events = log.events();
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].kind, NvtxEventKind::Push);
    assert_eq!(events[1].kind, NvtxEventKind::ScopedEnter);
    assert_eq!(events[2].kind, NvtxEventKind::ScopedExit);
    assert_eq!(events[3].kind, NvtxEventKind::Pop);

    for event in events {
        println!("{:?} {:?}", event.kind, event.name);
    }
}

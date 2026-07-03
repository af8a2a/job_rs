use job_rs::{
    NvexecStreamContext, SenderExt, bulk_on, nvexec_is_on_gpu, schedule, sync_wait,
    transfer_when_all,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn main() {
    let stream = NvexecStreamContext::new();
    let scheduler = stream.get_scheduler();
    let source_count = Arc::new(AtomicUsize::new(0));
    let branch_bulk_count = Arc::new(AtomicUsize::new(0));
    let branch_then_count = Arc::new(AtomicUsize::new(0));

    let fork = bulk_on(scheduler.clone(), schedule(scheduler.clone()), 4, {
        let source_count = source_count.clone();
        move |index, ()| {
            assert!(nvexec_is_on_gpu());
            println!("B0: i = {index}");
            source_count.fetch_add(1, Ordering::SeqCst);
        }
    })
    .split();

    let first = bulk_on(scheduler.clone(), fork.clone(), 4, {
        let branch_bulk_count = branch_bulk_count.clone();
        move |index, ()| {
            assert!(nvexec_is_on_gpu());
            println!("B1: i = {index}");
            branch_bulk_count.fetch_add(1, Ordering::SeqCst);
        }
    });
    let second = job_rs::on(
        scheduler.clone(),
        fork.clone().then({
            let branch_then_count = branch_then_count.clone();
            move |()| {
                assert!(nvexec_is_on_gpu());
                println!("T1");
                branch_then_count.fetch_add(1, Ordering::SeqCst);
            }
        }),
    );
    let third = bulk_on(scheduler.clone(), fork, 4, {
        let branch_bulk_count = branch_bulk_count.clone();
        move |index, ()| {
            assert!(nvexec_is_on_gpu());
            println!("B2: i = {index}");
            branch_bulk_count.fetch_add(1, Ordering::SeqCst);
        }
    });

    sync_wait(transfer_when_all(scheduler, (first, second, third)))
        .expect("nvexec split failed")
        .expect("nvexec split stopped");

    println!("T2");
    assert_eq!(source_count.load(Ordering::SeqCst), 4);
    assert_eq!(branch_bulk_count.load(Ordering::SeqCst), 8);
    assert_eq!(branch_then_count.load(Ordering::SeqCst), 1);
}

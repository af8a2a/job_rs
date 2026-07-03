use job_rs::{
    NvexecStreamContext, bulk_on, just, just_from, nvexec_is_on_gpu, on, sync_wait,
    transfer_when_all,
};
use std::sync::{Arc, Mutex};

fn main() {
    let stream = NvexecStreamContext::new();
    let scheduler = stream.get_scheduler();
    let flags = Arc::new(Mutex::new(vec![0usize; 8]));

    let first = bulk_on(scheduler.clone(), just(()), 4, {
        let flags = flags.clone();
        move |index, ()| {
            if nvexec_is_on_gpu() {
                flags.lock().expect("flags poisoned")[index] += 1;
            }
        }
    });
    let second = on(
        scheduler.clone(),
        just_from({
            let flags = flags.clone();
            move || {
                if nvexec_is_on_gpu() {
                    flags.lock().expect("flags poisoned")[4] += 1;
                }
            }
        }),
    );
    let third = bulk_on(scheduler.clone(), just(()), 3, {
        let flags = flags.clone();
        move |index, ()| {
            if nvexec_is_on_gpu() {
                flags.lock().expect("flags poisoned")[index + 5] += 1;
            }
        }
    });

    sync_wait(transfer_when_all(scheduler, (first, second, third)))
        .expect("nvexec bulk failed")
        .expect("nvexec bulk stopped");
    assert_eq!(*flags.lock().expect("flags poisoned"), vec![1; 8]);
    println!("nvexec bulk flags set once");
}

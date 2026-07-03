use job_rs::{SenderExt, just_from, retry_n_with, sync_wait};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn main() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let work = retry_n_with(3, {
        let attempts = attempts.clone();
        move || {
            let attempts = attempts.clone();
            just_from(move || attempts.fetch_add(1, Ordering::SeqCst) + 1)
                .map_error(|never| -> &'static str { match never {} })
                .then_result(|attempt| {
                    if attempt < 3 {
                        println!("fail!");
                        Err("not yet")
                    } else {
                        println!("success!");
                        Ok(42)
                    }
                })
        }
    });

    let value = sync_wait(work)
        .expect("sender failed")
        .expect("sender stopped");
    println!("{value}");
}

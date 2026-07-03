use job_rs::{SenderExt, just, sync_wait};

fn main() {
    let work = just(42).then(|value| {
        println!("Got: {value}");
        value
    });

    let _ = sync_wait(work).expect("sender failed");
}

use job_rs::{just, sync_wait, SenderExt};

fn main() {
    let sender = just(42).let_value(|_| ());
    let _ = sync_wait(sender);
}

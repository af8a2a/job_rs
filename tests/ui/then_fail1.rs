use job_rs::{just, SenderExt};

fn main() {
    let _sender = just(42).then(|_: *const i32| ());
}

use job_rs::{NvexecStreamContext, just, nvexec_reduce, sync_wait};

fn main() {
    let stream = NvexecStreamContext::new();
    let input = vec![1.0f32; 2048];
    let result = sync_wait(nvexec_reduce(
        job_rs::on(stream.get_scheduler(), just(input)),
        42.0f32,
    ))
    .expect("nvexec reduce failed")
    .expect("nvexec reduce stopped");

    println!("result: {result}");
    assert_eq!(result, 2090.0);
}

use job_rs::{
    Completion, EnvError, Sender, SingleThreadContext, StopToken, await_sender,
    await_sender_with_env, get_stop_token, just, just_from, just_stopped, starts_on,
    stopped_as_optional, sync_wait, task, task_on, task_scheduler, task_with_env,
};
use std::convert::Infallible;
use std::thread;

fn async_answer<S1, S2, E>(s1: S1, s2: S2) -> impl Sender<Output = i32, Error = E>
where
    S1: Sender<Output = i32, Error = E>,
    S2: Sender<Output = (), Error = E>,
{
    task(async move {
        match await_sender(s2).await {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }

        match await_sender(s1).await {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    })
}

fn async_answer2<S1, S2, E>(s1: S1, s2: S2) -> impl Sender<Output = Option<i32>, Error = E>
where
    S1: Sender<Output = i32, Error = E>,
    S2: Sender<Output = (), Error = E>,
    E: 'static,
{
    task(async move { await_sender(stopped_as_optional(async_answer(s1, s2))).await })
}

fn async_stop_token() -> impl Sender<Output = Option<StopToken>, Error = EnvError> {
    task_with_env(|env| async move {
        await_sender_with_env(stopped_as_optional(get_stop_token()), env).await
    })
}

fn async_stopped_answer() -> impl Sender<Output = i32, Error = Infallible> {
    task(async { await_sender(just_stopped::<i32, Infallible>()).await })
}

fn async_answer_with_affinity()
-> impl Sender<Output = (thread::ThreadId, thread::ThreadId, thread::ThreadId), Error = Infallible>
{
    let home = SingleThreadContext::new();
    let worker = SingleThreadContext::new();
    let worker_scheduler = worker.scheduler();

    task_on(task_scheduler(home.scheduler()), async move {
        let before = thread::current().id();
        let worker_thread = match await_sender(starts_on(
            worker_scheduler,
            just_from(|| thread::current().id()),
        ))
        .await
        {
            Completion::Value(thread_id) => thread_id,
            Completion::Error(error) => match error {},
            Completion::Stopped => return Completion::Stopped,
        };
        let after = thread::current().id();

        Completion::Value((before, worker_thread, after))
    })
}

fn main() {
    let answer = sync_wait(async_answer2(just(42), just(())))
        .expect("task failed")
        .expect("task stopped")
        .expect("answer was stopped");
    println!("The answer is {answer}");

    let stop_token = sync_wait(async_stop_token())
        .expect("stop token task failed")
        .expect("stop token task stopped")
        .expect("stop token read stopped");
    assert!(!stop_token.stop_requested());

    let stopped = sync_wait(stopped_as_optional(async_stopped_answer()))
        .expect("task failed")
        .expect("task stopped");
    assert_eq!(stopped, None);

    let (before, worker, after) = sync_wait(async_answer_with_affinity())
        .expect("affinity task failed")
        .expect("affinity task stopped");
    assert_eq!(before, after);
    assert_ne!(before, worker);
}

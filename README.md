# job_rs

Rust implementation inspired by C++ `std::execution` / P2300 and NVIDIA
`stdexec`.

This crate ports the observable sender/receiver behavior from NVIDIA/stdexec
into Rust, using explicit Rust APIs where C++ relies on overload resolution,
coroutines, native provider handles, CUDA kernels, or template metaprogramming.

## Status

The current conformance snapshot is documented against NVIDIA/stdexec commit
`633c873` from 2026-06-18.

- Port matrix: `139 covered`, `3 n/a`, `0 partial`.
- Rust examples mirror the upstream examples at the behavior level.
- Rust tests cover the upstream test behavior with Rust-language workarounds.
- Native CUDA, ASIO, io_uring, TBB, Taskflow, Windows thread-pool, and
  libdispatch behavior is represented by portable Rust providers.

See:

- `docs/stdexec_conformance.md`
- `docs/stdexec_port_matrix.md`

## Quick Start

```sh
cargo test
cargo test --examples
```

Run one example:

```sh
cargo run --example hello_world
cargo run --example hello_coro
cargo run --example nvexec_bulk
```

Run all examples:

```sh
for file in examples/*.rs; do
  example=${file#examples/}
  example=${example%.rs}
  cargo run --example "$example"
done
```

## Core Surface

The crate includes:

- Sender/receiver protocol: `Sender`, `Receiver`, `OperationState`, `connect`,
  `start`, `set_value`, `set_error`, `set_stopped`, `sync_wait`.
- Factories: `just`, `just_error`, `just_stopped`, `just_from`, `task`,
  `future_sender`, `try_future_sender`, `create`, `schedule`.
- Adaptors: `then`, `then_result`, `let_value`, `let_error`, `let_stopped`,
  `upon_error`, `upon_stopped`, `bulk`, `bulk_chunked`, `bulk_unchunked`,
  `when_all`, `when_any`, `split`, `ensure_started`, `finally`, `starts_on`,
  `continues_on`, `on`, `write_env`, `stop_when`.
- Environments and queries: `Env`, typed `Query` markers, `GetStopToken`,
  `GetScheduler`, `GetCompletionScheduler`, `GetStartScheduler`,
  `GetCompletionDomain`, `GetCompletionBehavior`.
- Schedulers/providers: `InlineScheduler`, `SingleThreadContext`,
  `StaticThreadPool`, `TimedThreadContext`, `IoUringContext`,
  `NvexecStreamContext`, `AsioThreadPool`, `TaskflowThreadPool`,
  `TbbThreadPool`, `WindowsThreadPool`, `LibdispatchQueue`.
- Type erasure and utilities: `AnySender`, `AnyReceiverRef`, `AnyScheduler`,
  `CompletionSignatures`, `AnySequence`, `CountingScope`, `AsyncScope`.

## Rust Workarounds

Some stdexec concepts map to Rust explicitly:

- C++ variadic completion values become one Rust value, usually a tuple.
- C++ exceptions are represented by `Result`, explicit error senders, or
  catch-unwind helpers that map panics to error completions.
- C++ coroutine awaitables are represented by Rust `Future` bridges such as
  `future_sender`, `connect_awaitable`, and `await_sender`.
- `task<T&>`-style reference returns use `Arc<T>` through `task_ref`.
- Native provider and CUDA behavior is represented by portable scheduler,
  memory-resource, stream-context, and GPU-context marker APIs.
- Sequence senders use eager/concurrent Rust collection models for the tested
  behavior instead of C++ `set_next` streaming operation states.

## Verification

Useful local checks:

```sh
cargo fmt -- --check
cargo test --quiet
cargo test --examples --quiet
git diff --check
```

The conformance docs should be updated whenever upstream NVIDIA/stdexec changes
or when the Rust workaround surface changes.

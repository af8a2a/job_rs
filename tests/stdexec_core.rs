use job_rs::{
    Allocator, AllocatorConstructionProbe, AnyReceiverRef, AnySequence, AsioErrorCode,
    AsioSystemError, AsioThreadPool, AsyncScope, Bulk, BulkChunked, BwosLifoQueue, Completion,
    CompletionBehavior, CompletionDisposition, CompletionSignature, CompletionSignatures,
    CoroutineExitScope, CountingScope, Domain, Either, Env, EnvError, ExecutionPolicy,
    ExpiredToken, ForwardProgressGuarantee, FrameAllocator, FrameAllocatorKind, GetAllocator,
    GetCompletionBehavior, GetCompletionDomain, GetDelegateeScheduler, GetDelegationScheduler,
    GetDomain, GetFrameAllocator, GetScheduler, GetStartDetachedCustomization, GetStartScheduler,
    GetStopToken, GetSyncWaitCustomization, GetSyncWaitWithVariantCustomization, ImpulseScheduler,
    InlineScheduler, InplaceStopSource, IntrusiveMpscQueue, IoUringContext, Just, LibdispatchQueue,
    ManualScope, MaxwellConfig, MemoryResourceAdaptor, MemoryResourceAdaptorKind, MetaAsOption,
    MetaIdentity, MetaSetErrorSignature, MetaSetValueSignature, MetaTransform, MetaTuple,
    MetaUnwrapSingle, NeverStopCallback, NeverStopToken, NullToken, NvexecLaunchConfig,
    NvexecMonotonicBufferResource, NvexecStreamContext, NvexecSynchronizedPoolResource,
    NvexecVariant1, NvexecVariant2, NvexecVariant3, NvtxEventKind, NvtxLog, OperationState,
    PanicError, ParallelSchedulerBackend, Query, Receiver, Scheduler, ScopeToken, Sender,
    SenderDomain, SenderExt, SequenceSender, SetError, SetErrorSignature, SetStopped, SetValue,
    SetValueSignature, SimpleCountingScope, SingleThreadContext, StartDetachedCustomization,
    StartDetachedDomain, StaticThreadPool, StopCallbackFor, StopToken, StoppableToken,
    SyncWaitCustomization, SyncWaitDomain, SyncWaitWithVariantCustomization,
    SyncWaitWithVariantDomain, TaskflowThreadPool, TbbThreadPool, TimedThreadContext,
    TrampolineScheduler, TypeList, UnstoppableToken, Variant, WindowsThreadPool, any_scheduler,
    apply_sender, asio_catch_unwind, asio_completion_token, asio_initiate, asio_post,
    asio_stop_callback, asio_timer_wait_after, asio_use_sender, associate, await_sender,
    await_sender_with_env, bulk_chunked_on, bulk_chunked_with_policy, bulk_on, bulk_unchunked_on,
    bulk_unchunked_with_policy, bulk_with_policy, collect_sequence, common_domain,
    completion_signatures_of_sender, completion_signatures_of_sender_with_env, compose_envs,
    connect, connect_awaitable, connect_awaitable_catch_unwind,
    connect_awaitable_catch_unwind_inline, connect_awaitable_inline, connect_completion_awaitable,
    connect_completion_awaitable_inline, connect_try_awaitable, connect_try_awaitable_inline,
    continues_on, counting_scheduler, create, customize_start_detached, customize_sync_wait,
    customize_sync_wait_with_variant, dematerialize, domain_scheduler, empty_sequence,
    ensure_started, error_scheduler, execute, flat_map_sequence, flat_map_sequence_concurrent,
    fork_join, forwarding_env, forwarding_query, function, future_sender,
    future_sender_catch_unwind, get_allocator, get_completion_behavior,
    get_completion_behavior_with_env, get_completion_domain, get_completion_domain_with_env,
    get_completion_scheduler, get_completion_scheduler_with_env, get_delegatee_scheduler,
    get_delegation_scheduler, get_domain, get_env, get_forward_progress_guarantee,
    get_frame_allocator, get_parallel_scheduler, get_scheduler, get_stop_token,
    ignore_sequence_values, iterate, just, just_error_as, just_from, just_stopped, make_env,
    maxwell_even_share, merge_each, merge_each_concurrent, merge_empty_sequence,
    merge_sequence_vec, merge_sequences, now, nvexec_is_on_gpu, nvexec_launch, nvexec_reduce,
    nvexec_reduce_with, on, read_env, repeat_n_sender, repeat_until_with, repeat_with,
    replace_parallel_scheduler_backend, run_maxwell_distributed_on_scheduler,
    run_maxwell_on_scheduler, run_maxwell_serial, schedule, schedule_after, schedule_all,
    schedule_at, sequence, set_error, set_stopped, set_value, spawn, spawn_future,
    spawn_future_with_env, spawn_with_env, start, start_detached,
    start_detached_with_domain_and_env, start_detached_with_env, start_now, start_now_with_env,
    stoppable_token, stopped_scheduler, sync_wait, sync_wait_with_domain,
    sync_wait_with_domain_and_env, sync_wait_with_env, sync_wait_with_variant,
    sync_wait_with_variant_with_domain, sync_wait_with_variant_with_env, task, task_from_sender,
    task_on, task_on_with_env, task_ref, task_ref_with_env, task_scheduler, task_with_env,
    transfer, transfer_just, transfer_when_all, transfer_when_all_with_variant, transform_each,
    try_future_sender, unstoppable_token, variant_sender_first, variant_sender_second, when_all,
    when_all_with_variant, when_any, when_any_vec, without,
};
use std::any::TypeId;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

fn square(value: i32) -> i32 {
    value * value
}

trait SameType<T> {}

impl<T> SameType<T> for T {}

fn assert_same_type<T, U>()
where
    T: SameType<U>,
{
}

fn wait_until(mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        if done() {
            return;
        }
        thread::yield_now();
    }
    assert!(done());
}

#[test]
fn intrusive_mpsc_queue_with_two_producers_and_one_consumer() {
    let queue = IntrusiveMpscQueue::new();
    let produced = Arc::new(AtomicUsize::new(0));
    const ITEMS_PER_PRODUCER: usize = 500;
    const PRODUCERS: usize = 2;
    const TOTAL_ITEMS: usize = ITEMS_PER_PRODUCER * PRODUCERS;

    let producer1 = thread::spawn({
        let queue = queue.clone();
        let produced = produced.clone();
        move || {
            for index in 0..ITEMS_PER_PRODUCER {
                queue.push_back(index * 1000);
                produced.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    let producer2 = thread::spawn({
        let queue = queue.clone();
        let produced = produced.clone();
        move || {
            for index in 0..ITEMS_PER_PRODUCER {
                queue.push_back(index * 1000 + 1);
                produced.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    let consumer = thread::spawn({
        let queue = queue.clone();
        move || {
            let mut consumed = BTreeSet::new();
            while consumed.len() < TOTAL_ITEMS {
                if let Some(value) = queue.pop_front() {
                    assert!(consumed.insert(value));
                } else {
                    thread::yield_now();
                }
            }
            consumed
        }
    });

    producer1.join().expect("producer 1 panicked");
    producer2.join().expect("producer 2 panicked");
    let consumed = consumer.join().expect("consumer panicked");

    assert_eq!(produced.load(Ordering::SeqCst), TOTAL_ITEMS);
    assert_eq!(consumed.len(), TOTAL_ITEMS);
    assert!(queue.is_empty());
    for index in 0..ITEMS_PER_PRODUCER {
        assert!(consumed.contains(&(index * 1000)));
        assert!(consumed.contains(&(index * 1000 + 1)));
    }
}

#[test]
fn meta_transform_identity_wraps_results_in_type_list() {
    type Result = <(i32, char) as MetaTransform<MetaIdentity>>::Output;

    assert_same_type::<Result, TypeList<(i32, char)>>();
}

#[test]
fn meta_transform_identity_continuation_can_unwrap_one_result() {
    type Result = <(i32,) as MetaTransform<MetaIdentity, MetaUnwrapSingle>>::Output;

    assert_same_type::<Result, i32>();
}

#[test]
fn meta_transform_can_wrap_input_types() {
    type Result = <(i32, char) as MetaTransform<MetaAsOption>>::Output;

    assert_same_type::<Result, TypeList<(Option<i32>, Option<char>)>>();
}

#[test]
fn meta_transform_tuple_continuation_wraps_transformed_result() {
    type Result = <(i32, char) as MetaTransform<MetaAsOption, MetaTuple>>::Output;

    assert_same_type::<Result, (Option<i32>, Option<char>)>();
}

#[test]
fn completion_signature_meta_transform_maps_value_types() {
    type Result = <(i32, f64, String) as MetaTransform<MetaSetValueSignature>>::Output;

    assert_same_type::<
        Result,
        TypeList<(
            SetValueSignature<i32>,
            SetValueSignature<f64>,
            SetValueSignature<String>,
        )>,
    >();
}

#[test]
fn completion_signature_meta_transform_maps_error_types() {
    type Result = <(std::io::Error, StopErr) as MetaTransform<MetaSetErrorSignature>>::Output;

    assert_same_type::<
        Result,
        TypeList<(
            SetErrorSignature<std::io::Error>,
            SetErrorSignature<StopErr>,
        )>,
    >();
}

#[test]
fn completion_signatures_set_deduplicates_and_compares_order_insensitively() {
    let empty = CompletionSignatures::empty();
    assert_eq!(empty, CompletionSignatures::default());
    assert!(empty.is_empty());

    let value = CompletionSignatures::new([CompletionSignature::value::<i32>()]);
    let error = CompletionSignatures::new([CompletionSignature::error::<f32>()]);
    assert_ne!(value, error);

    let all = CompletionSignatures::new([
        CompletionSignature::value::<i32>(),
        CompletionSignature::error::<f32>(),
        CompletionSignature::stopped(),
        CompletionSignature::value::<i32>(),
    ]);
    let reordered = CompletionSignatures::new([
        CompletionSignature::stopped(),
        CompletionSignature::error::<f32>(),
        CompletionSignature::value::<i32>(),
    ]);

    assert_eq!(all.size(), 3);
    assert_eq!(all, reordered);
    assert!(all.contains_value::<i32>());
    assert!(!all.contains_value::<u64>());
    assert!(all.contains_error::<f32>());
    assert!(all.contains_stopped());
    assert_eq!(all.count(CompletionDisposition::Value), 1);
    assert_eq!(all.count(CompletionDisposition::Error), 1);
    assert_eq!(all.count(CompletionDisposition::Stopped), 1);
}

#[test]
fn completion_signatures_select_filter_union_and_apply() {
    let all = CompletionSignatures::new([
        CompletionSignature::value::<i32>(),
        CompletionSignature::error::<f32>(),
        CompletionSignature::stopped(),
    ]);

    let values = all.select(CompletionDisposition::Value);
    assert_eq!(values.size(), 1);
    assert!(values.contains_value::<i32>());

    let errors = all.filter(|signature| signature.disposition() == CompletionDisposition::Error);
    assert_eq!(errors.size(), 1);
    assert!(errors.contains_error::<f32>());

    let stopped = CompletionSignatures::new([CompletionSignature::stopped()]);
    assert_eq!(
        values.union(&errors).union(&stopped),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<f32>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(all.apply(|signatures| signatures.len()), 3);
}

#[test]
fn completion_signatures_extract_value_error_and_stopped_channels() {
    let signatures = CompletionSignatures::new([
        CompletionSignature::value::<i32>(),
        CompletionSignature::value::<String>(),
        CompletionSignature::error::<StopErr>(),
        CompletionSignature::error::<EnvError>(),
        CompletionSignature::stopped(),
    ]);

    let value_types = signatures
        .value_types()
        .into_iter()
        .collect::<BTreeSet<_>>();
    let error_types = signatures
        .error_types()
        .into_iter()
        .collect::<BTreeSet<_>>();

    assert_eq!(
        value_types,
        BTreeSet::from([TypeId::of::<i32>(), TypeId::of::<String>()])
    );
    assert_eq!(
        error_types,
        BTreeSet::from([TypeId::of::<StopErr>(), TypeId::of::<EnvError>()])
    );
    assert!(signatures.sends_stopped());
}

#[test]
fn completion_signatures_transform_value_and_error_channels() {
    let signatures = CompletionSignatures::new([
        CompletionSignature::value::<f64>(),
        CompletionSignature::error::<StopErr>(),
        CompletionSignature::stopped(),
    ]);
    let transformed_values =
        signatures
            .transform_values_to::<(String, f64)>()
            .union(&CompletionSignatures::new([
                CompletionSignature::value::<i32>(),
                CompletionSignature::value::<f64>(),
            ]));

    assert_eq!(
        transformed_values.select(CompletionDisposition::Value),
        CompletionSignatures::new([
            CompletionSignature::value::<(String, f64)>(),
            CompletionSignature::value::<i32>(),
            CompletionSignature::value::<f64>(),
        ])
    );
    assert!(transformed_values.contains_error::<StopErr>());
    assert!(transformed_values.sends_stopped());

    let transformed_errors =
        signatures
            .transform_errors_to::<Option<StopErr>>()
            .union(&CompletionSignatures::new([CompletionSignature::error::<
                EnvError,
            >()]));
    assert_eq!(
        transformed_errors.select(CompletionDisposition::Error),
        CompletionSignatures::new([
            CompletionSignature::error::<Option<StopErr>>(),
            CompletionSignature::error::<EnvError>(),
        ])
    );
    assert!(transformed_errors.contains_value::<f64>());
    assert!(transformed_errors.sends_stopped());
}

#[test]
fn completion_signatures_of_basic_factories_are_precise() {
    assert_eq!(
        completion_signatures_of_sender(&just(42)),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_from(|| "ok".to_owned())),
        CompletionSignatures::value::<String>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7))),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, StopErr>()),
        CompletionSignatures::stopped()
    );
    assert_eq!(
        completion_signatures_of_sender(&read_env::<RequestId>()),
        CompletionSignatures::new([
            CompletionSignature::value::<u64>(),
            CompletionSignature::error::<EnvError>(),
        ])
    );
}

#[test]
fn completion_signatures_of_then_result_follow_child_sender() {
    let sender = just(41).then_result(|value| -> Result<i32, StopErr> {
        if value == 41 {
            Ok(value + 1)
        } else {
            Err(StopErr(value))
        }
    });
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );
}

#[test]
fn completion_signatures_of_then_transform_value_and_preserve_error_stopped() {
    assert_eq!(
        completion_signatures_of_sender(&just(7).then(|value| value.to_string())),
        CompletionSignatures::value::<String>()
    );
    assert_eq!(
        completion_signatures_of_sender(
            &just_error_as::<i32, _>(StopErr(7)).then(|value| value.to_string())
        ),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(
            &just_stopped::<i32, StopErr>().then(|value| value.to_string())
        ),
        CompletionSignatures::stopped()
    );

    let sender = just(7)
        .then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) })
        .then(|value| value.to_string());
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<String>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let sender = just(7)
        .unless_stop_requested()
        .then(|value| value.to_string());
    assert_eq!(
        completion_signatures_of_sender_with_env(&sender, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<String>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn completion_signatures_of_unless_stop_requested_follow_receiver_stop_token() {
    let value_sender = just(5).unless_stop_requested();
    assert_eq!(
        completion_signatures_of_sender(&value_sender),
        CompletionSignatures::value::<i32>()
    );

    let source = InplaceStopSource::new();
    let stoppable_env = Env::with::<GetStopToken>(source.token());
    assert_eq!(
        completion_signatures_of_sender_with_env(&value_sender, &stoppable_env),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    let error_sender = just_error_as::<i32, _>(StopErr(7)).unless_stop_requested();
    assert_eq!(
        completion_signatures_of_sender(&error_sender),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender_with_env(&error_sender, &stoppable_env),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn completion_signatures_of_env_adaptors_forward_effective_stop_token() {
    let source = InplaceStopSource::new();
    let stoppable_env = Env::with::<GetStopToken>(source.token());

    let write_stoppable = just(5)
        .unless_stop_requested()
        .write_env(stoppable_env.clone());
    assert_eq!(
        completion_signatures_of_sender(&write_stoppable),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    let write_never = just(5)
        .unless_stop_requested()
        .write_env(Env::with::<GetStopToken>(StopToken::Never));
    assert_eq!(
        completion_signatures_of_sender_with_env(&write_never, &stoppable_env),
        CompletionSignatures::value::<i32>()
    );

    let stop_when_never = just(5).unless_stop_requested().stop_when(StopToken::Never);
    assert_eq!(
        completion_signatures_of_sender(&stop_when_never),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender_with_env(&stop_when_never, &stoppable_env),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    let local = InplaceStopSource::new();
    let stop_when_local = just_error_as::<i32, _>(StopErr(7))
        .unless_stop_requested()
        .stop_when(local.token());
    assert_eq!(
        completion_signatures_of_sender(&stop_when_local),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn completion_signatures_of_materialize_and_stopped_as_optional_are_precise() {
    assert_eq!(
        completion_signatures_of_sender(&just(7).materialize()),
        CompletionSignatures::value::<Completion<i32, Infallible>>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).materialize()),
        CompletionSignatures::value::<Completion<i32, StopErr>>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, StopErr>().materialize()),
        CompletionSignatures::value::<Completion<i32, StopErr>>()
    );

    assert_eq!(
        completion_signatures_of_sender(&dematerialize(just(Completion::<i32, StopErr>::Value(7)))),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&dematerialize(just(
            Completion::<i32, Infallible>::Value(7)
        ))),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&dematerialize(just_stopped::<
            Completion<i32, StopErr>,
            Infallible,
        >())),
        CompletionSignatures::stopped()
    );

    assert_eq!(
        completion_signatures_of_sender(&just(7).stopped_as_optional()),
        CompletionSignatures::value::<Option<i32>>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, StopErr>().stopped_as_optional()),
        CompletionSignatures::value::<Option<i32>>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).stopped_as_optional()),
        CompletionSignatures::error::<StopErr>()
    );

    let sender = just(7)
        .then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) })
        .stopped_as_optional();
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<Option<i32>>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );
}

#[test]
fn completion_signatures_of_stopped_as_error_convert_stopped_to_error() {
    assert_eq!(
        completion_signatures_of_sender(&just(7).stopped_as_error(StopErr(-1))),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(
            &just_error_as::<i32, _>(StopErr(7)).stopped_as_error(StopErr(-1))
        ),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(
            &just_stopped::<i32, StopErr>().stopped_as_error(StopErr(-1))
        ),
        CompletionSignatures::error::<StopErr>()
    );

    let sender = just(7)
        .then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) })
        .stopped_as_error(StopErr(-1));
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );
}

#[test]
fn completion_signatures_of_value_wrapping_adaptors_preserve_error_and_stopped() {
    assert_eq!(
        completion_signatures_of_sender(&just(7).ignore_all_values()),
        CompletionSignatures::value::<()>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).ignore_all_values()),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, StopErr>().ignore_all_values()),
        CompletionSignatures::stopped()
    );

    assert_eq!(
        completion_signatures_of_sender(&just(7).into_tuple()),
        CompletionSignatures::value::<(i32,)>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).into_tuple()),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, StopErr>().into_tuple()),
        CompletionSignatures::stopped()
    );

    assert_eq!(
        completion_signatures_of_sender(&just(7).into_variant()),
        CompletionSignatures::value::<Variant<i32>>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).into_variant()),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, StopErr>().into_variant()),
        CompletionSignatures::stopped()
    );

    let sender = just(7)
        .then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) })
        .into_variant();
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<Variant<i32>>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );
}

#[test]
fn completion_signatures_of_asio_completion_token_preserve_callback_values() {
    assert_eq!(
        completion_signatures_of_sender(&asio_completion_token(just(AsioErrorCode::Success))),
        CompletionSignatures::new([
            CompletionSignature::value::<AsioErrorCode>(),
            CompletionSignature::stopped(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&asio_completion_token(just((
            AsioErrorCode::OperationAborted,
            7u32,
        )))),
        CompletionSignatures::new([
            CompletionSignature::value::<(AsioErrorCode, u32)>(),
            CompletionSignature::stopped(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&asio_completion_token(just_error_as::<AsioErrorCode, _>(
            AsioErrorCode::Other("initiation failed")
        ))),
        CompletionSignatures::error::<AsioSystemError>()
    );

    assert_eq!(
        completion_signatures_of_sender(&asio_completion_token(just_stopped::<
            AsioErrorCode,
            AsioErrorCode,
        >())),
        CompletionSignatures::stopped()
    );
}

#[test]
fn asio_initiate_reports_conservative_signatures() {
    let sender = asio_initiate(|| just(AsioErrorCode::Success));

    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<AsioErrorCode>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn asio_timer_wait_reports_asio_signatures_and_domain() {
    let sender = asio_timer_wait_after(
        TimedThreadContext::new().scheduler(),
        Duration::from_millis(1),
    );

    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<AsioErrorCode>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&asio_completion_token(sender)),
        CompletionSignatures::new([
            CompletionSignature::value::<AsioErrorCode>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );

    let use_sender = asio_use_sender(asio_timer_wait_after(
        TimedThreadContext::new().scheduler(),
        Duration::from_millis(1),
    ));
    assert_eq!(
        completion_signatures_of_sender(&use_sender),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        get_completion_domain::<SetValue, _>(&use_sender),
        Some(Domain::Default)
    );
}

#[test]
fn asio_post_reports_scheduler_signatures_and_domain() {
    let scheduler = AsioThreadPool::new(1).get_scheduler();
    let sender = asio_post(scheduler.clone());

    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("asio_thread_pool"))
    );

    let completion_token_sender = asio_completion_token(asio_post(scheduler.clone()));
    assert_eq!(
        completion_signatures_of_sender(&completion_token_sender),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::stopped(),
        ])
    );

    let use_sender = asio_use_sender(asio_post(scheduler));
    assert_eq!(
        completion_signatures_of_sender(&use_sender),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        get_completion_domain::<SetValue, _>(&use_sender),
        Some(Domain::named("asio_thread_pool"))
    );
}

#[test]
fn asio_completion_token_preserves_error_code_values() {
    assert_eq!(
        sync_wait(asio_completion_token(just(AsioErrorCode::Success))),
        Ok(Some(AsioErrorCode::Success))
    );
    assert_eq!(
        sync_wait(asio_completion_token(just(AsioErrorCode::OperationAborted))),
        Ok(Some(AsioErrorCode::OperationAborted))
    );
    assert_eq!(
        sync_wait(asio_completion_token(just((
            AsioErrorCode::OperationAborted,
            17u32,
        )))),
        Ok(Some((AsioErrorCode::OperationAborted, 17)))
    );
    assert_eq!(
        sync_wait(asio_completion_token(just_error_as::<AsioErrorCode, _>(
            AsioErrorCode::Other("initiation failed"),
        ))),
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "initiation failed"
        )))
    );
    assert_eq!(
        sync_wait(asio_completion_token(just_stopped::<
            AsioErrorCode,
            AsioErrorCode,
        >())),
        Ok(None)
    );
}

#[test]
fn asio_post_completion_token_and_use_sender_schedule_work() {
    let pool = AsioThreadPool::new(1);

    assert_eq!(
        sync_wait(asio_completion_token(asio_post(pool.get_scheduler()))),
        Ok(Some(()))
    );
    assert_eq!(
        sync_wait(asio_use_sender(asio_post(pool.get_scheduler()))),
        Ok(Some(()))
    );
}

#[test]
fn asio_timer_wait_completion_token_and_use_sender_observe_cancellation() {
    assert_eq!(
        sync_wait(asio_completion_token(asio_timer_wait_after(
            TimedThreadContext::new().scheduler(),
            Duration::from_millis(1),
        ))),
        Ok(Some(AsioErrorCode::Success))
    );
    assert_eq!(
        sync_wait(asio_use_sender(asio_timer_wait_after(
            TimedThreadContext::new().scheduler(),
            Duration::from_millis(1),
        ))),
        Ok(Some(()))
    );

    let completion_stop = InplaceStopSource::new();
    completion_stop.request_stop();
    assert_eq!(
        sync_wait_with_env(
            asio_completion_token(asio_timer_wait_after(
                TimedThreadContext::new().scheduler(),
                Duration::from_secs(5),
            )),
            Env::with::<GetStopToken>(completion_stop.token()),
        ),
        Ok(Some(AsioErrorCode::OperationAborted))
    );

    let use_sender_stop = InplaceStopSource::new();
    use_sender_stop.request_stop();
    assert_eq!(
        sync_wait_with_env(
            asio_use_sender(asio_timer_wait_after(
                TimedThreadContext::new().scheduler(),
                Duration::from_secs(5),
            )),
            Env::with::<GetStopToken>(use_sender_stop.token()),
        ),
        Ok(None)
    );
}

#[test]
fn asio_initiate_turns_initiation_panic_into_error_completion() {
    let completion_result = sync_wait(asio_completion_token(asio_initiate(|| -> Just<()> {
        panic!("Test");
    })));
    assert_eq!(
        completion_result,
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "initiation panic"
        )))
    );

    let use_sender_result = sync_wait(asio_use_sender(asio_initiate(|| -> Just<AsioErrorCode> {
        panic!("Test");
    })));
    assert_eq!(
        use_sender_result,
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "initiation panic"
        )))
    );
}

#[test]
fn completion_signatures_of_asio_catch_unwind_add_error_channel() {
    assert_eq!(
        completion_signatures_of_sender(&asio_catch_unwind(just(()))),
        CompletionSignatures::new([
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::value::<()>(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&asio_completion_token(asio_catch_unwind(just(())))),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::stopped(),
            CompletionSignature::error::<AsioSystemError>(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&asio_use_sender(asio_catch_unwind(just(
            AsioErrorCode::Success
        )))),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn asio_catch_unwind_turns_completion_panic_into_error_completion() {
    let completion_result = sync_wait(asio_completion_token(asio_catch_unwind(
        just(()).then(|()| -> () { panic!("Test") }),
    )));
    assert_eq!(
        completion_result,
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "completion panic"
        )))
    );

    let pool = AsioThreadPool::new(1);
    let posted_result = sync_wait(asio_completion_token(asio_catch_unwind(
        schedule(pool.get_scheduler()).then_on_completion(|()| -> () { panic!("Test") }),
    )));
    assert_eq!(
        posted_result,
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "completion panic"
        )))
    );

    let use_sender_result = sync_wait(asio_use_sender(asio_catch_unwind(
        just(AsioErrorCode::Success).then(|_| -> AsioErrorCode { panic!("Test") }),
    )));
    assert_eq!(
        use_sender_result,
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "completion panic"
        )))
    );
}

#[test]
fn asio_stop_callback_forwards_signatures_and_observes_cancellation() {
    assert_eq!(
        completion_signatures_of_sender(&asio_stop_callback(just(7), || {})),
        CompletionSignatures::value::<i32>()
    );

    let source = InplaceStopSource::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let sender = asio_completion_token(asio_stop_callback(
        asio_timer_wait_after(
            TimedThreadContext::new().scheduler(),
            Duration::from_secs(5),
        ),
        {
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
            }
        },
    ));
    let token = source.token();
    let handle =
        thread::spawn(move || sync_wait_with_env(sender, Env::with::<GetStopToken>(token)));

    thread::sleep(Duration::from_millis(20));
    assert!(source.request_stop());
    assert_eq!(
        handle.join().expect("asio stop callback wait panicked"),
        Ok(Some(AsioErrorCode::OperationAborted))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!source.request_stop());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn asio_stop_callback_is_released_after_completion_stopped_or_error() {
    let completed_source = InplaceStopSource::new();
    let completed_calls = Arc::new(AtomicUsize::new(0));
    assert_eq!(
        sync_wait_with_env(
            asio_completion_token(asio_stop_callback(just(()), {
                let completed_calls = completed_calls.clone();
                move || {
                    completed_calls.fetch_add(1, Ordering::SeqCst);
                }
            })),
            Env::with::<GetStopToken>(completed_source.token()),
        ),
        Ok(Some(()))
    );
    assert!(completed_source.request_stop());
    assert_eq!(completed_calls.load(Ordering::SeqCst), 0);

    let stopped_source = InplaceStopSource::new();
    let stopped_calls = Arc::new(AtomicUsize::new(0));
    assert_eq!(
        sync_wait_with_env(
            asio_completion_token(asio_stop_callback(just_stopped::<(), Infallible>(), {
                let stopped_calls = stopped_calls.clone();
                move || {
                    stopped_calls.fetch_add(1, Ordering::SeqCst);
                }
            })),
            Env::with::<GetStopToken>(stopped_source.token()),
        ),
        Ok(None)
    );
    assert!(stopped_source.request_stop());
    assert_eq!(stopped_calls.load(Ordering::SeqCst), 0);

    let error_source = InplaceStopSource::new();
    let error_calls = Arc::new(AtomicUsize::new(0));
    assert_eq!(
        sync_wait_with_env(
            asio_completion_token(asio_catch_unwind(asio_stop_callback(
                just(()).then(|()| -> () { panic!("Test") }),
                {
                    let error_calls = error_calls.clone();
                    move || {
                        error_calls.fetch_add(1, Ordering::SeqCst);
                    }
                },
            ))),
            Env::with::<GetStopToken>(error_source.token()),
        ),
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "completion panic"
        )))
    );
    assert!(error_source.request_stop());
    assert_eq!(error_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn completion_signatures_of_asio_use_sender_map_error_code_values() {
    assert_eq!(
        completion_signatures_of_sender(&asio_use_sender(just(AsioErrorCode::Success))),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&asio_use_sender(just((AsioErrorCode::Success, 7u32)))),
        CompletionSignatures::new([
            CompletionSignature::value::<u32>(),
            CompletionSignature::error::<AsioSystemError>(),
            CompletionSignature::stopped(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&asio_use_sender(just_error_as::<AsioErrorCode, _>(
            AsioErrorCode::Other("initiation failed"),
        ))),
        CompletionSignatures::error::<AsioSystemError>()
    );
}

#[test]
fn asio_use_sender_maps_success_cancellation_and_error_codes() {
    assert_eq!(
        sync_wait(asio_use_sender(just(AsioErrorCode::Success))),
        Ok(Some(()))
    );
    assert_eq!(
        sync_wait(asio_use_sender(just(AsioErrorCode::OperationAborted))),
        Ok(None)
    );
    assert_eq!(
        sync_wait(asio_use_sender(just(AsioErrorCode::OperationCanceled))),
        Ok(None)
    );
    assert_eq!(
        sync_wait(asio_use_sender(just(AsioErrorCode::NotEnoughMemory))),
        Err(AsioSystemError::new(AsioErrorCode::NotEnoughMemory))
    );
    assert_eq!(
        sync_wait(asio_use_sender(just((AsioErrorCode::Success, 17u32)))),
        Ok(Some(17))
    );
    assert_eq!(
        sync_wait(asio_use_sender(just(Ok::<_, AsioErrorCode>(23u32)))),
        Ok(Some(23))
    );
    assert_eq!(
        sync_wait(asio_use_sender(just(Err::<u32, _>(
            AsioErrorCode::NotEnoughMemory
        )))),
        Err(AsioSystemError::new(AsioErrorCode::NotEnoughMemory))
    );
    assert_eq!(
        sync_wait(asio_use_sender(just_error_as::<AsioErrorCode, _>(
            AsioErrorCode::Other("initiation failed"),
        ))),
        Err(AsioSystemError::new(AsioErrorCode::Other(
            "initiation failed"
        )))
    );
}

#[test]
fn completion_signatures_of_error_mapping_adaptors_are_precise() {
    assert_eq!(
        completion_signatures_of_sender(&just(7).map_error(|never| -> StopErr { match never {} })),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(
            &just_error_as::<i32, _>(EnvError::missing::<RequestId>()).map_error(StopErr::from)
        ),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, EnvError>().map_error(StopErr::from)),
        CompletionSignatures::stopped()
    );

    let then_result_sender =
        just(7).then_result(|value| -> Result<String, StopErr> { Ok(value.to_string()) });
    assert_eq!(
        completion_signatures_of_sender(&then_result_sender),
        CompletionSignatures::new([
            CompletionSignature::value::<String>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );

    let then_result_error = just_error_as::<i32, _>(StopErr(7))
        .then_result(|value| -> Result<String, StopErr> { Ok(value.to_string()) });
    assert_eq!(
        completion_signatures_of_sender(&then_result_error),
        CompletionSignatures::error::<StopErr>()
    );

    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).upon_error(|_| 0)),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just(7).upon_error(|never| match never {})),
        CompletionSignatures::value::<i32>()
    );

    let recovered = just(7)
        .then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) })
        .upon_error(|error| error.0);
    assert_eq!(
        completion_signatures_of_sender(&recovered),
        CompletionSignatures::value::<i32>()
    );
}

#[test]
fn completion_signatures_of_upon_stopped_convert_stopped_to_value() {
    assert_eq!(
        completion_signatures_of_sender(&just(1).upon_stopped(|| 2)),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, StopErr>().upon_stopped(|| 42)),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).upon_stopped(|| 42)),
        CompletionSignatures::error::<StopErr>()
    );

    let sender = just(41)
        .then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) })
        .upon_stopped(|| 0);
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );
}

#[test]
fn completion_signatures_of_let_adaptors_follow_reachable_source_channels() {
    let let_value_from_error = just_error_as::<i32, _>(StopErr(7))
        .let_value(|_| just("inner").map_error(|never| -> StopErr { match never {} }));
    assert_eq!(
        completion_signatures_of_sender(&let_value_from_error),
        CompletionSignatures::error::<StopErr>()
    );

    let let_value_from_stopped = just_stopped::<i32, StopErr>()
        .let_value(|_| just("inner").map_error(|never| -> StopErr { match never {} }));
    assert_eq!(
        completion_signatures_of_sender(&let_value_from_stopped),
        CompletionSignatures::stopped()
    );

    let let_error_from_value = just(13)
        .map_error(|never| -> StopErr { match never {} })
        .let_error(|_| just(99).map_error(|never| -> StopErr { match never {} }));
    assert_eq!(
        completion_signatures_of_sender(&let_error_from_value),
        CompletionSignatures::value::<i32>()
    );

    let let_stopped_from_value = just(13)
        .map_error(|never| -> StopErr { match never {} })
        .let_stopped(|| just(99).map_error(|never| -> StopErr { match never {} }));
    assert_eq!(
        completion_signatures_of_sender(&let_stopped_from_value),
        CompletionSignatures::value::<i32>()
    );
}

#[test]
fn completion_signatures_of_retry_and_split_forward_child_sender() {
    assert_eq!(
        completion_signatures_of_sender(&job_rs::retry_n(just(7), 3)),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::retry_n(just_error_as::<i32, _>(StopErr(7)), 3)),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::retry_n(just_stopped::<i32, StopErr>(), 3)),
        CompletionSignatures::stopped()
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let retry_sender = job_rs::retry_n(just(7).unless_stop_requested(), 3);
    assert_eq!(
        completion_signatures_of_sender_with_env(&retry_sender, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    let split_sender = just(7)
        .then_result(|value| -> Result<String, StopErr> { Ok(value.to_string()) })
        .split();
    assert_eq!(
        completion_signatures_of_sender(&split_sender),
        CompletionSignatures::new([
            CompletionSignature::value::<String>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let split_sender = just(7).unless_stop_requested().split();
    assert_eq!(
        completion_signatures_of_sender_with_env(&split_sender, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    let ensure_started_sender = just(7).unless_stop_requested().ensure_started();
    assert_eq!(
        completion_signatures_of_sender_with_env(&ensure_started_sender, &env),
        CompletionSignatures::value::<i32>()
    );
}

#[test]
fn completion_signatures_of_finally_follow_cleanup_override_semantics() {
    let value_then_cleanup_value = just(7).finally(just(()));
    assert_eq!(
        completion_signatures_of_sender(&value_then_cleanup_value),
        CompletionSignatures::value::<i32>()
    );

    let cleanup_value_as_stop_err = || just(()).map_error(|never| -> StopErr { match never {} });

    let error_then_cleanup_value =
        just_error_as::<i32, _>(StopErr(7)).finally(cleanup_value_as_stop_err());
    assert_eq!(
        completion_signatures_of_sender(&error_then_cleanup_value),
        CompletionSignatures::error::<StopErr>()
    );

    let value_or_error_then_cleanup_value = just(7)
        .then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) })
        .finally(cleanup_value_as_stop_err());
    assert_eq!(
        completion_signatures_of_sender(&value_or_error_then_cleanup_value),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );

    let stopped_then_cleanup_value =
        just_stopped::<i32, StopErr>().finally(cleanup_value_as_stop_err());
    assert_eq!(
        completion_signatures_of_sender(&stopped_then_cleanup_value),
        CompletionSignatures::stopped()
    );

    let cleanup_error = just(7)
        .map_error(|never| -> StopErr { match never {} })
        .finally(just_error_as::<(), _>(StopErr(9)));
    assert_eq!(
        completion_signatures_of_sender(&cleanup_error),
        CompletionSignatures::error::<StopErr>()
    );

    let cleanup_stopped =
        just_error_as::<i32, _>(StopErr(7)).finally(just_stopped::<(), StopErr>());
    assert_eq!(
        completion_signatures_of_sender(&cleanup_stopped),
        CompletionSignatures::stopped()
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let sender = just(7)
        .unless_stop_requested()
        .finally(just(()).unless_stop_requested());
    assert_eq!(
        completion_signatures_of_sender_with_env(&sender, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn completion_signatures_of_when_all_follow_child_senders() {
    assert_eq!(
        completion_signatures_of_sender(&when_all(())),
        CompletionSignatures::value::<()>()
    );

    let values = when_all((just(7), just("ok".to_owned())));
    assert_eq!(
        completion_signatures_of_sender(&values),
        CompletionSignatures::value::<(i32, String)>()
    );

    let value_or_error = when_all((
        just(7).then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) }),
        just("ok".to_owned()).map_error(|never| -> StopErr { match never {} }),
    ));
    assert_eq!(
        completion_signatures_of_sender(&value_or_error),
        CompletionSignatures::new([
            CompletionSignature::value::<(i32, String)>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );

    let stopped = when_all((
        just_stopped::<i32, StopErr>(),
        just("ok".to_owned()).map_error(|never| -> StopErr { match never {} }),
    ));
    assert_eq!(
        completion_signatures_of_sender(&stopped),
        CompletionSignatures::stopped()
    );

    let error_or_stopped = when_all((
        just_stopped::<i32, StopErr>(),
        just_error_as::<String, _>(StopErr(7)),
    ));
    assert_eq!(
        completion_signatures_of_sender(&error_or_stopped),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let source = InplaceStopSource::new();
    source.request_stop();
    let env = Env::with::<GetStopToken>(source.token());
    let plain_children = when_all((just(1), just(2)));
    assert_eq!(
        completion_signatures_of_sender_with_env(&plain_children, &env),
        CompletionSignatures::value::<(i32, i32)>()
    );

    let stop_aware_children = when_all((
        just(1).unless_stop_requested(),
        just(2).unless_stop_requested(),
    ));
    assert_eq!(
        completion_signatures_of_sender(&stop_aware_children),
        CompletionSignatures::new([
            CompletionSignature::value::<(i32, i32)>(),
            CompletionSignature::stopped(),
        ])
    );

    let empty_vec = job_rs::when_all_vec(Vec::<job_rs::Just<i32>>::new());
    assert_eq!(
        completion_signatures_of_sender(&empty_vec),
        CompletionSignatures::value::<Vec<i32>>()
    );

    fn ok_stop_err(value: i32) -> Result<i32, StopErr> {
        Ok(value)
    }

    let vec_sender = job_rs::when_all_vec(vec![
        just(1).then_result(ok_stop_err),
        just(2).then_result(ok_stop_err),
    ]);
    assert_eq!(
        completion_signatures_of_sender(&vec_sender),
        CompletionSignatures::new([
            CompletionSignature::value::<Vec<i32>>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );
}

#[test]
fn completion_signatures_of_when_any_follow_child_senders() {
    assert_eq!(
        completion_signatures_of_sender(&when_any(())),
        CompletionSignatures::stopped()
    );

    assert_eq!(
        completion_signatures_of_sender(&when_any((just(7),))),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&when_any((just_stopped::<i32, StopErr>(),))),
        CompletionSignatures::stopped()
    );

    let value_or_error =
        when_any((just(7).then_result(|value| -> Result<i32, StopErr> { Ok(value + 1) }),));
    assert_eq!(
        completion_signatures_of_sender(&value_or_error),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let two_values = when_any((just(7), just("ok".to_owned())));
    assert_eq!(
        completion_signatures_of_sender(&two_values),
        CompletionSignatures::new([
            CompletionSignature::value::<Either<i32, String>>(),
            CompletionSignature::stopped(),
        ])
    );

    let value_or_indexed_error =
        when_any((just_error_as::<i32, _>(StopErr(7)), just("ok".to_owned())));
    assert_eq!(
        completion_signatures_of_sender(&value_or_indexed_error),
        CompletionSignatures::new([
            CompletionSignature::value::<Either<i32, String>>(),
            CompletionSignature::error::<Either<StopErr, Infallible>>(),
            CompletionSignature::stopped(),
        ])
    );

    let stopped_only = when_any((
        just_stopped::<i32, StopErr>(),
        just_stopped::<String, EnvError>(),
    ));
    assert_eq!(
        completion_signatures_of_sender(&stopped_only),
        CompletionSignatures::stopped()
    );

    let empty_vec = when_any_vec(Vec::<job_rs::Just<i32>>::new());
    assert_eq!(
        completion_signatures_of_sender(&empty_vec),
        CompletionSignatures::stopped()
    );

    let value_vec = when_any_vec(vec![just(1), just(2)]);
    assert_eq!(
        completion_signatures_of_sender(&value_vec),
        CompletionSignatures::new([
            CompletionSignature::value::<job_rs::Indexed<i32>>(),
            CompletionSignature::stopped(),
        ])
    );

    fn ok_stop_err(value: i32) -> Result<i32, StopErr> {
        Ok(value)
    }

    let result_vec = when_any_vec(vec![
        just(1).then_result(ok_stop_err),
        just(2).then_result(ok_stop_err),
    ]);
    assert_eq!(
        completion_signatures_of_sender(&result_vec),
        CompletionSignatures::new([
            CompletionSignature::value::<job_rs::Indexed<i32>>(),
            CompletionSignature::error::<job_rs::Indexed<StopErr>>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn bwos_lifo_queue_observers_and_basic_owner_steal_paths() {
    let queue = BwosLifoQueue::<i32>::new(8, 2);
    assert_eq!(queue.block_size(), 2);
    assert_eq!(queue.num_blocks(), 8);
    assert_eq!(queue.pop_back(), None);
    assert_eq!(queue.steal_front(), None);

    let queue = BwosLifoQueue::new(8, 2);
    assert!(queue.push_back(1));
    assert_eq!(queue.pop_back(), Some(1));
    assert_eq!(queue.pop_back(), None);

    let queue = BwosLifoQueue::new(8, 2);
    assert!(queue.push_back(1));
    assert_eq!(queue.steal_front(), None);
    assert_eq!(queue.pop_back(), Some(1));

    let queue = BwosLifoQueue::new(8, 2);
    assert!(queue.push_back(1));
    assert!(queue.push_back(2));
    assert_eq!(queue.pop_back(), Some(2));
    assert_eq!(queue.pop_back(), Some(1));
    assert_eq!(queue.pop_back(), None);

    let queue = BwosLifoQueue::new(8, 2);
    assert!(queue.push_back(1));
    assert!(queue.push_back(2));
    assert!(queue.push_back(1));
    assert_eq!(queue.steal_front(), Some(1));
    assert_eq!(queue.steal_front(), Some(2));
    assert_eq!(queue.steal_front(), None);
    assert_eq!(queue.pop_back(), Some(1));
    assert_eq!(queue.pop_back(), None);

    let queue = BwosLifoQueue::new(8, 2);
    assert!(queue.push_back(1));
    assert!(queue.push_back(2));
    assert!(queue.push_back(1));
    assert!(queue.push_back(2));
    assert_eq!(queue.steal_front(), Some(1));
    assert_eq!(queue.pop_back(), Some(2));
    assert_eq!(queue.pop_back(), Some(1));
    assert_eq!(queue.pop_back(), Some(2));
    assert_eq!(queue.pop_back(), None);
}

#[test]
fn bwos_lifo_queue_reports_full_and_wraps_after_stealing() {
    let queue = BwosLifoQueue::new(1, 1);
    assert!(queue.push_back(1));
    assert!(!queue.push_back(2));
    assert_eq!(queue.steal_front(), None);
    assert_eq!(queue.pop_back(), Some(1));
    assert_eq!(queue.pop_back(), None);

    let queue = BwosLifoQueue::new(2, 1);
    assert!(queue.push_back(1));
    assert_eq!(queue.steal_front(), None);
    assert_eq!(queue.pop_back(), Some(1));
    assert_eq!(queue.pop_back(), None);

    assert!(queue.push_back(1));
    assert!(queue.push_back(2));
    assert!(!queue.push_back(1));
    assert_eq!(queue.steal_front(), Some(1));
    assert_eq!(queue.steal_front(), None);
    assert_eq!(queue.pop_back(), Some(2));
    assert_eq!(queue.pop_back(), None);

    assert!(queue.push_back(1));
    assert_eq!(queue.pop_back(), Some(1));
    assert_eq!(queue.pop_back(), None);
}

#[test]
fn bwos_lifo_queue_round_counter_wraparound_shape() {
    let queue = BwosLifoQueue::new(4, 2);
    let mut stolen = Vec::new();
    let total_items = queue.num_blocks() * queue.block_size() * 3;

    for value in 1..=total_items {
        if !queue.push_back(value) {
            while let Some(item) = queue.steal_front() {
                stolen.push(item);
            }
            assert!(queue.push_back(value));
        }
    }

    assert_eq!(stolen, (1..=stolen.len()).collect::<Vec<_>>());

    let mut remaining = Vec::new();
    while let Some(item) = queue.pop_back() {
        remaining.push(item);
    }
    assert!(remaining.windows(2).all(|pair| pair[0] > pair[1]));
    assert_eq!(stolen.len() + remaining.len(), total_items);
    assert_eq!(queue.pop_back(), None);
}

#[test]
fn bwos_lifo_queue_concurrent_owner_and_thieves_conserve_items() {
    const NUM_ITEMS: usize = 10_000;
    const NUM_THIEVES: usize = 2;
    let queue = BwosLifoQueue::new(16, 32);
    let done = Arc::new(AtomicBool::new(false));
    let owner_popped = Arc::new(AtomicUsize::new(0));
    let total_stolen = Arc::new(AtomicUsize::new(0));

    let owner = thread::spawn({
        let queue = queue.clone();
        let done = done.clone();
        let owner_popped = owner_popped.clone();
        move || {
            for value in 1..=NUM_ITEMS {
                while !queue.push_back(value) {
                    if queue.pop_back().is_some() {
                        owner_popped.fetch_add(1, Ordering::SeqCst);
                    }
                }
                if value % 100 == 0 && queue.pop_back().is_some() {
                    owner_popped.fetch_add(1, Ordering::SeqCst);
                }
            }
            done.store(true, Ordering::SeqCst);
        }
    });

    let thieves = (0..NUM_THIEVES)
        .map(|_| {
            let queue = queue.clone();
            let done = done.clone();
            let total_stolen = total_stolen.clone();
            thread::spawn(move || {
                while !done.load(Ordering::SeqCst) {
                    if queue.steal_front().is_some() {
                        total_stolen.fetch_add(1, Ordering::SeqCst);
                    }
                }
                while queue.steal_front().is_some() {
                    total_stolen.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect::<Vec<_>>();

    owner.join().expect("owner panicked");
    for thief in thieves {
        thief.join().expect("thief panicked");
    }

    let mut remaining = 0;
    while queue.pop_back().is_some() {
        remaining += 1;
    }

    assert_eq!(
        owner_popped.load(Ordering::SeqCst) + total_stolen.load(Ordering::SeqCst) + remaining,
        NUM_ITEMS
    );
}

#[test]
fn bwos_lifo_queue_concurrent_stealing_has_no_duplicates() {
    const NUM_ITEMS: usize = 2_000;
    const NUM_THIEVES: usize = 4;
    let queue = BwosLifoQueue::new(32, 64);

    for value in 1..=NUM_ITEMS {
        assert!(queue.push_back(value));
    }

    let stolen = Arc::new(Mutex::new(Vec::<usize>::new()));
    let thieves = (0..NUM_THIEVES)
        .map(|_| {
            let queue = queue.clone();
            let stolen = stolen.clone();
            thread::spawn(move || {
                while let Some(value) = queue.steal_front() {
                    stolen.lock().expect("stolen list poisoned").push(value);
                }
            })
        })
        .collect::<Vec<_>>();

    for thief in thieves {
        thief.join().expect("thief panicked");
    }

    let stolen = stolen.lock().expect("stolen list poisoned");
    let unique = stolen.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(unique.len(), stolen.len());
    assert!(stolen.len() <= NUM_ITEMS);
}

#[test]
fn bwos_lifo_queue_high_contention_conserves_all_pushed_items() {
    const NUM_ITEMS: usize = 5_000;
    const NUM_THIEVES: usize = 4;
    let queue = BwosLifoQueue::new(16, 32);
    let done = Arc::new(AtomicBool::new(false));
    let pushed = Arc::new(AtomicUsize::new(0));
    let stolen = Arc::new(AtomicUsize::new(0));

    let owner = thread::spawn({
        let queue = queue.clone();
        let done = done.clone();
        let pushed = pushed.clone();
        move || {
            for value in 1..=NUM_ITEMS {
                loop {
                    if queue.push_back(value) {
                        pushed.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    thread::yield_now();
                }
            }
            done.store(true, Ordering::SeqCst);
        }
    });

    let thieves = (0..NUM_THIEVES)
        .map(|_| {
            let queue = queue.clone();
            let done = done.clone();
            let stolen = stolen.clone();
            thread::spawn(move || {
                loop {
                    if queue.steal_front().is_some() {
                        stolen.fetch_add(1, Ordering::SeqCst);
                    } else if done.load(Ordering::SeqCst) {
                        break;
                    } else {
                        thread::yield_now();
                    }
                }
            })
        })
        .collect::<Vec<_>>();

    owner.join().expect("owner panicked");
    for thief in thieves {
        thief.join().expect("thief panicked");
    }

    let mut remaining = 0;
    while queue.pop_back().is_some() {
        remaining += 1;
    }

    assert_eq!(pushed.load(Ordering::SeqCst), NUM_ITEMS);
    assert_eq!(stolen.load(Ordering::SeqCst) + remaining, NUM_ITEMS);
}

#[test]
fn bwos_lifo_queue_block_wraparound_with_active_stealer_conserves_items() {
    const NUM_BLOCKS: usize = 4;
    const BLOCK_SIZE: usize = 8;
    const ROUNDS: usize = 5;
    let queue = BwosLifoQueue::new(NUM_BLOCKS, BLOCK_SIZE);
    let active = Arc::new(AtomicBool::new(true));
    let stolen = Arc::new(AtomicUsize::new(0));
    let owner_popped = Arc::new(AtomicUsize::new(0));
    let pushed = Arc::new(AtomicUsize::new(0));

    let thief = thread::spawn({
        let queue = queue.clone();
        let active = active.clone();
        let stolen = stolen.clone();
        move || {
            while active.load(Ordering::SeqCst) {
                if queue.steal_front().is_some() {
                    stolen.fetch_add(1, Ordering::SeqCst);
                } else {
                    thread::yield_now();
                }
            }
        }
    });

    for round in 0..ROUNDS {
        for offset in 0..(NUM_BLOCKS * BLOCK_SIZE) {
            let value = round * NUM_BLOCKS * BLOCK_SIZE + offset + 1;
            while !queue.push_back(value) {
                if queue.pop_back().is_some() {
                    owner_popped.fetch_add(1, Ordering::SeqCst);
                }
            }
            pushed.fetch_add(1, Ordering::SeqCst);
        }
    }

    active.store(false, Ordering::SeqCst);
    thief.join().expect("thief panicked");

    let mut remaining = 0;
    while queue.pop_back().is_some() {
        remaining += 1;
    }

    assert_eq!(
        owner_popped.load(Ordering::SeqCst) + stolen.load(Ordering::SeqCst) + remaining,
        pushed.load(Ordering::SeqCst)
    );
}

#[test]
fn bwos_lifo_queue_steal_during_wraparound_conserves_items() {
    const NUM_BLOCKS: usize = 4;
    const BLOCK_SIZE: usize = 4;
    const ROUNDS: usize = 3;
    let queue = BwosLifoQueue::new(NUM_BLOCKS, BLOCK_SIZE);
    let owner_done = Arc::new(AtomicBool::new(false));
    let stolen = Arc::new(AtomicUsize::new(0));

    let thief = thread::spawn({
        let queue = queue.clone();
        let owner_done = owner_done.clone();
        let stolen = stolen.clone();
        move || {
            while !owner_done.load(Ordering::SeqCst) {
                if queue.steal_front().is_some() {
                    stolen.fetch_add(1, Ordering::SeqCst);
                } else {
                    thread::yield_now();
                }
            }
            while queue.steal_front().is_some() {
                stolen.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    for round in 0..ROUNDS {
        for offset in 0..(NUM_BLOCKS * BLOCK_SIZE) {
            let value = round * 100 + offset + 1;
            while !queue.push_back(value) {
                thread::yield_now();
            }
        }
    }

    owner_done.store(true, Ordering::SeqCst);
    thief.join().expect("thief panicked");

    let mut remaining = 0;
    while queue.pop_back().is_some() {
        remaining += 1;
    }

    assert!(stolen.load(Ordering::SeqCst) > 0);
    assert_eq!(
        stolen.load(Ordering::SeqCst) + remaining,
        NUM_BLOCKS * BLOCK_SIZE * ROUNDS
    );
}

#[test]
fn bwos_lifo_queue_takeover_grant_shape_conserves_items() {
    const NUM_BLOCKS: usize = 4;
    const BLOCK_SIZE: usize = 16;
    const ITERATIONS: usize = 200;
    let queue = BwosLifoQueue::new(NUM_BLOCKS, BLOCK_SIZE);
    let owner_done = Arc::new(AtomicBool::new(false));
    let pushed = Arc::new(AtomicUsize::new(0));
    let owner_popped = Arc::new(AtomicUsize::new(0));
    let stolen = Arc::new(AtomicUsize::new(0));

    let owner = thread::spawn({
        let queue = queue.clone();
        let owner_done = owner_done.clone();
        let pushed = pushed.clone();
        let owner_popped = owner_popped.clone();
        move || {
            for iteration in 0..ITERATIONS {
                for offset in 0..BLOCK_SIZE {
                    let value = iteration * BLOCK_SIZE + offset + 1;
                    while !queue.push_back(value) {
                        thread::yield_now();
                    }
                    pushed.fetch_add(1, Ordering::SeqCst);
                }
                for _ in 0..(BLOCK_SIZE / 2) {
                    if queue.pop_back().is_some() {
                        owner_popped.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            owner_done.store(true, Ordering::SeqCst);
        }
    });

    let thief = thread::spawn({
        let queue = queue.clone();
        let owner_done = owner_done.clone();
        let stolen = stolen.clone();
        move || {
            while !owner_done.load(Ordering::SeqCst) {
                if queue.steal_front().is_some() {
                    stolen.fetch_add(1, Ordering::SeqCst);
                } else {
                    thread::yield_now();
                }
            }
            while queue.steal_front().is_some() {
                stolen.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    owner.join().expect("owner panicked");
    thief.join().expect("thief panicked");

    let mut remaining = 0;
    while queue.pop_back().is_some() {
        remaining += 1;
    }

    assert_eq!(
        owner_popped.load(Ordering::SeqCst) + stolen.load(Ordering::SeqCst) + remaining,
        pushed.load(Ordering::SeqCst)
    );
}

#[test]
fn readme_parallel_square_pipeline() {
    let scheduler = get_parallel_scheduler();
    let work = when_all((
        on(scheduler, just(0).then(square)),
        on(scheduler, just(1).then(square)),
        on(scheduler, just(2).then(square)),
    ));

    assert_eq!(sync_wait(work), Ok(Some((0, 1, 4))));
}

#[test]
fn upon_error_turns_error_completion_into_value_completion() {
    let work = just_error_as::<usize, _>("missing").upon_error(|error| error.len());
    assert_eq!(sync_wait(work), Ok(Some(7)));
}

#[test]
fn let_stopped_recovers_from_stopped_completion() {
    let work = just_stopped::<i32, Infallible>().let_stopped(|| just(42));
    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[test]
fn split_when_all_reuses_one_lazy_input() {
    let input = just("scene".to_owned()).split();
    let work = when_all((
        input.clone().then(|image| format!("canny / {image}")),
        input.clone().then(|image| format!("sobel / {image}")),
        input.then(|image| format!("prewitt / {image}")),
    ));

    assert_eq!(
        sync_wait(work),
        Ok(Some((
            "canny / scene".to_owned(),
            "sobel / scene".to_owned(),
            "prewitt / scene".to_owned()
        )))
    );
}

#[test]
fn rrd_split_static_thread_pool_scheduled_value_is_consumable_once() {
    let pool = StaticThreadPool::new(1);
    let split = schedule(pool.get_scheduler()).then(|()| 42).split();

    assert_eq!(sync_wait(split), Ok(Some(42)));
}

#[test]
fn when_all_accepts_five_senders_like_stdexec_variadic_example() {
    let work = when_all((just(2), just(3), just(5), just(7), just(11)))
        .then(|(a, b, c, d, e)| a + b + c + d + e);

    assert_eq!(sync_wait(work), Ok(Some(28)));
}

#[derive(Debug, Clone, Copy)]
struct RequestId;

impl Query for RequestId {
    type Value = u64;
}

#[derive(Debug, Clone, Copy)]
struct TenantId;

impl Query for TenantId {
    type Value = &'static str;
}

#[derive(Debug, Clone, Copy)]
struct NonForwardingQuery;

impl Query for NonForwardingQuery {
    type Value = ();
    const FORWARDING: bool = false;
}

macro_rules! define_env_query {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy)]
        struct $name;

        impl Query for $name {
            type Value = usize;
        }
    };
}

define_env_query!(EnvQuery0);
define_env_query!(EnvQuery1);
define_env_query!(EnvQuery2);
define_env_query!(EnvQuery3);
define_env_query!(EnvQuery4);
define_env_query!(EnvQuery5);
define_env_query!(EnvQuery6);
define_env_query!(EnvQuery7);
define_env_query!(EnvQuery8);
define_env_query!(EnvQuery9);
define_env_query!(EnvQuery10);
define_env_query!(EnvQuery11);
define_env_query!(EnvQuery12);

#[derive(Clone)]
struct ProbeSenderDomain {
    domain: Domain,
    starts: Arc<AtomicUsize>,
}

struct ProbeDomainSender<S> {
    sender: S,
    domain: Domain,
    starts: Arc<AtomicUsize>,
}

impl<S> SenderDomain<S> for ProbeSenderDomain
where
    S: Sender,
{
    type Sender = ProbeDomainSender<S>;

    fn apply_sender(self, sender: S) -> Self::Sender {
        ProbeDomainSender {
            sender,
            domain: self.domain,
            starts: self.starts,
        }
    }
}

impl<S> Sender for ProbeDomainSender<S>
where
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender
            .env()
            .merge(Env::with::<GetDomain>(self.domain.clone()))
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.sender
            .submit_with_env(env.merge(Env::with::<GetDomain>(self.domain)))
    }
}

#[derive(Clone)]
struct BulkHijackDomain {
    calls: Arc<AtomicUsize>,
    value: &'static str,
}

impl<S, F> SenderDomain<Bulk<S, F>> for BulkHijackDomain
where
    S: Sender<Output = String, Error = Infallible>,
    F: FnMut(usize, &mut String) + Send + 'static,
{
    type Sender = Just<String>;

    fn apply_sender(self, _sender: Bulk<S, F>) -> Self::Sender {
        self.calls.fetch_add(1, Ordering::SeqCst);
        just(self.value.to_owned())
    }
}

#[derive(Clone)]
struct BulkChunkedHijackDomain {
    calls: Arc<AtomicUsize>,
    value: &'static str,
}

impl<S, F> SenderDomain<BulkChunked<S, F>> for BulkChunkedHijackDomain
where
    S: Sender<Output = String, Error = Infallible>,
    F: FnMut(usize, usize, &mut String) + Send + 'static,
{
    type Sender = Just<String>;

    fn apply_sender(self, _sender: BulkChunked<S, F>) -> Self::Sender {
        self.calls.fetch_add(1, Ordering::SeqCst);
        just(self.value.to_owned())
    }
}

#[derive(Clone)]
struct RecordingParallelBackend {
    schedules: Arc<AtomicUsize>,
    spawns: Arc<AtomicUsize>,
}

impl ParallelSchedulerBackend for RecordingParallelBackend {
    fn schedule(&self) -> Completion<(), Infallible> {
        self.schedules.fetch_add(1, Ordering::SeqCst);
        Completion::Value(())
    }

    fn spawn(&self, job: Box<dyn FnOnce() + Send + 'static>) {
        self.spawns.fetch_add(1, Ordering::SeqCst);
        let _ = thread::spawn(job);
    }
}

#[derive(Clone)]
struct CustomSyncWaitDomain {
    calls: Arc<AtomicUsize>,
}

impl<S> SyncWaitDomain<S> for CustomSyncWaitDomain
where
    S: Sender<Output = String, Error = Infallible>,
{
    type Output = String;
    type Error = Infallible;

    fn sync_wait(self, _sender: S, _env: Env) -> Result<Option<Self::Output>, Self::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Some("ciao".to_owned()))
    }
}

impl<S> SyncWaitWithVariantDomain<S> for CustomSyncWaitDomain
where
    S: Sender<Output = String, Error = Infallible>,
{
    type Output = Either<i32, String>;
    type Error = Infallible;

    fn sync_wait_with_variant(
        self,
        _sender: S,
        _env: Env,
    ) -> Result<Option<Self::Output>, Self::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Some(Either::Right("ciao_multi".to_owned())))
    }
}

#[derive(Clone, Copy)]
struct EnvEchoSyncWaitDomain;

impl<S> SyncWaitDomain<S> for EnvEchoSyncWaitDomain
where
    S: Sender<Output = u64, Error = EnvError>,
{
    type Output = u64;
    type Error = EnvError;

    fn sync_wait(self, _sender: S, env: Env) -> Result<Option<Self::Output>, Self::Error> {
        env.require::<RequestId>().map(Some)
    }
}

#[derive(Clone)]
struct CustomStartDetachedDomain {
    calls: Arc<AtomicUsize>,
    observed_request: Arc<AtomicUsize>,
}

impl<S> StartDetachedDomain<S> for CustomStartDetachedDomain
where
    S: Sender,
{
    fn start_detached(self, _sender: S, env: Env) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(request) = env.query::<RequestId>() {
            self.observed_request
                .store(request as usize, Ordering::SeqCst);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StopErr(i32);

impl From<Infallible> for StopErr {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

impl From<EnvError> for StopErr {
    fn from(_error: EnvError) -> Self {
        StopErr(-1)
    }
}

#[derive(Debug, Clone, Copy)]
struct BareSender;

impl Sender for BareSender {
    type Output = ();
    type Error = Infallible;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        Completion::Value(())
    }
}

#[derive(Clone)]
struct RepeatStep {
    counter: Arc<AtomicUsize>,
    fail_at: Option<usize>,
    stop_at: Option<usize>,
}

impl RepeatStep {
    fn new(counter: Arc<AtomicUsize>) -> Self {
        Self {
            counter,
            fail_at: None,
            stop_at: None,
        }
    }

    fn fail_at(mut self, iteration: usize) -> Self {
        self.fail_at = Some(iteration);
        self
    }

    fn stop_at(mut self, iteration: usize) -> Self {
        self.stop_at = Some(iteration);
        self
    }
}

impl Sender for RepeatStep {
    type Output = ();
    type Error = StopErr;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        let iteration = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_at == Some(iteration) {
            Completion::Error(StopErr(iteration as i32))
        } else if self.stop_at == Some(iteration) {
            Completion::Stopped
        } else {
            Completion::Value(())
        }
    }
}

#[derive(Clone)]
struct FailsBeforeSuccess {
    remaining_errors: Arc<AtomicUsize>,
}

impl Sender for FailsBeforeSuccess {
    type Output = ();
    type Error = StopErr;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        match self
            .remaining_errors
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            }) {
            Ok(previous) => Completion::Error(StopErr(previous as i32)),
            Err(0) => Completion::Value(()),
            Err(previous) => Completion::Error(StopErr(previous as i32)),
        }
    }
}

#[derive(Clone)]
struct EnvRecordingReceiver<T, E> {
    env: Env,
    completion: Arc<Mutex<Option<Completion<T, E>>>>,
}

impl<T, E> EnvRecordingReceiver<T, E> {
    fn new(env: Env) -> Self {
        Self {
            env,
            completion: Arc::new(Mutex::new(None)),
        }
    }

    fn completion(&self) -> Option<Completion<T, E>>
    where
        T: Clone,
        E: Clone,
    {
        self.completion
            .lock()
            .expect("receiver completion poisoned")
            .clone()
    }
}

impl<T, E> Receiver<T, E> for EnvRecordingReceiver<T, E> {
    fn env(&self) -> Env {
        self.env.clone()
    }

    fn set_value(self, value: T) {
        *self
            .completion
            .lock()
            .expect("receiver completion poisoned") = Some(Completion::Value(value));
    }

    fn set_error(self, error: E) {
        *self
            .completion
            .lock()
            .expect("receiver completion poisoned") = Some(Completion::Error(error));
    }

    fn set_stopped(self) {
        *self
            .completion
            .lock()
            .expect("receiver completion poisoned") = Some(Completion::Stopped);
    }
}

struct PendingValueFuture {
    ready: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
    value: Option<i32>,
}

impl PendingValueFuture {
    fn new(ready: Arc<AtomicBool>, waker: Arc<Mutex<Option<Waker>>>, value: i32) -> Self {
        Self {
            ready,
            waker,
            value: Some(value),
        }
    }
}

impl Future for PendingValueFuture {
    type Output = i32;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.ready.load(Ordering::SeqCst) {
            Poll::Ready(self.value.take().expect("pending value already completed"))
        } else {
            *self.waker.lock().expect("pending future waker poisoned") = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

struct PollFlagFuture {
    polled: Arc<AtomicBool>,
    value: i32,
}

impl Future for PollFlagFuture {
    type Output = i32;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.polled.store(true, Ordering::SeqCst);
        Poll::Ready(self.value)
    }
}

#[test]
fn read_env_reads_value_from_write_env_overlay() {
    let work = read_env::<RequestId>()
        .then(|request_id| request_id + 1)
        .write_env(Env::with::<RequestId>(41));

    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[test]
fn apply_sender_uses_custom_domain_transform() {
    let starts = Arc::new(AtomicUsize::new(0));
    let domain_value = Domain::named("probe-domain");
    let domain = ProbeSenderDomain {
        domain: domain_value.clone(),
        starts: starts.clone(),
    };

    let transformed = apply_sender(domain, get_domain());

    assert_eq!(sync_wait(transformed), Ok(Some(domain_value)));
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[test]
fn sender_ext_apply_domain_uses_custom_domain_transform() {
    let starts = Arc::new(AtomicUsize::new(0));
    let domain_value = Domain::named("method-domain");
    let domain = ProbeSenderDomain {
        domain: domain_value.clone(),
        starts: starts.clone(),
    };

    let transformed = get_domain().apply_domain(domain);

    assert_eq!(sync_wait(transformed), Ok(Some(domain_value)));
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[test]
fn sender_domain_can_replace_bulk_sender_without_running_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let body_calls = Arc::new(AtomicUsize::new(0));
    let sender = just("hello".to_owned()).bulk(3, {
        let body_calls = body_calls.clone();
        move |_index, value| {
            body_calls.fetch_add(1, Ordering::SeqCst);
            value.push('!');
        }
    });
    let transformed = sender.apply_domain(BulkHijackDomain {
        calls: calls.clone(),
        value: "hijacked",
    });

    assert_eq!(sync_wait(transformed), Ok(Some("hijacked".to_owned())));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn sender_domain_can_replace_bulk_chunked_sender_without_running_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let body_calls = Arc::new(AtomicUsize::new(0));
    let sender = just("hello".to_owned()).bulk_chunked(3, {
        let body_calls = body_calls.clone();
        move |_begin, _end, value| {
            body_calls.fetch_add(1, Ordering::SeqCst);
            value.push('!');
        }
    });
    let transformed = sender.apply_domain(BulkChunkedHijackDomain {
        calls: calls.clone(),
        value: "chunked",
    });

    assert_eq!(sync_wait(transformed), Ok(Some("chunked".to_owned())));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn sync_wait_with_domain_can_be_customized() {
    let calls = Arc::new(AtomicUsize::new(0));
    let domain = CustomSyncWaitDomain {
        calls: calls.clone(),
    };
    let sender = just_from(|| -> String { panic!("custom sync_wait domain should bypass sender") });

    assert_eq!(
        sync_wait_with_domain(domain, sender),
        Ok(Some("ciao".to_owned()))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn sync_wait_with_domain_and_env_passes_root_env_to_custom_domain() {
    let result = sync_wait_with_domain_and_env(
        EnvEchoSyncWaitDomain,
        read_env::<RequestId>(),
        Env::with::<RequestId>(42),
    );

    assert_eq!(result, Ok(Some(42)));
}

#[test]
fn sync_wait_with_variant_with_domain_can_be_customized() {
    let calls = Arc::new(AtomicUsize::new(0));
    let domain = CustomSyncWaitDomain {
        calls: calls.clone(),
    };
    let sender = just_from(|| -> String {
        panic!("custom sync_wait_with_variant domain should bypass sender")
    });

    assert_eq!(
        sync_wait_with_variant_with_domain(domain, sender),
        Ok(Some(Either::Right("ciao_multi".to_owned())))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn start_detached_with_domain_and_env_can_be_customized() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed_request = Arc::new(AtomicUsize::new(0));
    let domain = CustomStartDetachedDomain {
        calls: calls.clone(),
        observed_request: observed_request.clone(),
    };
    let sender =
        just_from(|| -> () { panic!("custom start_detached domain should bypass sender") });

    start_detached_with_domain_and_env(domain, sender, Env::with::<RequestId>(42));

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(observed_request.load(Ordering::SeqCst), 42);
}

#[test]
fn sync_wait_uses_sender_operation_customization() {
    let calls = Arc::new(AtomicUsize::new(0));
    let sender = customize_sync_wait(
        just_from(|| -> String { panic!("custom sync_wait should bypass sender") }),
        {
            let calls = calls.clone();
            move |_sender, env| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(env.query::<RequestId>(), Some(42));
                Ok(Some("ciao".to_owned()))
            }
        },
    );

    assert_eq!(
        sync_wait_with_env(sender, Env::with::<RequestId>(42)),
        Ok(Some("ciao".to_owned()))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn sync_wait_with_env_uses_root_operation_customization() {
    let calls = Arc::new(AtomicUsize::new(0));
    let customization = SyncWaitCustomization::new({
        let calls = calls.clone();
        move |_sender: BareSender, env| {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(env.query::<RequestId>(), Some(7));
            Ok(Some(()))
        }
    });
    let env = Env::with::<GetSyncWaitCustomization<BareSender>>(customization)
        .merge(Env::with::<RequestId>(7));

    assert_eq!(sync_wait_with_env(BareSender, env), Ok(Some(())));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn sync_wait_with_variant_uses_sender_operation_customization() {
    let calls = Arc::new(AtomicUsize::new(0));
    let sender = customize_sync_wait_with_variant(
        just_from(|| -> String { panic!("custom sync_wait_with_variant should bypass sender") }),
        {
            let calls = calls.clone();
            move |_sender, env| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(env.query::<RequestId>(), Some(11));
                Ok(Some(Variant::Value("ciao_multi".to_owned())))
            }
        },
    );

    assert_eq!(
        sync_wait_with_variant_with_env(sender, Env::with::<RequestId>(11)),
        Ok(Some(Variant::Value("ciao_multi".to_owned())))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn sync_wait_with_variant_with_env_uses_root_operation_customization() {
    let calls = Arc::new(AtomicUsize::new(0));
    let customization = SyncWaitWithVariantCustomization::new({
        let calls = calls.clone();
        move |_sender: BareSender, env| {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(env.query::<RequestId>(), Some(13));
            Ok(Some(Variant::Value(())))
        }
    });
    let env = Env::with::<GetSyncWaitWithVariantCustomization<BareSender>>(customization)
        .merge(Env::with::<RequestId>(13));

    assert_eq!(
        sync_wait_with_variant_with_env(BareSender, env),
        Ok(Some(Variant::Value(())))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn start_detached_uses_sender_operation_customization() {
    let calls = Arc::new(AtomicUsize::new(0));
    let sender = customize_start_detached(
        just_from(|| -> () { panic!("custom start_detached should bypass sender") }),
        {
            let calls = calls.clone();
            move |_sender, env| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(env.query::<RequestId>(), None);
            }
        },
    );

    start_detached(sender);

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn start_detached_with_env_uses_root_operation_customization() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed_request = Arc::new(AtomicUsize::new(0));
    let customization = StartDetachedCustomization::new({
        let calls = calls.clone();
        let observed_request = observed_request.clone();
        move |_sender: BareSender, env| {
            calls.fetch_add(1, Ordering::SeqCst);
            if let Some(request) = env.query::<RequestId>() {
                observed_request.store(request as usize, Ordering::SeqCst);
            }
        }
    });
    let env = Env::with::<GetStartDetachedCustomization<BareSender>>(customization)
        .merge(Env::with::<RequestId>(42));

    start_detached_with_env(BareSender, env);

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(observed_request.load(Ordering::SeqCst), 42);
}

#[test]
fn connect_forwards_receiver_environment_to_sender() {
    let receiver = EnvRecordingReceiver::<u64, _>::new(Env::with::<RequestId>(42));
    let observed = receiver.clone();

    read_env::<RequestId>().connect(receiver).start();

    assert_eq!(observed.completion(), Some(Completion::Value(42)));
}

#[test]
fn connect_and_start_cpo_helpers_drive_operation_state() {
    let receiver = EnvRecordingReceiver::<u64, Infallible>::new(Env::new());
    let observed = receiver.clone();
    let operation = connect(just(41).then(|value| value + 1), receiver);

    start(operation);

    assert_eq!(observed.completion(), Some(Completion::Value(42)));
}

#[test]
fn receiver_cpo_helpers_deliver_value_error_and_stopped() {
    let value_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_value = value_receiver.clone();
    set_value(value_receiver, 42);
    assert_eq!(observed_value.completion(), Some(Completion::Value(42)));

    let error_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_error = error_receiver.clone();
    set_error(error_receiver, StopErr(7));
    assert_eq!(
        observed_error.completion(),
        Some(Completion::Error(StopErr(7)))
    );

    let stopped_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_stopped = stopped_receiver.clone();
    set_stopped(stopped_receiver);
    assert_eq!(observed_stopped.completion(), Some(Completion::Stopped));
}

#[test]
fn any_receiver_ref_forwards_value_error_and_stopped() {
    let value_receiver = EnvRecordingReceiver::<i32, Infallible>::new(Env::new());
    let observed_value = value_receiver.clone();
    just(42)
        .connect(AnyReceiverRef::new(value_receiver))
        .start();
    assert_eq!(observed_value.completion(), Some(Completion::Value(42)));

    let error_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_error = error_receiver.clone();
    just_error_as::<i32, _>(StopErr(7))
        .connect(AnyReceiverRef::new(error_receiver))
        .start();
    assert_eq!(
        observed_error.completion(),
        Some(Completion::Error(StopErr(7)))
    );

    let stopped_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_stopped = stopped_receiver.clone();
    just_stopped::<i32, StopErr>()
        .connect(AnyReceiverRef::new(stopped_receiver))
        .start();
    assert_eq!(observed_stopped.completion(), Some(Completion::Stopped));
}

#[test]
fn any_receiver_ref_forwards_receiver_environment() {
    let receiver = EnvRecordingReceiver::<u64, _>::new(Env::with::<RequestId>(99));
    let observed = receiver.clone();
    let erased = AnyReceiverRef::new(receiver);

    read_env::<RequestId>().connect(erased).start();

    assert_eq!(observed.completion(), Some(Completion::Value(99)));
}

#[test]
fn cloned_any_receiver_ref_targets_same_receiver() {
    let receiver = EnvRecordingReceiver::<i32, Infallible>::new(Env::new());
    let observed = receiver.clone();
    let erased = AnyReceiverRef::new(receiver);

    just(21).connect(erased.clone()).start();
    assert_eq!(observed.completion(), Some(Completion::Value(21)));

    just(42).connect(erased).start();
    assert_eq!(observed.completion(), Some(Completion::Value(42)));
}

#[test]
fn read_env_reports_missing_custom_query() {
    let error = sync_wait(read_env::<RequestId>()).expect_err("query should be missing");
    assert!(error.query().contains("RequestId"));
}

#[test]
fn standard_env_queries_have_rust_defaults() {
    assert_eq!(sync_wait(read_env::<GetAllocator>()), Ok(Some(Allocator)));
    assert_eq!(
        sync_wait(read_env::<GetFrameAllocator>()).map(|value| value.map(|frame| frame.kind())),
        Ok(Some(FrameAllocatorKind::SimpleAllocator))
    );
    assert_eq!(
        sync_wait(read_env::<GetDomain>()),
        Ok(Some(Domain::Default))
    );

    let token = sync_wait(read_env::<GetStopToken>())
        .expect("stop token read failed")
        .expect("stop token sender stopped");
    assert!(matches!(token, StopToken::Never));
    assert!(!token.stop_possible());
    assert!(!token.stop_requested());
}

#[test]
fn env_query_factory_helpers_read_standard_queries() {
    assert_eq!(sync_wait(get_allocator()), Ok(Some(Allocator)));
    assert_eq!(
        sync_wait(get_frame_allocator()).map(|value| value.map(|frame| frame.kind())),
        Ok(Some(FrameAllocatorKind::SimpleAllocator))
    );
    assert_eq!(sync_wait(get_domain()), Ok(Some(Domain::Default)));

    let token = sync_wait(get_stop_token())
        .expect("stop token read failed")
        .expect("stop token sender stopped");
    assert!(matches!(token, StopToken::Never));
    assert!(!token.stop_possible());
    assert!(!token.stop_requested());
}

#[test]
fn memory_resource_adaptor_allocates_and_releases_storage() {
    let resource = MemoryResourceAdaptor::from_allocator(Allocator);
    assert_eq!(resource.kind(), MemoryResourceAdaptorKind::SimpleAllocator);
    assert_eq!(resource.outstanding_allocations(), 0);
    assert_eq!(resource.outstanding_bytes(), 0);

    {
        let block = resource.allocate(64, 8);
        assert!(!block.as_ptr().is_null());
        assert_eq!(block.len(), 64);
        assert_eq!(block.align(), 8);
        assert!(block.is_aligned_to(8));
        assert_eq!(resource.outstanding_allocations(), 1);
        assert_eq!(resource.outstanding_bytes(), 64);
    }

    assert_eq!(resource.outstanding_allocations(), 0);
    assert_eq!(resource.outstanding_bytes(), 0);
}

#[test]
fn memory_resource_adaptor_models_constructible_resource_sources() {
    let sources = [
        (
            MemoryResourceAdaptor::from_allocator(Allocator),
            MemoryResourceAdaptorKind::SimpleAllocator,
        ),
        (
            MemoryResourceAdaptor::from_custom_allocator("custom_allocator"),
            MemoryResourceAdaptorKind::CustomAllocator("custom_allocator"),
        ),
        (
            MemoryResourceAdaptor::from_memory_resource(),
            MemoryResourceAdaptorKind::MemoryResource,
        ),
        (
            MemoryResourceAdaptor::new(),
            MemoryResourceAdaptorKind::MemoryResource,
        ),
    ];

    for (resource, kind) in sources {
        assert_eq!(resource.kind(), kind);
        let clone = resource.clone();
        {
            let block = clone.allocate(4, 4);
            assert!(!block.as_ptr().is_null());
            assert!(block.is_aligned_to(4));
            assert_eq!(resource.outstanding_allocations(), 1);
            assert_eq!(clone.outstanding_bytes(), 4);
        }
        assert_eq!(resource.outstanding_allocations(), 0);
        assert_eq!(clone.outstanding_bytes(), 0);
        assert_eq!(clone.kind(), kind);
    }
}

#[test]
fn memory_resource_adaptor_supports_over_alignment() {
    let resource = MemoryResourceAdaptor::new();
    assert_eq!(resource.kind(), MemoryResourceAdaptorKind::MemoryResource);

    for align in [1usize, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048] {
        let block = resource.allocate(10, align);
        assert!(
            block.is_aligned_to(align),
            "block {:p} was not aligned to {align}",
            block.as_ptr()
        );
    }

    assert_eq!(resource.outstanding_allocations(), 0);
    assert_eq!(resource.outstanding_bytes(), 0);
}

#[test]
fn frame_allocator_models_allocator_and_memory_resource_construction() {
    let simple = FrameAllocator::from_allocator(Allocator);
    assert_eq!(simple.kind(), FrameAllocatorKind::SimpleAllocator);
    assert!(!simple.uses_allocator_construction());
    assert_eq!(simple.construct_leading_probe(42).used_allocator, false);
    assert_eq!(simple.construct_trailing_probe(42).used_allocator, false);
    let simple_frame = simple.allocate_frame(32, 16);
    assert!(simple_frame.is_aligned_to(16));
    drop(simple_frame);

    let resource = MemoryResourceAdaptor::new();
    let frame = FrameAllocator::from_memory_resource(resource.clone());
    assert_eq!(frame.kind(), FrameAllocatorKind::MemoryResource);
    assert!(frame.uses_allocator_construction());
    assert_eq!(frame.construct_leading_probe(7).value, 7);
    assert!(frame.construct_leading_probe(7).used_allocator);
    assert!(frame.construct_trailing_probe(7).used_allocator);

    {
        let block = frame.allocate_frame(48, 32);
        assert!(block.is_aligned_to(32));
        assert_eq!(resource.outstanding_allocations(), 1);
    }
    assert_eq!(resource.outstanding_allocations(), 0);
}

#[test]
fn frame_allocator_rebound_allocation_constructs_and_destroys_values() {
    let simple = FrameAllocator::from_allocator(Allocator);
    let mut leading = simple.allocate_rebound::<AllocatorConstructionProbe>();
    assert!(leading.is_aligned());
    assert!(leading.len() >= std::mem::size_of::<AllocatorConstructionProbe>());
    assert!(!leading.is_constructed());
    assert_eq!(leading.construct(simple.construct_leading_probe(42)), None);
    assert_eq!(
        leading.get(),
        Some(&AllocatorConstructionProbe {
            used_allocator: false,
            value: 42
        })
    );
    assert_eq!(
        leading.destroy(),
        Some(AllocatorConstructionProbe {
            used_allocator: false,
            value: 42
        })
    );
    assert!(!leading.is_constructed());

    let resource = MemoryResourceAdaptor::new();
    let frame = FrameAllocator::from_memory_resource(resource.clone());
    {
        let mut trailing = frame.allocate_rebound::<AllocatorConstructionProbe>();
        assert_eq!(resource.outstanding_allocations(), 1);
        assert_eq!(trailing.construct(frame.construct_trailing_probe(7)), None);
        assert_eq!(
            trailing.get(),
            Some(&AllocatorConstructionProbe {
                used_allocator: true,
                value: 7
            })
        );
        if let Some(probe) = trailing.get_mut() {
            probe.value += 1;
        }
        assert_eq!(
            trailing.destroy(),
            Some(AllocatorConstructionProbe {
                used_allocator: true,
                value: 8
            })
        );
    }
    assert_eq!(resource.outstanding_allocations(), 0);

    {
        let constructed = frame.construct_rebound(frame.construct_leading_probe(11));
        assert!(constructed.is_constructed());
        assert_eq!(resource.outstanding_allocations(), 1);
    }
    assert_eq!(resource.outstanding_allocations(), 0);
}

#[test]
fn scheduler_queries_are_read_from_receiver_environment() {
    let scheduler = any_scheduler(InlineScheduler);
    let work = read_env::<GetScheduler>().then(|scheduler| {
        assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
        42
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetScheduler>(scheduler)),
        Ok(Some(42))
    );
}

#[test]
fn scheduler_query_factory_helpers_read_receiver_environment() {
    let scheduler = any_scheduler(InlineScheduler);
    let delegation_scheduler = scheduler.clone();
    let delegatee_scheduler = scheduler.clone();

    let work = when_all((
        just(42).map_error(|never| -> EnvError { match never {} }),
        get_scheduler(),
        get_delegation_scheduler(),
        get_delegatee_scheduler(),
        get_stop_token(),
    ))
    .then(
        |(value, scheduler, delegation_scheduler, delegatee_scheduler, token)| {
            assert_eq!(value, 42);
            assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
            assert_eq!(sync_wait(schedule(delegation_scheduler)), Ok(Some(())));
            assert_eq!(sync_wait(schedule(delegatee_scheduler)), Ok(Some(())));
            assert!(!token.stop_requested());
            value
        },
    );

    let env = Env::with::<GetScheduler>(scheduler)
        .merge(Env::with::<GetDelegationScheduler>(delegation_scheduler))
        .merge(Env::with::<GetDelegateeScheduler>(delegatee_scheduler));
    assert_eq!(sync_wait_with_env(work, env), Ok(Some(42)));
}

#[test]
fn delegation_scheduler_queries_are_read_from_receiver_environment() {
    let scheduler = any_scheduler(InlineScheduler);
    let alias_scheduler = scheduler.clone();

    let work = read_env::<GetDelegationScheduler>().then(|scheduler| {
        assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
        13
    });
    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetDelegationScheduler>(scheduler)),
        Ok(Some(13))
    );

    let alias_work = read_env::<GetDelegateeScheduler>().then(|scheduler| {
        assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
        17
    });
    assert_eq!(
        sync_wait_with_env(
            alias_work,
            Env::with::<GetDelegateeScheduler>(alias_scheduler)
        ),
        Ok(Some(17))
    );
}

#[test]
fn sync_wait_supplies_default_scheduler_queries() {
    let scheduler = sync_wait(get_scheduler())
        .expect("default scheduler query failed")
        .expect("default scheduler query stopped");
    assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));

    let delegation_scheduler = sync_wait(get_delegation_scheduler())
        .expect("default delegation scheduler query failed")
        .expect("default delegation scheduler query stopped");
    assert_eq!(sync_wait(schedule(delegation_scheduler)), Ok(Some(())));

    let delegatee_scheduler = sync_wait(get_delegatee_scheduler())
        .expect("default delegatee scheduler query failed")
        .expect("default delegatee scheduler query stopped");
    assert_eq!(sync_wait(schedule(delegatee_scheduler)), Ok(Some(())));
}

#[test]
fn sync_wait_with_env_prefers_explicit_scheduler_queries() {
    let counting = counting_scheduler(InlineScheduler);
    let scheduler = sync_wait_with_env(
        get_scheduler(),
        Env::with::<GetScheduler>(any_scheduler(counting.clone())),
    )
    .expect("explicit scheduler query failed")
    .expect("explicit scheduler query stopped");

    assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
    assert_eq!(counting.schedule_count(), 1);
}

#[test]
fn write_env_overrides_parent_environment() {
    let work = read_env::<RequestId>().write_env(Env::with::<RequestId>(7));

    assert_eq!(
        sync_wait_with_env(work, Env::with::<RequestId>(1)),
        Ok(Some(7))
    );
}

#[test]
fn write_env_overrides_domain_query() {
    let work = read_env::<GetDomain>().write_env(Env::with::<GetDomain>(Domain::named("gpu")));

    assert_eq!(sync_wait(work), Ok(Some(Domain::named("gpu"))));
}

#[test]
fn get_env_reads_write_env_overlay() {
    let sender = read_env::<RequestId>().write_env(Env::with::<RequestId>(42));

    assert_eq!(get_env(&sender).query::<RequestId>(), Some(42));
}

#[test]
fn write_env_overlay_reaches_child_through_continues_on_and_erasure() {
    let context = SingleThreadContext::new();
    let observed = Arc::new(AtomicBool::new(false));
    let sender = read_env::<GetAllocator>()
        .then({
            let observed = observed.clone();
            move |allocator| {
                assert_eq!(allocator, Allocator);
                observed.store(true, Ordering::SeqCst);
            }
        })
        .continues_on(context.scheduler())
        .boxed()
        .write_env(Env::with::<GetAllocator>(Allocator));

    assert_eq!(sync_wait(sender), Ok(Some(())));
    assert!(observed.load(Ordering::SeqCst));
}

#[test]
fn common_domain_matches_stdexec_domain_rules() {
    assert_eq!(
        common_domain(vec![Domain::named("gpu"), Domain::named("gpu")]),
        Domain::named("gpu")
    );
    assert_eq!(
        common_domain(vec![
            Domain::default_derived("thread_pool"),
            Domain::default_derived("parallel_runtime"),
        ]),
        Domain::Default
    );
    assert_eq!(
        common_domain(vec![
            Domain::named("gpu"),
            Domain::default_derived("thread_pool"),
        ]),
        Domain::Indeterminate(vec!["gpu", "thread_pool"])
    );
}

#[test]
fn when_all_sender_env_combines_child_domains() {
    let sender = when_all((
        just(1).write_env(Env::with::<GetDomain>(Domain::default_derived(
            "thread_pool",
        ))),
        just(2).write_env(Env::with::<GetDomain>(Domain::default_derived(
            "parallel_runtime",
        ))),
    ));

    assert_eq!(get_env(&sender).query::<GetDomain>(), Some(Domain::Default));
}

#[test]
fn when_all_sender_env_marks_incompatible_child_domains_indeterminate() {
    let sender = when_all((
        just(1).write_env(Env::with::<GetDomain>(Domain::named("gpu"))),
        just(2).write_env(Env::with::<GetDomain>(Domain::default_derived(
            "thread_pool",
        ))),
    ));

    assert_eq!(
        get_env(&sender).query::<GetDomain>(),
        Some(Domain::Indeterminate(vec!["gpu", "thread_pool"]))
    );
}

#[test]
fn when_all_sender_env_merges_child_properties() {
    let sender = when_all((
        just(1).write_env(Env::with::<RequestId>(7)),
        just(2).write_env(Env::with::<TenantId>("blue")),
    ));
    let env = get_env(&sender);

    assert_eq!(env.query::<RequestId>(), Some(7));
    assert_eq!(env.query::<TenantId>(), Some("blue"));
}

#[test]
fn when_all_sender_env_combines_scheduler_completion_domains() {
    let pool = StaticThreadPool::new(2);
    let sender = when_all((
        schedule(pool.get_scheduler()),
        schedule(pool.get_scheduler_on_thread(0)),
    ));

    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("static_thread_pool"))
    );
    assert_eq!(
        get_env(&sender).query::<GetDomain>(),
        Some(Domain::named("static_thread_pool"))
    );
}

#[test]
fn completion_behavior_with_env_uses_receiver_behavior_for_bare_sender() {
    assert_eq!(
        get_completion_behavior_with_env::<SetValue, _>(
            &BareSender,
            Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::ASYNCHRONOUS)
        ),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );
}

#[test]
fn completion_behavior_with_env_prefers_sender_behavior() {
    assert_eq!(
        get_completion_behavior_with_env::<SetValue, _>(
            &just(()),
            Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::ASYNCHRONOUS)
        ),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
}

#[test]
fn completion_scheduler_with_env_uses_receiver_scheduler_for_inline_sender() {
    let receiver_scheduler = any_scheduler(InlineScheduler);
    let scheduler = get_completion_scheduler_with_env::<Infallible, _>(
        &just(()),
        Env::with::<job_rs::GetCompletionScheduler>(receiver_scheduler.clone()),
    )
    .expect("receiver env should provide completion scheduler");

    assert!(scheduler == receiver_scheduler);
}

#[test]
fn completion_scheduler_with_env_prefers_sender_scheduler() {
    let pool = StaticThreadPool::new(1);
    let sender_scheduler = any_scheduler(pool.get_scheduler());
    let receiver_scheduler = any_scheduler(InlineScheduler);
    let sender = schedule(sender_scheduler.clone());
    let scheduler = get_completion_scheduler_with_env::<Infallible, _>(
        &sender,
        Env::with::<job_rs::GetCompletionScheduler>(receiver_scheduler),
    )
    .expect("sender env should provide completion scheduler");

    assert!(scheduler == sender_scheduler);
}

#[test]
fn completion_domain_with_env_uses_receiver_domain_for_inline_sender() {
    assert_eq!(get_completion_domain::<SetValue, _>(&just(13)), None);
    assert_eq!(
        get_completion_domain_with_env::<SetValue, _>(
            &just(13),
            Env::with::<GetDomain>(Domain::named("receiver"))
        ),
        Some(Domain::named("receiver"))
    );
}

#[test]
fn completion_domain_with_env_uses_receiver_completion_domain() {
    assert_eq!(
        get_completion_domain_with_env::<SetValue, _>(
            &just(13),
            Env::with::<GetCompletionDomain<SetValue>>(Domain::named("receiver_value"))
        ),
        Some(Domain::named("receiver_value"))
    );
    assert_eq!(
        get_completion_domain_with_env::<SetStopped, _>(
            &just_stopped::<i32, Infallible>(),
            Env::with::<GetCompletionDomain<SetStopped>>(Domain::named("receiver_stopped"))
        ),
        Some(Domain::named("receiver_stopped"))
    );
}

#[test]
fn completion_domain_with_env_prefers_sender_domain_over_receiver_domain() {
    let sender = schedule(domain_scheduler(InlineScheduler, Domain::named("sender")));
    let env = Env::with::<GetCompletionDomain<SetValue>>(Domain::named("receiver"))
        .merge(Env::with::<GetDomain>(Domain::named("receiver_fallback")));

    assert_eq!(
        get_completion_domain_with_env::<SetValue, _>(&sender, env),
        Some(Domain::named("sender"))
    );
}

#[test]
fn when_any_sender_env_merges_child_properties_and_domains() {
    let first_env = make_env(
        Env::with::<RequestId>(7),
        Env::with::<GetDomain>(Domain::default_derived("first")),
    );
    let second_env = make_env(
        Env::with::<TenantId>("blue"),
        Env::with::<GetDomain>(Domain::default_derived("second")),
    );
    let sender = when_any((just(1).write_env(first_env), just(2).write_env(second_env)));
    let env = get_env(&sender);

    assert_eq!(env.query::<RequestId>(), Some(7));
    assert_eq!(env.query::<TenantId>(), Some("blue"));
    assert_eq!(env.query::<GetDomain>(), Some(Domain::Default));
}

#[test]
fn when_any_vec_sender_env_merges_child_properties() {
    let sender = when_any_vec(vec![
        just(1).write_env(Env::with::<RequestId>(7)),
        just(2).write_env(Env::with::<TenantId>("blue")),
    ]);
    let env = get_env(&sender);

    assert_eq!(env.query::<RequestId>(), Some(7));
    assert_eq!(env.query::<TenantId>(), Some("blue"));
}

#[test]
fn make_env_merges_and_overwrites_properties() {
    let env = Env::with::<RequestId>(42);
    let env = make_env(env, Env::with::<TenantId>("blue"));

    assert_eq!(env.query::<RequestId>(), Some(42));
    assert_eq!(env.query::<TenantId>(), Some("blue"));

    let env = make_env(env, Env::with::<RequestId>(44));
    assert_eq!(env.query::<RequestId>(), Some(44));
    assert_eq!(env.query::<TenantId>(), Some("blue"));
}

#[test]
fn compose_envs_flattens_nested_child_envs_left_to_right() {
    let child = compose_envs([
        Env::with::<RequestId>(42),
        Env::with::<NonForwardingQuery>(()),
    ]);
    let env = compose_envs([
        child,
        Env::with::<TenantId>("blue"),
        Env::with::<RequestId>(44),
    ]);

    assert_eq!(env.query::<RequestId>(), Some(44));
    assert_eq!(env.query::<TenantId>(), Some("blue"));
    assert_eq!(env.query::<NonForwardingQuery>(), Some(()));
}

#[test]
fn compose_envs_preserves_nested_forwarding_filter_shape() {
    let env = compose_envs([
        compose_envs([
            Env::with::<RequestId>(42),
            Env::with::<NonForwardingQuery>(()),
        ]),
        Env::with::<TenantId>("blue"),
    ]);

    let forwarded = forwarding_env(env);
    assert_eq!(forwarded.query::<RequestId>(), Some(42));
    assert_eq!(forwarded.query::<TenantId>(), Some("blue"));
    assert_eq!(forwarded.query::<NonForwardingQuery>(), None);
}

#[test]
fn compose_envs_supports_many_child_envs() {
    let env = compose_envs([
        Env::with::<EnvQuery0>(0),
        Env::with::<EnvQuery1>(1),
        Env::with::<EnvQuery2>(2),
        Env::with::<EnvQuery3>(3),
        Env::with::<EnvQuery4>(4),
        Env::with::<EnvQuery5>(5),
        Env::with::<EnvQuery6>(6),
        Env::with::<EnvQuery7>(7),
        Env::with::<EnvQuery8>(8),
        Env::with::<EnvQuery9>(9),
        Env::with::<EnvQuery10>(10),
        Env::with::<EnvQuery11>(11),
        Env::with::<EnvQuery12>(12),
    ]);

    assert_eq!(env.query::<EnvQuery0>(), Some(0));
    assert_eq!(env.query::<EnvQuery1>(), Some(1));
    assert_eq!(env.query::<EnvQuery2>(), Some(2));
    assert_eq!(env.query::<EnvQuery3>(), Some(3));
    assert_eq!(env.query::<EnvQuery4>(), Some(4));
    assert_eq!(env.query::<EnvQuery5>(), Some(5));
    assert_eq!(env.query::<EnvQuery6>(), Some(6));
    assert_eq!(env.query::<EnvQuery7>(), Some(7));
    assert_eq!(env.query::<EnvQuery8>(), Some(8));
    assert_eq!(env.query::<EnvQuery9>(), Some(9));
    assert_eq!(env.query::<EnvQuery10>(), Some(10));
    assert_eq!(env.query::<EnvQuery11>(), Some(11));
    assert_eq!(env.query::<EnvQuery12>(), Some(12));
}

#[test]
fn forwarding_env_filters_non_forwarding_queries() {
    let env = make_env(
        Env::with::<RequestId>(42),
        Env::with::<NonForwardingQuery>(()),
    );
    let forwarded = forwarding_env(env.clone());

    assert_eq!(env.query::<RequestId>(), Some(42));
    assert_eq!(env.query::<NonForwardingQuery>(), Some(()));
    assert_eq!(forwarded.query::<RequestId>(), Some(42));
    assert_eq!(forwarded.query::<NonForwardingQuery>(), None);
}

#[test]
fn without_removes_one_environment_property() {
    let env = make_env(Env::with::<RequestId>(42), Env::with::<TenantId>("blue"));
    let env = without::<RequestId>(env);

    assert_eq!(env.query::<RequestId>(), None);
    assert_eq!(env.query::<TenantId>(), Some("blue"));
}

#[test]
fn unless_stop_requested_uses_stop_token_from_env() {
    let source = InplaceStopSource::new();
    source.request_stop();

    let work = just(42)
        .unless_stop_requested()
        .write_env(Env::with::<GetStopToken>(source.token()));

    assert_eq!(sync_wait(work), Ok(None));
}

#[test]
fn read_env_can_observe_inplace_stop_token() {
    let source = InplaceStopSource::new();
    let work = read_env::<GetStopToken>()
        .then(|token| token.stop_requested())
        .write_env(Env::with::<GetStopToken>(source.token()));

    assert_eq!(sync_wait(work), Ok(Some(false)));
    source.request_stop();

    let work = read_env::<GetStopToken>()
        .then(|token| matches!(token, StopToken::Inplace(_)) && token.stop_requested())
        .write_env(Env::with::<GetStopToken>(source.token()));

    assert_eq!(sync_wait(work), Ok(Some(true)));
}

fn assert_stoppable_token<T>()
where
    T: StoppableToken,
{
}

fn assert_unstoppable_token<T>()
where
    T: UnstoppableToken,
{
}

fn assert_never_stop_callback_type<F>(callback: StopCallbackFor<NeverStopToken, F>)
where
    F: Fn() + Send + Sync + 'static,
{
    let _: NeverStopCallback<F> = callback;
}

fn register_stop_token_callback<F>(token: &StopToken, callback: F) -> StopCallbackFor<StopToken, F>
where
    F: Fn() + Send + Sync + 'static,
{
    StoppableToken::register_callback(token, callback)
}

#[test]
fn stop_token_concepts_model_never_and_dynamic_tokens() {
    assert_stoppable_token::<NeverStopToken>();
    assert_unstoppable_token::<NeverStopToken>();
    assert_stoppable_token::<StopToken>();

    assert!(stoppable_token::<NeverStopToken>());
    assert!(unstoppable_token::<NeverStopToken>());
    assert!(stoppable_token::<StopToken>());
    assert!(!unstoppable_token::<StopToken>());

    let never = NeverStopToken;
    assert!(!never.stop_possible());
    assert!(!never.stop_requested());

    let calls = Arc::new(AtomicUsize::new(0));
    let callback = never.register_callback({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
        }
    });
    assert_never_stop_callback_type(callback);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let token = StopToken::from(never);
    assert!(!token.stop_possible());
    assert!(!token.stop_requested());
}

#[test]
fn stoppable_token_trait_registers_dynamic_callbacks() {
    let source = InplaceStopSource::new();
    let token = source.token();
    let calls = Arc::new(AtomicUsize::new(0));
    let _callback = register_stop_token_callback(&token, {
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
        }
    });

    assert!(StoppableToken::stop_possible(&token));
    assert!(!StoppableToken::stop_requested(&token));
    assert!(source.request_stop());
    assert!(StoppableToken::stop_requested(&token));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn get_env_reads_stop_when_token_overlay() {
    let source = InplaceStopSource::new();
    let sender = read_env::<GetStopToken>().stop_when(source.token());
    let token = get_env(&sender)
        .query::<GetStopToken>()
        .expect("stop_when sender env should expose stop token");

    assert!(token.stop_possible());
    assert!(!token.stop_requested());
    source.request_stop();
    assert!(token.stop_requested());
}

#[test]
fn stop_when_sender_env_fuses_child_stop_token() {
    let parent = InplaceStopSource::new();
    let local = InplaceStopSource::new();
    let sender = read_env::<GetStopToken>()
        .write_env(Env::with::<GetStopToken>(parent.token()))
        .stop_when(local.token());
    let token = get_env(&sender)
        .query::<GetStopToken>()
        .expect("stop_when sender env should fuse stop tokens");

    assert!(token.stop_possible());
    parent.request_stop();
    assert!(token.stop_requested());
}

#[test]
fn inplace_stop_callback_runs_when_stop_is_requested() {
    let source = InplaceStopSource::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let _callback = source.token().register_callback({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
        }
    });

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(source.request_stop());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!source.request_stop());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn inplace_stop_callback_registered_after_stop_runs_immediately() {
    let source = InplaceStopSource::new();
    assert!(source.request_stop());
    let calls = Arc::new(AtomicUsize::new(0));

    let _callback = source.token().register_callback({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
        }
    });

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn dropping_stop_callback_unregisters_it() {
    let source = InplaceStopSource::new();
    let calls = Arc::new(AtomicUsize::new(0));
    {
        let _callback = source.token().register_callback({
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
            }
        });
    }

    assert!(source.request_stop());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn joined_stop_token_callback_runs_once() {
    let first = InplaceStopSource::new();
    let second = InplaceStopSource::new();
    let token = first.token().join(second.token());
    let calls = Arc::new(AtomicUsize::new(0));
    let _callback = token.register_callback({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
        }
    });

    assert!(first.request_stop());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(second.request_stop());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn create_wraps_async_callback_value_api() {
    let work = create::<i32, Infallible, _>(|ctx| {
        thread::spawn(move || ctx.set_value(3));
    });

    assert_eq!(sync_wait(work), Ok(Some(3)));
}

#[test]
fn function_sender_flattens_factory_sender() {
    let work = function(|| just(42));

    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[test]
fn function_sender_forwards_error_and_stopped_completions() {
    let error = function(|| just_error_as::<i32, _>(StopErr(7)));
    assert_eq!(sync_wait(error), Err(StopErr(7)));

    let stopped = function(|| just_stopped::<i32, StopErr>());
    assert_eq!(sync_wait(stopped), Ok(None));
}

#[test]
fn function_sender_reads_environment_when_submitted() {
    let work = function(read_env::<RequestId>).write_env(Env::with::<RequestId>(42));

    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[test]
fn function_sender_can_be_cloned_when_factory_is_clone() {
    let calls = Arc::new(AtomicUsize::new(0));
    let work = function({
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            just(5)
        }
    });

    assert_eq!(sync_wait(work.clone()), Ok(Some(5)));
    assert_eq!(sync_wait(work), Ok(Some(5)));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn task_sender_runs_async_value_future() {
    let work = task(async { Completion::<i32, Infallible>::Value(42) });

    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[test]
fn task_sender_forwards_error_and_stopped_completions() {
    let error = task(async { Completion::<i32, StopErr>::Error(StopErr(9)) });
    assert_eq!(sync_wait(error), Err(StopErr(9)));

    let stopped = task(async { Completion::<i32, StopErr>::Stopped });
    assert_eq!(sync_wait(stopped), Ok(None));
}

#[test]
fn task_completion_signatures_report_value_error_and_stopped() {
    let infallible = task(async { Completion::<i32, Infallible>::Value(42) });
    assert_eq!(
        completion_signatures_of_sender(&infallible),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    let fallible = task(async { Completion::<i32, StopErr>::Error(StopErr(9)) });
    assert_eq!(
        completion_signatures_of_sender(&fallible),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let env_task = task_with_env(|_env| async { Completion::<u64, EnvError>::Value(7) });
    assert_eq!(
        completion_signatures_of_sender_with_env(&env_task, &Env::with::<RequestId>(42)),
        CompletionSignatures::new([
            CompletionSignature::value::<u64>(),
            CompletionSignature::error::<EnvError>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn task_ref_preserves_shared_reference_identity() {
    let shared = Arc::new(Mutex::new(41));
    let future_value = shared.clone();
    let expected_in_then = shared.clone();
    let expected_after = shared.clone();

    let work =
        task_ref(async move { Completion::<Arc<Mutex<i32>>, Infallible>::Value(future_value) })
            .then(move |value| {
                assert!(Arc::ptr_eq(&value, &expected_in_then));
                *value.lock().expect("task_ref value poisoned") += 1;
                value
            });

    let result = sync_wait(work)
        .expect("task_ref failed")
        .expect("task_ref stopped");
    assert!(Arc::ptr_eq(&result, &expected_after));
    assert_eq!(*expected_after.lock().expect("task_ref value poisoned"), 42);
}

#[test]
fn task_ref_with_env_preserves_identity_and_reads_submission_environment() {
    let shared = Arc::new(Mutex::new(0u64));
    let expected = shared.clone();
    let work = task_ref_with_env({
        let shared = shared.clone();
        move |env| async move {
            match read_env::<RequestId>().submit_with_env(env) {
                Completion::Value(request_id) => {
                    *shared.lock().expect("task_ref env value poisoned") = request_id;
                    Completion::<Arc<Mutex<u64>>, EnvError>::Value(shared)
                }
                Completion::Error(error) => Completion::Error(error),
                Completion::Stopped => Completion::Stopped,
            }
        }
    });

    let result = sync_wait_with_env(work, Env::with::<RequestId>(42))
        .expect("task_ref_with_env failed")
        .expect("task_ref_with_env stopped");
    assert!(Arc::ptr_eq(&result, &expected));
    assert_eq!(*expected.lock().expect("task_ref env value poisoned"), 42);
}

#[test]
fn task_with_env_reads_submission_environment() {
    let work = task_with_env(|env| async move { read_env::<RequestId>().submit_with_env(env) });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<RequestId>(42)),
        Ok(Some(42))
    );
}

#[test]
fn task_with_env_reads_allocator_queries_from_submission_environment() {
    let resource = MemoryResourceAdaptor::new();
    let frame_allocator = FrameAllocator::from_memory_resource(resource);
    let work = task_with_env(|env| async move {
        let allocator = match await_sender_with_env(get_allocator(), env.clone()).await {
            Completion::Value(allocator) => allocator,
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };
        let frame_kind = match await_sender_with_env(get_frame_allocator(), env).await {
            Completion::Value(frame_allocator) => frame_allocator.kind(),
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };

        Completion::Value((allocator, frame_kind))
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetFrameAllocator>(frame_allocator)),
        Ok(Some((Allocator, FrameAllocatorKind::MemoryResource)))
    );
}

#[test]
fn task_with_env_reads_stop_token_from_submission_environment() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let work = task_with_env(|env| async move {
        match await_sender_with_env(get_stop_token(), env).await {
            Completion::Value(token) => Completion::Value(token.stop_requested()),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(source.token())),
        Ok(Some(true))
    );
}

#[test]
fn nested_task_can_stop_early_with_explicit_completion_propagation() {
    let count = Rc::new(Cell::new(0));
    let observed = count.clone();
    let work = task(async move {
        count.set(count.get() + 1);
        let inner_count = count.clone();
        let inner = task(async move {
            let count = inner_count;
            count.set(count.get() + 2);
            match await_sender(just_stopped::<(), Infallible>()).await {
                Completion::Value(()) => {
                    count.set(count.get() + 4);
                    Completion::<(), Infallible>::Value(())
                }
                Completion::Error(never) => match never {},
                Completion::Stopped => Completion::Stopped,
            }
        });

        match await_sender(inner).await {
            Completion::Value(()) => {
                count.set(count.get() + 8);
                Completion::<(), Infallible>::Value(())
            }
            Completion::Error(never) => match never {},
            Completion::Stopped => Completion::Stopped,
        }
    });

    assert_eq!(sync_wait(work), Ok(None));
    assert_eq!(observed.get(), 3);
}

#[test]
fn nested_task_can_error_early_with_explicit_completion_propagation() {
    let count = Rc::new(Cell::new(0));
    let observed = count.clone();
    let work = task(async move {
        count.set(count.get() + 1);
        let inner_count = count.clone();
        let inner = task(async move {
            let count = inner_count;
            count.set(count.get() + 2);
            match await_sender(just_error_as::<(), _>(StopErr(9))).await {
                Completion::Value(()) => {
                    count.set(count.get() + 4);
                    Completion::<(), StopErr>::Value(())
                }
                Completion::Error(error) => Completion::Error(error),
                Completion::Stopped => Completion::Stopped,
            }
        });

        match await_sender(inner).await {
            Completion::Value(()) => {
                count.set(count.get() + 8);
                Completion::<(), StopErr>::Value(())
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    });

    assert_eq!(sync_wait(work), Err(StopErr(9)));
    assert_eq!(observed.get(), 3);
}

#[test]
fn task_can_await_task_wrapped_in_write_env_with_overridden_stop_token() {
    let source = InplaceStopSource::new();
    let work = task_with_env(|env| async move {
        let inner = task_with_env(|inner_env| async move {
            match await_sender_with_env(get_stop_token(), inner_env).await {
                Completion::Value(token) => Completion::Value(token.stop_possible()),
                Completion::Error(error) => Completion::Error(error),
                Completion::Stopped => Completion::Stopped,
            }
        })
        .write_env(Env::with::<GetStopToken>(StopToken::Never));

        await_sender_with_env(inner, env).await
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(source.token())),
        Ok(Some(false))
    );
}

#[test]
fn task_can_await_sender_completions() {
    let work = task_with_env(|env| async move {
        let request_id = match await_sender_with_env(read_env::<RequestId>(), env).await {
            Completion::Value(value) => value,
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };

        match await_sender(just(request_id + 1)).await {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(never) => match never {},
            Completion::Stopped => Completion::Stopped,
        }
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<RequestId>(41)),
        Ok(Some(42))
    );
}

#[test]
fn task_on_runs_body_on_home_scheduler_around_awaited_worker_sender() {
    let home = SingleThreadContext::new();
    let worker = SingleThreadContext::new();
    let home_thread = sync_wait(on(home.scheduler(), just_from(|| thread::current().id())))
        .expect("home scheduler failed")
        .expect("home scheduler stopped");
    let worker_thread = sync_wait(on(worker.scheduler(), just_from(|| thread::current().id())))
        .expect("worker scheduler failed")
        .expect("worker scheduler stopped");

    let work = task_on(task_scheduler(home.scheduler()), async move {
        let before = thread::current().id();
        let observed_worker = match await_sender(job_rs::starts_on(
            worker.scheduler(),
            just_from(|| thread::current().id()),
        ))
        .await
        {
            Completion::Value(thread_id) => thread_id,
            Completion::Error(error) => match error {},
            Completion::Stopped => return Completion::Stopped,
        };
        let after = thread::current().id();

        Completion::<_, Infallible>::Value((before, observed_worker, after))
    });

    let (before, observed_worker, after) = sync_wait(work)
        .expect("task_on failed")
        .expect("task_on stopped");
    assert_eq!(before, home_thread);
    assert_eq!(observed_worker, worker_thread);
    assert_eq!(after, home_thread);
}

#[test]
fn task_on_with_env_runs_body_on_home_scheduler_and_preserves_env() {
    let home = SingleThreadContext::new();
    let home_thread = sync_wait(on(home.scheduler(), just_from(|| thread::current().id())))
        .expect("home scheduler failed")
        .expect("home scheduler stopped");

    let work = task_on_with_env(task_scheduler(home.scheduler()), |env| async move {
        let request_id = match await_sender_with_env(read_env::<RequestId>(), env).await {
            Completion::Value(value) => value,
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };

        Completion::Value((thread::current().id(), request_id))
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<RequestId>(42)),
        Ok(Some((home_thread, 42)))
    );
}

#[test]
fn task_can_read_sync_wait_default_scheduler_and_await_scheduled_sender() {
    let work = task_with_env(|env| async move {
        let scheduler = match await_sender_with_env(get_scheduler(), env).await {
            Completion::Value(scheduler) => scheduler,
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };

        await_sender(
            schedule(scheduler)
                .then(|()| 42)
                .map_error(|never| -> EnvError { match never {} }),
        )
        .await
    });

    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[test]
fn task_can_read_sync_wait_default_delegation_scheduler() {
    let work = task_with_env(|env| async move {
        let scheduler = match await_sender_with_env(get_delegation_scheduler(), env).await {
            Completion::Value(scheduler) => scheduler,
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };

        await_sender(
            schedule(scheduler)
                .then(|()| 13)
                .map_error(|never| -> EnvError { match never {} }),
        )
        .await
    });

    assert_eq!(sync_wait(work), Ok(Some(13)));
}

#[test]
fn task_can_await_many_inline_senders_without_stack_overflow() {
    let work = task(async {
        let mut total = 0usize;
        for _ in 0..10_000 {
            match await_sender(just(1usize)).await {
                Completion::Value(value) => total += value,
                Completion::Error(error) => match error {},
                Completion::Stopped => return Completion::Stopped,
            }
        }
        Completion::<usize, Infallible>::Value(total)
    });

    assert_eq!(sync_wait(work), Ok(Some(10_000)));
}

#[test]
fn spawned_task_can_await_inline_stopped_sender_without_deadlock() {
    let pool = StaticThreadPool::new(1);
    let scope = CountingScope::new();

    for _ in 0..32 {
        let work = task(async {
            match await_sender(just_stopped::<(), Infallible>()).await {
                Completion::Value(()) => panic!("just_stopped should not produce value"),
                Completion::Error(error) => match error {},
                Completion::Stopped => Completion::<(), Infallible>::Stopped,
            }
        });
        spawn(
            job_rs::starts_on(pool.get_scheduler(), work),
            scope.get_token(),
        );
    }

    assert_eq!(sync_wait(scope.join()), Ok(Some(())));
    assert!(scope.is_empty());
}

#[test]
fn spawned_task_can_await_async_stopped_sender_without_deadlock() {
    let pool = StaticThreadPool::new(1);
    let worker = StaticThreadPool::new(1);
    let scope = CountingScope::new();

    for _ in 0..32 {
        let worker_scheduler = worker.get_scheduler();
        let work = task(async move {
            match await_sender(job_rs::starts_on(
                worker_scheduler,
                just_stopped::<(), Infallible>(),
            ))
            .await
            {
                Completion::Value(()) => panic!("async stopped sender should not produce value"),
                Completion::Error(error) => match error {},
                Completion::Stopped => Completion::<(), Infallible>::Stopped,
            }
        });
        spawn(
            job_rs::starts_on(pool.get_scheduler(), work),
            scope.get_token(),
        );
    }

    assert_eq!(sync_wait(scope.join()), Ok(Some(())));
    assert!(scope.is_empty());
}

#[test]
fn spawned_task_can_await_many_inline_values_without_stack_growth() {
    let pool = StaticThreadPool::new(1);
    let scope = CountingScope::new();
    let completed = Arc::new(AtomicBool::new(false));

    let work = task({
        let completed = completed.clone();
        async move {
            for _ in 0..10_000 {
                match await_sender(just(())).await {
                    Completion::Value(()) => {}
                    Completion::Error(error) => match error {},
                    Completion::Stopped => return Completion::Stopped,
                }
            }
            completed.store(true, Ordering::SeqCst);
            Completion::<(), Infallible>::Value(())
        }
    });
    spawn(
        job_rs::starts_on(pool.get_scheduler(), work),
        scope.get_token(),
    );

    assert_eq!(sync_wait(scope.join()), Ok(Some(())));
    assert!(completed.load(Ordering::SeqCst));
    assert!(scope.is_empty());
}

#[test]
fn task_from_sender_forwards_inner_sender_completion() {
    let value = task_from_sender(read_env::<RequestId>());
    assert_eq!(
        sync_wait_with_env(value, Env::with::<RequestId>(42)),
        Ok(Some(42))
    );

    let stopped = task_from_sender(just_stopped::<i32, Infallible>());
    assert_eq!(sync_wait(stopped), Ok(None));
}

#[test]
fn task_from_sender_forwards_inner_sender_env_and_completion_signatures() {
    let sender = task_from_sender(schedule(InlineScheduler));
    assert!(
        get_completion_scheduler::<Infallible, _>(&sender).is_some(),
        "task_from_sender should expose the inner sender environment"
    );
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::stopped(),
        ])
    );

    let sender = task_from_sender(read_env::<RequestId>());
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<u64>(),
            CompletionSignature::error::<EnvError>(),
        ])
    );
}

#[test]
fn future_sender_turns_rust_future_into_sender() {
    let sender = future_sender(async { 42 });

    assert_eq!(sync_wait(sender), Ok(Some(42)));
}

#[test]
fn future_sender_polls_pending_future_until_ready() {
    let mut pending_once = false;
    let sender = future_sender(std::future::poll_fn(move |_cx| {
        if pending_once {
            std::task::Poll::Ready(42)
        } else {
            pending_once = true;
            std::task::Poll::Pending
        }
    }));

    assert_eq!(sync_wait(sender), Ok(Some(42)));
}

#[test]
fn future_sender_can_connect_to_receiver() {
    let receiver = EnvRecordingReceiver::<i32, Infallible>::new(Env::new());
    let observed = receiver.clone();

    connect(future_sender(async { 42 }), receiver).start();

    assert_eq!(observed.completion(), Some(Completion::Value(42)));
}

#[test]
fn connect_awaitable_delivers_ready_future_to_receiver() {
    let receiver = EnvRecordingReceiver::<i32, Infallible>::new(Env::new());
    let observed = receiver.clone();

    start(connect_awaitable(async { 42 }, receiver));

    wait_until(|| observed.completion() == Some(Completion::Value(42)));
}

#[test]
fn connect_awaitable_inline_delivers_ready_future_on_current_thread() {
    let main_thread = thread::current().id();
    let receiver = EnvRecordingReceiver::<thread::ThreadId, Infallible>::new(Env::new());
    let observed = receiver.clone();

    start(connect_awaitable_inline(
        async move { thread::current().id() },
        receiver,
    ));

    assert_eq!(observed.completion(), Some(Completion::Value(main_thread)));
}

#[test]
fn connect_awaitable_inline_accepts_non_send_future() {
    let value = Rc::new(42);
    let receiver = EnvRecordingReceiver::<i32, Infallible>::new(Env::new());
    let observed = receiver.clone();

    start(connect_awaitable_inline(
        async move { *value.as_ref() },
        receiver,
    ));

    assert_eq!(observed.completion(), Some(Completion::Value(42)));
}

#[test]
fn connect_awaitable_starts_pending_future_and_completes_after_wake() {
    let ready = Arc::new(AtomicBool::new(false));
    let waker = Arc::new(Mutex::new(None));
    let receiver = EnvRecordingReceiver::<i32, Infallible>::new(Env::new());
    let observed = receiver.clone();

    start(connect_awaitable(
        PendingValueFuture::new(ready.clone(), waker.clone(), 42),
        receiver,
    ));

    wait_until(|| {
        waker
            .lock()
            .expect("pending future waker poisoned")
            .is_some()
    });
    assert_eq!(observed.completion(), None);

    ready.store(true, Ordering::SeqCst);
    waker
        .lock()
        .expect("pending future waker poisoned")
        .take()
        .expect("pending future did not register a waker")
        .wake();

    wait_until(|| observed.completion() == Some(Completion::Value(42)));
}

#[test]
fn connect_try_awaitable_maps_result_to_value_or_error_receiver() {
    let value_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_value = value_receiver.clone();
    start(connect_try_awaitable(
        async { Ok::<_, StopErr>(42) },
        value_receiver,
    ));
    wait_until(|| observed_value.completion() == Some(Completion::Value(42)));

    let error_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_error = error_receiver.clone();
    start(connect_try_awaitable(
        async { Err::<i32, _>(StopErr(7)) },
        error_receiver,
    ));
    wait_until(|| observed_error.completion() == Some(Completion::Error(StopErr(7))));
}

#[test]
fn connect_try_awaitable_inline_maps_result_to_receiver_on_current_thread() {
    let value_receiver = EnvRecordingReceiver::<thread::ThreadId, StopErr>::new(Env::new());
    let observed_value = value_receiver.clone();
    let main_thread = thread::current().id();
    start(connect_try_awaitable_inline(
        async move { Ok::<_, StopErr>(thread::current().id()) },
        value_receiver,
    ));
    assert_eq!(
        observed_value.completion(),
        Some(Completion::Value(main_thread))
    );

    let error_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_error = error_receiver.clone();
    start(connect_try_awaitable_inline(
        async { Err::<i32, _>(StopErr(7)) },
        error_receiver,
    ));
    assert_eq!(
        observed_error.completion(),
        Some(Completion::Error(StopErr(7)))
    );
}

#[test]
fn connect_awaitable_honors_receiver_stop_before_polling_future() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let polled = Arc::new(AtomicBool::new(false));
    let receiver =
        EnvRecordingReceiver::<i32, Infallible>::new(Env::with::<GetStopToken>(source.token()));
    let observed = receiver.clone();

    start(connect_awaitable(
        PollFlagFuture {
            polled: polled.clone(),
            value: 42,
        },
        receiver,
    ));

    assert_eq!(observed.completion(), Some(Completion::Stopped));
    assert!(!polled.load(Ordering::SeqCst));
}

#[test]
fn connect_awaitable_inline_honors_receiver_stop_before_polling_future() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let polled = Arc::new(AtomicBool::new(false));
    let receiver =
        EnvRecordingReceiver::<i32, Infallible>::new(Env::with::<GetStopToken>(source.token()));
    let observed = receiver.clone();

    start(connect_awaitable_inline(
        PollFlagFuture {
            polled: polled.clone(),
            value: 42,
        },
        receiver,
    ));

    assert_eq!(observed.completion(), Some(Completion::Stopped));
    assert!(!polled.load(Ordering::SeqCst));
}

#[test]
fn connect_completion_awaitable_forwards_value_error_and_stopped() {
    let value_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_value = value_receiver.clone();
    start(connect_completion_awaitable(
        async { Completion::<i32, StopErr>::Value(42) },
        value_receiver,
    ));
    wait_until(|| observed_value.completion() == Some(Completion::Value(42)));

    let error_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_error = error_receiver.clone();
    start(connect_completion_awaitable(
        async { Completion::<i32, StopErr>::Error(StopErr(7)) },
        error_receiver,
    ));
    wait_until(|| observed_error.completion() == Some(Completion::Error(StopErr(7))));

    let stopped_receiver = EnvRecordingReceiver::<i32, StopErr>::new(Env::new());
    let observed_stopped = stopped_receiver.clone();
    start(connect_completion_awaitable(
        async { Completion::<i32, StopErr>::Stopped },
        stopped_receiver,
    ));
    wait_until(|| observed_stopped.completion() == Some(Completion::Stopped));
}

#[test]
fn connect_completion_awaitable_inline_forwards_on_current_thread() {
    let main_thread = thread::current().id();
    let receiver = EnvRecordingReceiver::<thread::ThreadId, StopErr>::new(Env::new());
    let observed = receiver.clone();

    start(connect_completion_awaitable_inline(
        async move { Completion::<thread::ThreadId, StopErr>::Value(thread::current().id()) },
        receiver,
    ));

    assert_eq!(observed.completion(), Some(Completion::Value(main_thread)));
}

#[test]
fn connect_completion_awaitable_honors_receiver_stop_before_polling_future() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let polled = Arc::new(AtomicBool::new(false));
    let receiver =
        EnvRecordingReceiver::<i32, StopErr>::new(Env::with::<GetStopToken>(source.token()));
    let observed = receiver.clone();

    start(connect_completion_awaitable(
        std::future::poll_fn({
            let polled = polled.clone();
            move |_cx| {
                polled.store(true, Ordering::SeqCst);
                std::task::Poll::Ready(Completion::<i32, StopErr>::Value(42))
            }
        }),
        receiver,
    ));

    assert_eq!(observed.completion(), Some(Completion::Stopped));
    assert!(!polled.load(Ordering::SeqCst));
}

#[test]
fn future_sender_catch_unwind_maps_poll_panic_to_error_completion() {
    assert_eq!(
        completion_signatures_of_sender(&future_sender_catch_unwind(async { 42 })),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<PanicError>(),
        ])
    );

    let result = sync_wait(future_sender_catch_unwind(std::future::poll_fn(
        |_cx| -> std::task::Poll<i32> { panic!("future poll panic") },
    )));

    let error = result.expect_err("panicking future should complete with PanicError");
    assert_eq!(error.message(), "future poll panic");
}

#[test]
fn connect_awaitable_catch_unwind_reports_future_panic_to_receiver() {
    let receiver = EnvRecordingReceiver::<i32, PanicError>::new(Env::new());
    let observed = receiver.clone();

    start(connect_awaitable_catch_unwind(
        std::future::poll_fn(|_cx| -> std::task::Poll<i32> { panic!("awaitable poll panic") }),
        receiver,
    ));

    wait_until(|| observed.completion().is_some());
    match observed.completion() {
        Some(Completion::Error(error)) => assert_eq!(error.message(), "awaitable poll panic"),
        other => panic!("unexpected awaitable completion: {other:?}"),
    }
}

#[test]
fn connect_awaitable_catch_unwind_inline_accepts_non_send_panicking_future() {
    let local_value = Rc::new(42);
    let receiver = EnvRecordingReceiver::<i32, PanicError>::new(Env::new());
    let observed = receiver.clone();

    start(connect_awaitable_catch_unwind_inline(
        async move {
            let _value = local_value;
            panic!("inline awaitable panic");
            #[allow(unreachable_code)]
            42
        },
        receiver,
    ));

    match observed.completion() {
        Some(Completion::Error(error)) => assert_eq!(error.message(), "inline awaitable panic"),
        other => panic!("unexpected inline awaitable completion: {other:?}"),
    }
}

#[test]
fn try_future_sender_maps_result_to_value_or_error_completion() {
    let value = try_future_sender(async { Ok::<_, StopErr>(42) });
    assert_eq!(sync_wait(value), Ok(Some(42)));

    let error = try_future_sender(async { Err::<i32, _>(StopErr(7)) });
    assert_eq!(sync_wait(error), Err(StopErr(7)));
}

#[test]
fn future_sender_completion_signatures_match_rust_future_outputs() {
    let value = future_sender(async { 42 });
    assert_eq!(
        completion_signatures_of_sender(&value),
        CompletionSignatures::value::<i32>()
    );

    let result = try_future_sender(async { Ok::<_, StopErr>("ok".to_owned()) });
    assert_eq!(
        completion_signatures_of_sender(&result),
        CompletionSignatures::new([
            CompletionSignature::value::<String>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );

    let infallible_result = try_future_sender(async { Ok::<_, Infallible>(42) });
    assert_eq!(
        completion_signatures_of_sender(&infallible_result),
        CompletionSignatures::value::<i32>()
    );
}

#[test]
fn task_can_await_future_sender_bridge() {
    let work = task(async {
        match await_sender(future_sender(async { 41 })).await {
            Completion::Value(value) => Completion::<i32, Infallible>::Value(value + 1),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    });

    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[test]
fn coroutine_exit_scope_runs_cleanup_after_success() {
    let result = Cell::new(0);
    let completion = CoroutineExitScope::<StopErr>::new().run(|scope| {
        result.set(result.get() + 1);
        scope.at_exit(|| {
            result.set(result.get() * 2);
            Completion::Value(())
        });
        result.set(result.get() + 1);
        Completion::Value(())
    });

    assert_eq!(completion, Completion::Value(()));
    assert_eq!(result.get(), 4);
}

#[test]
fn coroutine_exit_scope_runs_multiple_cleanups_lifo() {
    let result = Cell::new(0);
    let completion = CoroutineExitScope::<StopErr>::new().run(|scope| {
        result.set(result.get() + 1);
        scope.at_exit(|| {
            result.set(result.get() * 2);
            Completion::Value(())
        });
        scope.at_exit(|| {
            result.set(result.get() * result.get());
            Completion::Value(())
        });
        result.set(result.get() + 1);
        Completion::Value(())
    });

    assert_eq!(completion, Completion::Value(()));
    assert_eq!(result.get(), 8);
}

#[test]
fn coroutine_exit_scope_runs_sender_cleanup_action() {
    let result = Cell::new(0);
    let completion = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.at_exit_sender(|| {
            just(())
                .then(|()| result.set(result.get() + 1))
                .map_error(|never| -> StopErr { match never {} })
        });
        Completion::Value(())
    });

    assert_eq!(completion, Completion::Value(()));
    assert_eq!(result.get(), 1);
}

#[test]
fn coroutine_exit_scope_sender_cleanups_are_gated_by_disposition() {
    fn add<'a>(
        result: &'a Cell<i32>,
        delta: i32,
    ) -> impl Sender<Output = (), Error = StopErr> + 'a {
        just(())
            .then(move |()| result.set(result.get() + delta))
            .map_error(|never| -> StopErr { match never {} })
    }

    let result = Cell::new(0);
    let succeeded = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.on_succeeded_sender(|| add(&result, 10));
        scope.on_stopped_sender(|| add(&result, 100));
        scope.on_failed_sender(|| add(&result, 1000));
        Completion::Value(())
    });
    assert_eq!(succeeded, Completion::Value(()));
    assert_eq!(result.get(), 10);

    let result = Cell::new(0);
    let stopped = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.on_succeeded_sender(|| add(&result, 10));
        scope.on_stopped_sender(|| add(&result, 100));
        scope.on_failed_sender(|| add(&result, 1000));
        Completion::<(), StopErr>::Stopped
    });
    assert_eq!(stopped, Completion::Stopped);
    assert_eq!(result.get(), 100);

    let result = Cell::new(0);
    let failed = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.on_succeeded_sender(|| add(&result, 10));
        scope.on_stopped_sender(|| add(&result, 100));
        scope.on_failed_sender(|| add(&result, 1000));
        Completion::<(), StopErr>::Error(StopErr(7))
    });
    assert_eq!(failed, Completion::Error(StopErr(7)));
    assert_eq!(result.get(), 1000);
}

#[test]
fn coroutine_exit_scope_runs_cleanups_after_stopped_completion() {
    let result = Cell::new(0);
    let completion = CoroutineExitScope::<StopErr>::new().run(|scope| {
        result.set(result.get() + 1);
        scope.at_exit(|| {
            result.set(result.get() * 2);
            Completion::Value(())
        });
        scope.at_exit(|| {
            result.set(result.get() * result.get());
            Completion::Value(())
        });
        Completion::<(), StopErr>::Stopped
    });

    assert_eq!(completion, Completion::Stopped);
    assert_eq!(result.get(), 2);
}

#[test]
fn coroutine_exit_scope_filters_cleanups_by_disposition() {
    let result = Cell::new(0);
    let succeeded = CoroutineExitScope::<StopErr>::new().run(|scope| {
        result.set(2);
        scope.on_succeeded(|| {
            result.set(result.get() * 3);
            Completion::Value(())
        });
        scope.on_stopped(|| {
            result.set(99);
            Completion::Value(())
        });
        scope.on_failed(|| {
            result.set(100);
            Completion::Value(())
        });
        Completion::Value(())
    });
    assert_eq!(succeeded, Completion::Value(()));
    assert_eq!(result.get(), 6);

    let result = Cell::new(0);
    let stopped = CoroutineExitScope::<StopErr>::new().run(|scope| {
        result.set(3);
        scope.on_succeeded(|| {
            result.set(99);
            Completion::Value(())
        });
        scope.on_stopped(|| {
            result.set(result.get() * 3);
            Completion::Value(())
        });
        scope.on_failed(|| {
            result.set(100);
            Completion::Value(())
        });
        Completion::<(), StopErr>::Stopped
    });
    assert_eq!(stopped, Completion::Stopped);
    assert_eq!(result.get(), 9);

    let result = Cell::new(0);
    let failed = CoroutineExitScope::<StopErr>::new().run(|scope| {
        result.set(4);
        scope.on_succeeded(|| {
            result.set(99);
            Completion::Value(())
        });
        scope.on_stopped(|| {
            result.set(100);
            Completion::Value(())
        });
        scope.on_failed(|| {
            result.set(result.get() * 3);
            Completion::Value(())
        });
        Completion::<(), StopErr>::Error(StopErr(7))
    });
    assert_eq!(failed, Completion::Error(StopErr(7)));
    assert_eq!(result.get(), 12);
}

#[test]
fn coroutine_exit_scope_catch_unwind_runs_failed_cleanup() {
    let result = Cell::new(0);
    let completion: Completion<(), PanicError> = CoroutineExitScope::<PanicError>::new()
        .run_catch_unwind(|scope| {
            result.set(1);
            scope.on_succeeded(|| {
                result.set(99);
                Completion::Value(())
            });
            scope.on_stopped(|| {
                result.set(100);
                Completion::Value(())
            });
            scope.on_failed(|| {
                result.set(result.get() * 3);
                Completion::Value(())
            });
            panic!("body failed");
        });

    match completion {
        Completion::Error(error) => assert_eq!(error.message(), "body failed"),
        other => panic!("expected panic to map to error completion, got {other:?}"),
    }
    assert_eq!(result.get(), 3);
}

#[test]
fn coroutine_exit_scope_catch_unwind_cleanup_non_value_overrides_panic() {
    let cleanup_error: Completion<(), PanicError> = CoroutineExitScope::<PanicError>::new()
        .run_catch_unwind(|scope| {
            scope.at_exit(|| Completion::Error(PanicError::new("cleanup failed")));
            panic!("body failed");
        });
    match cleanup_error {
        Completion::Error(error) => assert_eq!(error.message(), "cleanup failed"),
        other => panic!("expected cleanup error to override panic, got {other:?}"),
    }

    let cleanup_stopped: Completion<(), PanicError> = CoroutineExitScope::<PanicError>::new()
        .run_catch_unwind(|scope| {
            scope.at_exit(|| Completion::Stopped);
            panic!("body failed");
        });
    assert_eq!(cleanup_stopped, Completion::Stopped);
}

#[test]
fn coroutine_exit_scope_cleanup_can_capture_mutable_state() {
    let result = Cell::new(0);
    let state = Cell::new(3);
    let completion = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.at_exit(|| {
            result.set(result.get() + state.get());
            Completion::Value(())
        });
        result.set(result.get() + 1);
        state.set(state.get() * state.get());
        Completion::Value(())
    });

    assert_eq!(completion, Completion::Value(()));
    assert_eq!(result.get(), 10);
}

#[test]
fn coroutine_exit_scope_stateful_cleanup_observes_mutated_state() {
    let result = Cell::new(0);
    let completion = CoroutineExitScope::<StopErr>::new().run(|scope| {
        let state = scope.at_exit_state(3, |value| {
            result.set(result.get() + *value);
            Completion::Value(())
        });
        result.set(result.get() + 1);
        state.with_mut(|value| *value *= *value);
        Completion::Value(())
    });

    assert_eq!(completion, Completion::Value(()));
    assert_eq!(result.get(), 10);
}

#[test]
fn coroutine_exit_scope_stateful_cleanup_can_run_sender_action() {
    let result = Cell::new(0);
    let completion = CoroutineExitScope::<StopErr>::new().run(|scope| {
        let state = scope.at_exit_state(3, |value| {
            just(())
                .then(|()| result.set(result.get() + *value))
                .map_error(|never| -> StopErr { match never {} })
                .submit()
        });
        state.set(42);
        Completion::Value(())
    });

    assert_eq!(completion, Completion::Value(()));
    assert_eq!(result.get(), 42);
}

#[test]
fn coroutine_exit_scope_stateful_cleanup_can_be_gated_by_disposition() {
    let result = Cell::new(0);
    let succeeded = CoroutineExitScope::<StopErr>::new().run(|scope| {
        let state = scope.on_succeeded_state(3, |value| {
            result.set(result.get() + *value);
            Completion::Value(())
        });
        result.set(result.get() + 1);
        state.with_mut(|value| *value *= *value);
        Completion::Value(())
    });
    assert_eq!(succeeded, Completion::Value(()));
    assert_eq!(result.get(), 10);

    let result = Cell::new(0);
    let stopped = CoroutineExitScope::<StopErr>::new().run(|scope| {
        let state = scope.on_stopped_state(4, |value| {
            result.set(result.get() + *value);
            Completion::Value(())
        });
        result.set(result.get() + 1);
        state.with_mut(|value| *value += 1);
        Completion::<(), StopErr>::Stopped
    });
    assert_eq!(stopped, Completion::Stopped);
    assert_eq!(result.get(), 6);

    let result = Cell::new(0);
    let failed = CoroutineExitScope::<StopErr>::new().run(|scope| {
        let state = scope.on_failed_state(5, |value| {
            result.set(result.get() + *value);
            Completion::Value(())
        });
        result.set(result.get() + 1);
        state.with_mut(|value| *value += 2);
        Completion::<(), StopErr>::Error(StopErr(7))
    });
    assert_eq!(failed, Completion::Error(StopErr(7)));
    assert_eq!(result.get(), 8);
}

#[test]
fn coroutine_exit_scope_cleanup_non_value_overrides_original_completion() {
    let cleanup_error = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.at_exit(|| Completion::Error(StopErr(5)));
        Completion::Value(42)
    });
    assert_eq!(cleanup_error, Completion::Error(StopErr(5)));

    let cleanup_stopped = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.at_exit(|| Completion::Stopped);
        Completion::Value(42)
    });
    assert_eq!(cleanup_stopped, Completion::Stopped);
}

#[test]
fn coroutine_exit_scope_sender_cleanup_non_value_overrides_original_completion() {
    let cleanup_error = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.at_exit_sender(|| just_error_as::<(), _>(StopErr(5)));
        Completion::Value(42)
    });
    assert_eq!(cleanup_error, Completion::Error(StopErr(5)));

    let cleanup_stopped = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.at_exit_sender(|| just_stopped::<(), StopErr>());
        Completion::Value(42)
    });
    assert_eq!(cleanup_stopped, Completion::Stopped);
}

#[test]
fn coroutine_exit_scope_gated_sender_cleanup_non_value_overrides_matching_completion() {
    let failed_to_error = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.on_failed_sender(|| just_error_as::<(), _>(StopErr(9)));
        Completion::<i32, StopErr>::Error(StopErr(7))
    });
    assert_eq!(failed_to_error, Completion::Error(StopErr(9)));

    let stopped_to_error = CoroutineExitScope::<StopErr>::new().run(|scope| {
        scope.on_stopped_sender(|| just_error_as::<(), _>(StopErr(11)));
        Completion::<i32, StopErr>::Stopped
    });
    assert_eq!(stopped_to_error, Completion::Error(StopErr(11)));
}

#[test]
fn coroutine_exit_scope_strict_preserves_original_completion_on_value_cleanup() {
    let value = CoroutineExitScope::<StopErr>::new().run_strict(|scope| {
        scope.at_exit(|| Completion::Value(()));
        Completion::Value(42)
    });
    assert_eq!(value, Completion::Value(42));

    let error = CoroutineExitScope::<StopErr>::new().run_strict(|scope| {
        scope.on_failed(|| Completion::Value(()));
        Completion::<i32, StopErr>::Error(StopErr(7))
    });
    assert_eq!(error, Completion::Error(StopErr(7)));

    let stopped = CoroutineExitScope::<StopErr>::new().run_strict(|scope| {
        scope.on_stopped(|| Completion::Value(()));
        Completion::<i32, StopErr>::Stopped
    });
    assert_eq!(stopped, Completion::Stopped);
}

#[test]
fn coroutine_exit_scope_strict_panics_when_cleanup_errors_or_stops() {
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            CoroutineExitScope::<StopErr>::new().run_strict(|scope| {
                scope.at_exit(|| Completion::Error(StopErr(5)));
                Completion::Value(42)
            });
        }))
        .is_err()
    );

    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            CoroutineExitScope::<StopErr>::new().run_strict(|scope| {
                scope.at_exit(|| Completion::Stopped);
                Completion::Value(42)
            });
        }))
        .is_err()
    );
}

#[test]
fn coroutine_exit_scope_strict_panics_when_cleanup_fails_during_unwind() {
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            CoroutineExitScope::<StopErr>::new().run_strict(|scope| {
                scope.on_failed(|| Completion::Error(StopErr(9)));
                Completion::<i32, StopErr>::Error(StopErr(7))
            });
        }))
        .is_err()
    );

    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            CoroutineExitScope::<StopErr>::new().run_strict(|scope| {
                scope.on_stopped(|| Completion::Stopped);
                Completion::<i32, StopErr>::Stopped
            });
        }))
        .is_err()
    );
}

#[test]
fn create_wraps_void_callback_api() {
    let called = Arc::new(AtomicBool::new(false));
    let work = create::<(), Infallible, _>({
        let called = called.clone();
        move |ctx| {
            called.store(true, Ordering::SeqCst);
            ctx.set_value(());
        }
    });

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert!(called.load(Ordering::SeqCst));
}

#[test]
fn create_forwards_error_and_stopped_completions() {
    let error = create::<i32, _, _>(|ctx| ctx.set_error("boom"));
    assert_eq!(sync_wait(error), Err("boom"));

    let stopped = create::<i32, Infallible, _>(|ctx| ctx.set_stopped());
    assert_eq!(sync_wait(stopped), Ok(None));
}

#[test]
fn create_uses_first_completion_only() {
    let work = create::<i32, Infallible, _>(|ctx| {
        ctx.set_value(1);
        ctx.set_value(2);
    });

    assert_eq!(sync_wait(work), Ok(Some(1)));
}

#[test]
fn stop_when_substitutes_a_stoppable_token() {
    let source = InplaceStopSource::new();
    let work = read_env::<GetStopToken>()
        .then(|token| token.stop_possible())
        .stop_when(source.token());

    assert_eq!(sync_wait(work), Ok(Some(true)));
}

#[test]
fn stop_when_fuses_parent_and_local_tokens() {
    let parent = InplaceStopSource::new();
    let local = InplaceStopSource::new();
    parent.request_stop();

    let work = read_env::<GetStopToken>()
        .then(|token| token.stop_requested())
        .stop_when(local.token());

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(parent.token())),
        Ok(Some(true))
    );
}

#[test]
fn stop_when_with_never_token_preserves_parent_stop_state() {
    let parent = InplaceStopSource::new();
    parent.request_stop();

    let work = read_env::<GetStopToken>()
        .then(|token| token.stop_requested())
        .stop_when(StopToken::Never);

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(parent.token())),
        Ok(Some(true))
    );
}

#[test]
fn schedule_observes_requested_stop_token_from_environment() {
    let source = InplaceStopSource::new();
    source.request_stop();

    assert_eq!(
        sync_wait_with_env(
            schedule(get_parallel_scheduler()),
            Env::with::<GetStopToken>(source.token()),
        ),
        Ok(None)
    );
}

#[test]
fn connect_receiver_stop_token_can_cancel_schedule() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let receiver =
        EnvRecordingReceiver::<(), Infallible>::new(Env::with::<GetStopToken>(source.token()));
    let observed = receiver.clone();

    schedule(get_parallel_scheduler()).connect(receiver).start();

    assert_eq!(observed.completion(), Some(Completion::Stopped));
}

#[test]
fn when_any_observes_receiver_stop_token_before_running_branches() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let called = Arc::new(AtomicBool::new(false));
    let receiver =
        EnvRecordingReceiver::<i32, Infallible>::new(Env::with::<GetStopToken>(source.token()));
    let observed = receiver.clone();

    when_any((just_from({
        let called = called.clone();
        move || {
            called.store(true, Ordering::SeqCst);
            21
        }
    }),))
    .connect(AnyReceiverRef::new(receiver))
    .start();

    assert_eq!(observed.completion(), Some(Completion::Stopped));
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn when_any_vec_observes_receiver_stop_token_before_running_branches() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let called = Arc::new(AtomicUsize::new(0));
    let receiver = EnvRecordingReceiver::<job_rs::Indexed<i32>, job_rs::Indexed<Infallible>>::new(
        Env::with::<GetStopToken>(source.token()),
    );
    let observed = receiver.clone();

    when_any_vec(vec![
        just_from({
            let called = called.clone();
            move || {
                called.fetch_add(1, Ordering::SeqCst);
                1
            }
        })
        .boxed(),
        just_from({
            let called = called.clone();
            move || {
                called.fetch_add(1, Ordering::SeqCst);
                2
            }
        })
        .boxed(),
    ])
    .connect(AnyReceiverRef::new(receiver))
    .start();

    assert_eq!(observed.completion(), Some(Completion::Stopped));
    assert_eq!(called.load(Ordering::SeqCst), 0);
}

#[test]
fn schedule_stops_before_running_downstream_work() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let called = Arc::new(AtomicBool::new(false));
    let work = schedule(get_parallel_scheduler()).then({
        let called = called.clone();
        move |()| {
            called.store(true, Ordering::SeqCst);
        }
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(source.token())),
        Ok(None)
    );
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn on_stops_before_scheduling_child_work() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let called = Arc::new(AtomicBool::new(false));
    let work = on(get_parallel_scheduler(), {
        let called = called.clone();
        just_from(move || {
            called.store(true, Ordering::SeqCst);
        })
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(source.token())),
        Ok(None)
    );
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn async_scope_request_stop_prevents_scheduled_work() {
    let scope = AsyncScope::new();
    scope.request_stop();
    let called = Arc::new(AtomicBool::new(false));
    scope.spawn(schedule(get_parallel_scheduler()).then({
        let called = called.clone();
        move |()| {
            called.store(true, Ordering::SeqCst);
        }
    }));

    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn into_variant_wraps_value_completion() {
    let work = just(11).into_variant();
    assert_eq!(sync_wait(work), Ok(Some(Variant::Value(11))));
}

#[test]
fn into_variant_forwards_error_completion() {
    let work = just_error_as::<i32, _>("err").into_variant();
    assert_eq!(sync_wait(work), Err("err"));
}

#[test]
fn into_variant_forwards_stopped_completion() {
    let work = just_stopped::<i32, &'static str>().into_variant();
    assert_eq!(sync_wait(work), Ok(None));
}

#[test]
fn sync_wait_with_variant_accepts_single_value_sender() {
    assert_eq!(
        sync_wait_with_variant(just(13)),
        Ok(Some(Variant::Value(13)))
    );
}

#[test]
fn sync_wait_with_variant_with_env_passes_receiver_environment() {
    let work = read_env::<RequestId>().then(|request_id| request_id + 1);

    assert_eq!(
        sync_wait_with_variant_with_env(work, Env::with::<RequestId>(41)),
        Ok(Some(Variant::Value(42)))
    );
}

#[test]
fn sync_wait_with_variant_with_env_observes_stop_token() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let work = just(42).unless_stop_requested();

    assert_eq!(
        sync_wait_with_variant_with_env(work, Env::with::<GetStopToken>(source.token())),
        Ok(None)
    );
}

#[test]
fn rrd_sync_wait_static_thread_pool_scheduled_value() {
    let pool = StaticThreadPool::new(1);
    let sender = schedule(pool.get_scheduler()).then(|()| 42);

    assert_eq!(sync_wait(sender), Ok(Some(42)));
}

#[test]
fn when_all_with_variant_wraps_each_child_value() {
    let work = when_all_with_variant((just(2), just("pi")));

    assert_eq!(
        sync_wait(work),
        Ok(Some((Variant::Value(2), Variant::Value("pi"))))
    );
}

#[test]
fn when_all_with_variant_accepts_five_senders() {
    let work = when_all_with_variant((just(2), just(3), just(5), just(7), just(11)));

    assert_eq!(
        sync_wait(work),
        Ok(Some((
            Variant::Value(2),
            Variant::Value(3),
            Variant::Value(5),
            Variant::Value(7),
            Variant::Value(11)
        )))
    );
}

#[test]
fn transfer_when_all_with_variant_runs_on_scheduler() {
    let scheduler = get_parallel_scheduler();
    let work = transfer_when_all_with_variant(scheduler, (just(2), just(3)));

    assert_eq!(
        sync_wait(work),
        Ok(Some((Variant::Value(2), Variant::Value(3))))
    );
}

#[test]
fn transfer_starts_source_before_target_scheduler_runs() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    let work = transfer(scheduler.clone(), {
        let called = called.clone();
        just_from(move || {
            called.store(true, Ordering::SeqCst);
            21
        })
    });

    let handle = thread::spawn(move || sync_wait(work));

    wait_until(|| called.load(Ordering::SeqCst) && scheduler.pending_len() == 1);
    assert!(!handle.is_finished());

    assert!(scheduler.start_next());
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Ok(Some(21))
    );
    assert!(scheduler.is_empty());
}

#[test]
fn transfer_when_all_waits_for_target_scheduler_before_downstream_work() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    let work = job_rs::transfer_when_all(scheduler.clone(), (just(3), just(4))).then({
        let called = called.clone();
        move |(x, y)| {
            called.store(true, Ordering::SeqCst);
            x + y
        }
    });

    let handle = thread::spawn(move || sync_wait(work));

    wait_until(|| scheduler.pending_len() == 1);
    assert!(!called.load(Ordering::SeqCst));
    assert!(!handle.is_finished());

    assert!(scheduler.start_next());
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Ok(Some(7))
    );
    assert!(called.load(Ordering::SeqCst));
    assert!(scheduler.is_empty());
}

#[test]
fn when_all_requests_stop_for_remaining_children_after_error() {
    let first = ImpulseScheduler::new();
    let second = ImpulseScheduler::new();
    let third = ImpulseScheduler::new();
    let called1 = Arc::new(AtomicBool::new(false));
    let called3 = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let stop_requested = Arc::new(AtomicBool::new(false));
    let stop_callback = Arc::new(Mutex::new(None));

    let work = when_all((
        job_rs::starts_on(first.clone(), just(()))
            .then({
                let called1 = called1.clone();
                move |()| {
                    called1.store(true, Ordering::SeqCst);
                }
            })
            .map_error(|never| -> StopErr { match never {} }),
        job_rs::starts_on(second.clone(), just(5))
            .map_error(|never| -> StopErr { match never {} })
            .continues_on(error_scheduler(StopErr(7))),
        read_env::<GetStopToken>().let_value({
            let stop_callback = stop_callback.clone();
            let stop_requested = stop_requested.clone();
            let third = third.clone();
            let called3 = called3.clone();
            let cancelled = cancelled.clone();
            move |token| {
                let callback = token.register_callback(move || {
                    stop_requested.store(true, Ordering::SeqCst);
                });
                *stop_callback.lock().expect("stop callback mutex poisoned") = Some(callback);

                job_rs::starts_on(third, just(()))
                    .then(move |()| {
                        called3.store(true, Ordering::SeqCst);
                    })
                    .map_error(|never| -> StopErr { match never {} })
                    .let_stopped(move || {
                        cancelled.store(true, Ordering::SeqCst);
                        just(()).map_error(|never| -> StopErr { match never {} })
                    })
            }
        }),
    ));

    let handle = thread::spawn(move || sync_wait(work));
    wait_until(|| {
        first.pending_len() == 1 && second.pending_len() == 1 && third.pending_len() == 1
    });

    assert!(first.start_next());
    wait_until(|| called1.load(Ordering::SeqCst));

    assert!(second.start_next());
    wait_until(|| stop_requested.load(Ordering::SeqCst));
    assert!(!handle.is_finished());

    assert!(third.start_next());
    wait_until(|| cancelled.load(Ordering::SeqCst));
    assert!(!called3.load(Ordering::SeqCst));
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Err(StopErr(7))
    );
}

#[test]
fn when_all_requests_stop_for_remaining_children_after_stopped() {
    let first = ImpulseScheduler::new();
    let second = ImpulseScheduler::new();
    let third = ImpulseScheduler::new();
    let called1 = Arc::new(AtomicBool::new(false));
    let called3 = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let stop_requested = Arc::new(AtomicBool::new(false));
    let stop_callback = Arc::new(Mutex::new(None));

    let work = when_all((
        job_rs::starts_on(first.clone(), just(()))
            .then({
                let called1 = called1.clone();
                move |()| {
                    called1.store(true, Ordering::SeqCst);
                }
            })
            .map_error(|never| -> StopErr { match never {} }),
        job_rs::starts_on(second.clone(), just(5))
            .map_error(|never| -> StopErr { match never {} })
            .continues_on(stopped_scheduler()),
        read_env::<GetStopToken>().let_value({
            let stop_callback = stop_callback.clone();
            let stop_requested = stop_requested.clone();
            let third = third.clone();
            let called3 = called3.clone();
            let cancelled = cancelled.clone();
            move |token| {
                let callback = token.register_callback(move || {
                    stop_requested.store(true, Ordering::SeqCst);
                });
                *stop_callback.lock().expect("stop callback mutex poisoned") = Some(callback);

                job_rs::starts_on(third, just(()))
                    .then(move |()| {
                        called3.store(true, Ordering::SeqCst);
                    })
                    .map_error(|never| -> StopErr { match never {} })
                    .let_stopped(move || {
                        cancelled.store(true, Ordering::SeqCst);
                        just(()).map_error(|never| -> StopErr { match never {} })
                    })
            }
        }),
    ));

    let handle = thread::spawn(move || sync_wait(work));
    wait_until(|| {
        first.pending_len() == 1 && second.pending_len() == 1 && third.pending_len() == 1
    });

    assert!(first.start_next());
    wait_until(|| called1.load(Ordering::SeqCst));

    assert!(second.start_next());
    wait_until(|| stop_requested.load(Ordering::SeqCst));
    assert!(!handle.is_finished());

    assert!(third.start_next());
    wait_until(|| cancelled.load(Ordering::SeqCst));
    assert!(!called3.load(Ordering::SeqCst));
    assert_eq!(handle.join().expect("sync_wait thread panicked"), Ok(None));
}

#[test]
fn when_any_with_no_senders_completes_stopped() {
    assert_eq!(sync_wait(when_any(())), Ok(None));
}

#[test]
fn when_any_with_one_sender_preserves_completion() {
    assert_eq!(sync_wait(when_any((just(42),))), Ok(Some(42)));
}

#[test]
fn when_any_tuple_returns_first_value_branch() {
    let work = when_any((
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            1
        }),
        just(2),
    ));

    assert_eq!(sync_wait(work), Ok(Some(Either::Right(2))));
}

#[test]
fn when_any_tuple_wraps_first_error_branch() {
    let work = when_any((
        just_error_as::<i32, _>("boom"),
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            2
        }),
    ));

    assert_eq!(sync_wait(work), Err(Either::Left("boom")));
}

#[test]
fn when_any_tuple_forwards_first_stopped_completion() {
    let work = when_any((
        just_stopped::<i32, Infallible>(),
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            2
        }),
    ));

    assert_eq!(sync_wait(work), Ok(None));
}

#[test]
fn when_any_three_way_uses_nested_either() {
    let work = when_any((
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            1
        }),
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            2
        }),
        just(3),
    ));

    assert_eq!(sync_wait(work), Ok(Some(Either::Right(Either::Right(3)))));
}

#[test]
fn when_any_five_way_matches_stdexec_multiple_sender_shape() {
    let work = when_any((
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            std::f64::consts::PI
        }),
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            String::from("late")
        }),
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            "later"
        }),
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            41i32
        }),
        just(42usize),
    ));

    assert_eq!(
        sync_wait(work),
        Ok(Some(Either::Right(Either::Right(Either::Right(
            Either::Right(42usize)
        )))))
    );
}

#[test]
fn when_any_accepts_eight_senders() {
    let delayed = || {
        just_from(|| {
            thread::sleep(std::time::Duration::from_millis(25));
            0usize
        })
    };
    let work = when_any((
        delayed(),
        delayed(),
        delayed(),
        delayed(),
        delayed(),
        delayed(),
        delayed(),
        just(8usize),
    ));

    assert_eq!(
        sync_wait(work),
        Ok(Some(Either::Right(Either::Right(Either::Right(
            Either::Right(Either::Right(Either::Right(Either::Right(8usize))))
        )))))
    );
}

#[test]
fn when_any_requests_stop_for_losing_tuple_branch() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let stop_requested = Arc::new(AtomicBool::new(false));
    let stop_callback = Arc::new(Mutex::new(None));

    let loser = read_env::<GetStopToken>().let_value({
        let scheduler = scheduler.clone();
        let called = called.clone();
        let cancelled = cancelled.clone();
        let stop_requested = stop_requested.clone();
        let stop_callback = stop_callback.clone();
        move |token| {
            let callback = token.register_callback(move || {
                stop_requested.store(true, Ordering::SeqCst);
            });
            *stop_callback.lock().expect("stop callback mutex poisoned") = Some(callback);

            job_rs::starts_on(
                scheduler,
                just_from(move || {
                    called.store(true, Ordering::SeqCst);
                }),
            )
            .map_error(|never| -> StopErr { match never {} })
            .let_stopped(move || {
                cancelled.store(true, Ordering::SeqCst);
                just(()).map_error(|never| -> StopErr { match never {} })
            })
        }
    });
    let work = when_any((just(7), loser));

    let handle = thread::spawn(move || sync_wait(work));
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Ok(Some(Either::Left(7)))
    );

    wait_until(|| stop_requested.load(Ordering::SeqCst));
    wait_until(|| cancelled.load(Ordering::SeqCst) || scheduler.pending_len() == 1);
    if scheduler.pending_len() == 1 {
        assert!(scheduler.start_next());
    }
    wait_until(|| cancelled.load(Ordering::SeqCst));
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn when_any_vec_requests_stop_for_losing_branch() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let stop_requested = Arc::new(AtomicBool::new(false));
    let stop_callback = Arc::new(Mutex::new(None));

    let winner = just(7)
        .map_error(|never| -> StopErr { match never {} })
        .boxed();
    let loser = read_env::<GetStopToken>()
        .let_value({
            let scheduler = scheduler.clone();
            let called = called.clone();
            let cancelled = cancelled.clone();
            let stop_requested = stop_requested.clone();
            let stop_callback = stop_callback.clone();
            move |token| {
                let callback = token.register_callback(move || {
                    stop_requested.store(true, Ordering::SeqCst);
                });
                *stop_callback.lock().expect("stop callback mutex poisoned") = Some(callback);

                job_rs::starts_on(
                    scheduler,
                    just_from(move || {
                        called.store(true, Ordering::SeqCst);
                        13
                    }),
                )
                .map_error(|never| -> StopErr { match never {} })
                .let_stopped(move || {
                    cancelled.store(true, Ordering::SeqCst);
                    just(0).map_error(|never| -> StopErr { match never {} })
                })
            }
        })
        .boxed();
    let work = when_any_vec(vec![winner, loser]);

    let handle = thread::spawn(move || sync_wait(work));
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Ok(Some(job_rs::Indexed { index: 0, value: 7 }))
    );

    wait_until(|| stop_requested.load(Ordering::SeqCst));
    wait_until(|| cancelled.load(Ordering::SeqCst) || scheduler.pending_len() == 1);
    if scheduler.pending_len() == 1 {
        assert!(scheduler.start_next());
    }
    wait_until(|| cancelled.load(Ordering::SeqCst));
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn bulk_unchunked_mutates_value_for_each_index() {
    let work = just(vec![0usize; 5]).bulk_unchunked(5, |index, values| {
        values[index] = index * index;
    });

    assert_eq!(sync_wait(work), Ok(Some(vec![0, 1, 4, 9, 16])));
}

#[test]
fn bulk_chunked_covers_each_index_once() {
    let work = just(vec![0usize; 17]).bulk_chunked(17, |begin, end, values| {
        assert!(begin < end);
        for index in begin..end {
            values[index] += 1;
        }
    });

    assert_eq!(sync_wait(work), Ok(Some(vec![1; 17])));
}

#[test]
fn bulk_ignores_body_return_values_and_keeps_source_value() {
    let plain = just(vec![0usize; 4]).bulk(4, |index, values| {
        values[index] = index + 1;
        format!("ignored-{index}")
    });
    assert_eq!(sync_wait(plain), Ok(Some(vec![1, 2, 3, 4])));

    let chunked = just(vec![0usize; 5]).bulk_chunked(5, |begin, end, values| {
        for index in begin..end {
            values[index] = index + 1;
        }
        begin..end
    });
    assert_eq!(sync_wait(chunked), Ok(Some(vec![1, 2, 3, 4, 5])));

    let policy =
        just(vec![0usize; 4]).bulk_with_policy(ExecutionPolicy::Seq, 4, |index, values| {
            values[index] = index * 2;
            index as u8
        });
    assert_eq!(sync_wait(policy), Ok(Some(vec![0, 2, 4, 6])));

    let policy_chunked = bulk_chunked_with_policy(
        just(vec![0usize; 5]),
        ExecutionPolicy::Par,
        5,
        |begin, end, values| {
            for index in begin..end {
                values[index] += 1;
            }
            (begin, end)
        },
    );
    assert_eq!(sync_wait(policy_chunked), Ok(Some(vec![1; 5])));

    let env_scheduled = just(vec![0usize; 3]).bulk(3, |index, values| {
        values[index] = index + 10;
        index as i64
    });
    assert_eq!(
        sync_wait_with_env(
            env_scheduled,
            Env::with::<GetStartScheduler>(any_scheduler(counting_scheduler(InlineScheduler)))
        ),
        Ok(Some(vec![10, 11, 12]))
    );

    let explicit_scheduled = bulk_on(
        counting_scheduler(InlineScheduler),
        just(vec![0usize; 3]),
        3,
        |index, values| {
            values[index] = index + 20;
            Rc::new(index)
        },
    );
    assert_eq!(sync_wait(explicit_scheduled), Ok(Some(vec![20, 21, 22])));

    let explicit_chunked = bulk_chunked_on(
        counting_scheduler(InlineScheduler),
        just(vec![0usize; 4]),
        4,
        |begin, end, values| {
            for index in begin..end {
                values[index] = index + 30;
            }
            Rc::new((begin, end))
        },
    );
    assert_eq!(sync_wait(explicit_chunked), Ok(Some(vec![30, 31, 32, 33])));

    let task_domain = just(vec![0usize; 3])
        .bulk_with_policy(ExecutionPolicy::Par, 3, |index, values| {
            values[index] = index + 40;
            index % 2 == 0
        })
        .apply_domain(task_scheduler(counting_scheduler(InlineScheduler)));
    assert_eq!(sync_wait(task_domain), Ok(Some(vec![40, 41, 42])));
}

#[test]
fn bulk_chunked_with_zero_shape_does_not_call_function() {
    let called = Arc::new(AtomicBool::new(false));
    let work = just(vec![1usize, 2, 3]).bulk_chunked(0, {
        let called = called.clone();
        move |_begin, _end, _values| {
            called.store(true, Ordering::SeqCst);
        }
    });

    assert_eq!(sync_wait(work), Ok(Some(vec![1, 2, 3])));
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn bulk_chunked_forwards_error_and_stopped_from_source() {
    let error =
        just_error_as::<Vec<usize>, _>(StopErr(1)).bulk_chunked(4, |_begin, _end, _values| {
            panic!("bulk body should not run after source error");
        });
    assert_eq!(sync_wait(error), Err(StopErr(1)));

    let stopped = just_stopped::<Vec<usize>, StopErr>().bulk_chunked(4, |_begin, _end, _values| {
        panic!("bulk body should not run after source stopped");
    });
    assert_eq!(sync_wait(stopped), Ok(None));
}

#[test]
fn bulk_uses_start_scheduler_from_environment() {
    let counting = counting_scheduler(InlineScheduler);
    let work = just(vec![0usize; 6]).bulk(6, |index, values| {
        values[index] = index + 1;
    });

    assert_eq!(
        sync_wait_with_env(
            work,
            Env::with::<GetStartScheduler>(any_scheduler(counting.clone()))
        ),
        Ok(Some(vec![1, 2, 3, 4, 5, 6]))
    );
    assert_eq!(counting.schedule_count(), 6);
}

#[test]
fn bulk_with_policy_uses_scheduler_according_to_policy() {
    for (policy, expected_schedules) in [
        (ExecutionPolicy::Seq, 1),
        (ExecutionPolicy::Unseq, 1),
        (ExecutionPolicy::Par, 8),
        (ExecutionPolicy::ParUnseq, 8),
    ] {
        let counting = counting_scheduler(InlineScheduler);
        let work = just(vec![0usize; 8]).bulk_with_policy(policy, 8, |index, values| {
            values[index] += 1;
        });

        assert_eq!(
            sync_wait_with_env(
                work,
                Env::with::<GetStartScheduler>(any_scheduler(counting.clone()))
            ),
            Ok(Some(vec![1usize; 8]))
        );
        assert_eq!(counting.schedule_count(), expected_schedules);
    }
}

#[test]
fn bulk_policy_free_functions_cover_plain_chunked_and_unchunked_forms() {
    let plain = bulk_with_policy(
        just(vec![0usize; 5]),
        ExecutionPolicy::Par,
        5,
        |index, values| values[index] = index + 1,
    );
    assert_eq!(sync_wait(plain), Ok(Some(vec![1, 2, 3, 4, 5])));

    let unchunked = bulk_unchunked_with_policy(
        just(vec![0usize; 5]),
        ExecutionPolicy::ParUnseq,
        5,
        |index, values| values[index] = index * index,
    );
    assert_eq!(sync_wait(unchunked), Ok(Some(vec![0, 1, 4, 9, 16])));

    let chunked = bulk_chunked_with_policy(
        just(vec![0usize; 5]),
        ExecutionPolicy::Seq,
        5,
        |begin, end, values| {
            for index in begin..end {
                values[index] += 1;
            }
        },
    );
    assert_eq!(sync_wait(chunked), Ok(Some(vec![1; 5])));
}

#[test]
fn bulk_unchunked_with_policy_uses_scheduler_according_to_policy() {
    for (policy, expected_schedules) in [
        (ExecutionPolicy::Seq, 1),
        (ExecutionPolicy::Unseq, 1),
        (ExecutionPolicy::Par, 8),
        (ExecutionPolicy::ParUnseq, 8),
    ] {
        let counting = counting_scheduler(InlineScheduler);
        let work = just(vec![0usize; 8]).bulk_unchunked_with_policy(policy, 8, |index, values| {
            values[index] += 1;
        });

        assert_eq!(
            sync_wait_with_env(
                work,
                Env::with::<GetStartScheduler>(any_scheduler(counting.clone()))
            ),
            Ok(Some(vec![1usize; 8]))
        );
        assert_eq!(counting.schedule_count(), expected_schedules);
    }
}

#[test]
fn bulk_chunked_with_policy_uses_single_or_parallel_chunks() {
    let shape = 17;
    let parallel_chunks = thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .min(shape)
        .max(1);

    for (policy, expected_schedules) in [
        (ExecutionPolicy::Seq, 1),
        (ExecutionPolicy::Unseq, 1),
        (ExecutionPolicy::Par, parallel_chunks),
        (ExecutionPolicy::ParUnseq, parallel_chunks),
    ] {
        let counting = counting_scheduler(InlineScheduler);
        let work = just(vec![0usize; shape]).bulk_chunked_with_policy(
            policy,
            shape,
            |begin, end, values| {
                assert!(begin < end);
                for index in begin..end {
                    values[index] += 1;
                }
            },
        );

        assert_eq!(
            sync_wait_with_env(
                work,
                Env::with::<GetStartScheduler>(any_scheduler(counting.clone()))
            ),
            Ok(Some(vec![1usize; 17]))
        );
        assert_eq!(counting.schedule_count(), expected_schedules);
    }
}

#[test]
fn bulk_policy_zero_shape_does_not_schedule_or_run_body() {
    for policy in [
        ExecutionPolicy::Seq,
        ExecutionPolicy::Unseq,
        ExecutionPolicy::Par,
        ExecutionPolicy::ParUnseq,
    ] {
        let bulk_called = Arc::new(AtomicBool::new(false));
        let chunked_called = Arc::new(AtomicBool::new(false));
        let counting = counting_scheduler(InlineScheduler);

        let bulk = just(vec![1usize, 2, 3]).bulk_with_policy(policy, 0, {
            let bulk_called = bulk_called.clone();
            move |_index, _values| {
                bulk_called.store(true, Ordering::SeqCst);
            }
        });
        let chunked = just(vec![1usize, 2, 3]).bulk_chunked_with_policy(policy, 0, {
            let chunked_called = chunked_called.clone();
            move |_begin, _end, _values| {
                chunked_called.store(true, Ordering::SeqCst);
            }
        });

        assert_eq!(
            sync_wait_with_env(
                bulk,
                Env::with::<GetStartScheduler>(any_scheduler(counting.clone()))
            ),
            Ok(Some(vec![1, 2, 3]))
        );
        assert_eq!(
            sync_wait_with_env(
                chunked,
                Env::with::<GetStartScheduler>(any_scheduler(counting.clone()))
            ),
            Ok(Some(vec![1, 2, 3]))
        );
        assert!(!bulk_called.load(Ordering::SeqCst));
        assert!(!chunked_called.load(Ordering::SeqCst));
        assert_eq!(counting.schedule_count(), 0);
    }
}

#[test]
fn bulk_chunked_uses_task_scheduler_from_environment() {
    let counting = counting_scheduler(InlineScheduler);
    let scheduler = task_scheduler(counting.clone());
    let work = just(vec![0usize; 17]).bulk_chunked(17, |begin, end, values| {
        assert!(begin < end);
        for index in begin..end {
            values[index] += 1;
        }
    });

    assert_eq!(
        sync_wait_with_env(
            work,
            Env::with::<GetStartScheduler>(any_scheduler(scheduler))
        ),
        Ok(Some(vec![1usize; 17]))
    );
    assert!(counting.schedule_count() > 0);
    assert!(counting.schedule_count() <= 17);
}

#[test]
fn task_scheduler_domain_transform_bulk_dispatches_through_scheduler() {
    let counting = counting_scheduler(InlineScheduler);
    let scheduler = task_scheduler(counting.clone());
    let work = just(vec![0usize; 6])
        .bulk(6, |index, values| {
            values[index] = index + 1;
        })
        .apply_domain(scheduler);

    assert_eq!(sync_wait(work), Ok(Some(vec![1, 2, 3, 4, 5, 6])));
    assert_eq!(counting.schedule_count(), 6);
}

#[test]
fn task_scheduler_domain_transform_bulk_with_policy_dispatches_through_scheduler() {
    for (policy, expected_schedules) in [
        (ExecutionPolicy::Seq, 1),
        (ExecutionPolicy::Unseq, 1),
        (ExecutionPolicy::Par, 6),
        (ExecutionPolicy::ParUnseq, 6),
    ] {
        let counting = counting_scheduler(InlineScheduler);
        let scheduler = task_scheduler(counting.clone());
        let work = just(vec![0usize; 6])
            .bulk_with_policy(policy, 6, |index, values| {
                values[index] = index + 1;
            })
            .apply_domain(scheduler);

        assert_eq!(sync_wait(work), Ok(Some(vec![1, 2, 3, 4, 5, 6])));
        assert_eq!(counting.schedule_count(), expected_schedules);
    }
}

#[test]
fn task_scheduler_domain_transform_bulk_chunked_dispatches_through_scheduler() {
    let counting = counting_scheduler(InlineScheduler);
    let scheduler = task_scheduler(counting.clone());
    let work = just(vec![0usize; 17])
        .bulk_chunked(17, |begin, end, values| {
            assert!(begin < end);
            for index in begin..end {
                values[index] += 1;
            }
        })
        .apply_domain(scheduler);

    assert_eq!(sync_wait(work), Ok(Some(vec![1usize; 17])));
    assert!(counting.schedule_count() > 0);
    assert!(counting.schedule_count() <= 17);
}

#[test]
fn task_scheduler_domain_transform_bulk_chunked_with_policy_dispatches_through_scheduler() {
    let shape = 17;
    let parallel_chunks = thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .min(shape)
        .max(1);

    for (policy, expected_schedules) in [
        (ExecutionPolicy::Seq, 1),
        (ExecutionPolicy::Unseq, 1),
        (ExecutionPolicy::Par, parallel_chunks),
        (ExecutionPolicy::ParUnseq, parallel_chunks),
    ] {
        let counting = counting_scheduler(InlineScheduler);
        let scheduler = task_scheduler(counting.clone());
        let work = just(vec![0usize; shape])
            .bulk_chunked_with_policy(policy, shape, |begin, end, values| {
                assert!(begin < end);
                for index in begin..end {
                    values[index] += 1;
                }
            })
            .apply_domain(scheduler);

        assert_eq!(sync_wait(work), Ok(Some(vec![1usize; 17])));
        assert_eq!(counting.schedule_count(), expected_schedules);
    }
}

#[test]
fn task_scheduler_domain_transform_forwards_scheduler_error_and_stopped() {
    let error = just(vec![0usize; 4])
        .map_error(StopErr::from)
        .bulk(4, |_index, _values| {
            panic!("bulk body should not run after scheduler error");
        })
        .apply_domain(task_scheduler(error_scheduler(StopErr(7))));
    assert_eq!(sync_wait(error), Err(StopErr(7)));

    let stopped = just(vec![0usize; 4])
        .bulk(4, |_index, _values| {
            panic!("bulk body should not run after scheduler stopped");
        })
        .apply_domain(task_scheduler(stopped_scheduler()));
    assert_eq!(sync_wait(stopped), Ok(None));
}

#[test]
fn task_scheduler_domain_transform_completion_signatures_follow_scheduler() {
    let error = just(vec![0usize; 4])
        .map_error(|never| -> StopErr { match never {} })
        .bulk(4, |_index, _values| {})
        .apply_domain(task_scheduler(error_scheduler(StopErr(9))));

    assert_eq!(
        completion_signatures_of_sender(&error),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let zero_shape = just(vec![0usize; 4])
        .map_error(|never| -> StopErr { match never {} })
        .bulk(0, |_index, _values| {})
        .apply_domain(task_scheduler(error_scheduler(StopErr(9))));

    assert_eq!(
        completion_signatures_of_sender(&zero_shape),
        CompletionSignatures::value::<Vec<usize>>()
    );
}

#[test]
fn on_task_scheduler_dispatches_bulk_through_scheduler_context() {
    let counting = counting_scheduler(InlineScheduler);
    let scheduler = task_scheduler(counting.clone());
    let work = on(
        scheduler,
        just(vec![0usize; 5]).bulk(5, |index, values| {
            values[index] = index * 2;
        }),
    );

    assert_eq!(sync_wait(work), Ok(Some(vec![0, 2, 4, 6, 8])));
    assert_eq!(counting.schedule_count(), 6);
}

#[test]
fn on_task_scheduler_dispatches_bulk_chunked_through_scheduler_context() {
    let counting = counting_scheduler(InlineScheduler);
    let scheduler = task_scheduler(counting.clone());
    let work = on(
        scheduler,
        just(vec![0usize; 17]).bulk_chunked(17, |begin, end, values| {
            assert!(begin < end);
            for index in begin..end {
                values[index] += 1;
            }
        }),
    );

    assert_eq!(sync_wait(work), Ok(Some(vec![1usize; 17])));
    assert!(counting.schedule_count() > 1);
    assert!(counting.schedule_count() <= 18);
}

#[test]
fn bulk_uses_environment_scheduler_error_and_stopped() {
    let error = just(vec![0usize; 4])
        .map_error(StopErr::from)
        .bulk(4, |_index, _values| {
            panic!("bulk body should not run after scheduler error");
        });
    assert_eq!(
        sync_wait_with_env(
            error,
            Env::with::<GetStartScheduler<StopErr>>(any_scheduler(error_scheduler(StopErr(7))))
        ),
        Err(StopErr(7))
    );

    let stopped = just(vec![0usize; 4]).bulk(4, |_index, _values| {
        panic!("bulk body should not run after scheduler stopped");
    });
    assert_eq!(
        sync_wait_with_env(
            stopped,
            Env::with::<GetStartScheduler>(any_scheduler(stopped_scheduler()))
        ),
        Ok(None)
    );
}

#[test]
fn bulk_on_schedules_each_index_on_scheduler() {
    let scheduler = counting_scheduler(StaticThreadPool::new(4).scheduler());
    let main_thread = thread::current().id();
    let work = bulk_on(
        scheduler.clone(),
        just(vec![None; 8]),
        8,
        |index, thread_ids| {
            thread_ids[index] = Some(thread::current().id());
        },
    );

    let thread_ids = sync_wait(work)
        .expect("bulk_on failed")
        .expect("bulk_on stopped");

    assert_eq!(scheduler.schedule_count(), 8);
    assert!(thread_ids.iter().all(Option::is_some));
    assert!(
        thread_ids
            .into_iter()
            .flatten()
            .all(|thread_id| thread_id != main_thread)
    );
}

#[test]
fn bulk_unchunked_on_schedules_each_index_on_scheduler() {
    let scheduler = counting_scheduler(StaticThreadPool::new(4).scheduler());
    let main_thread = thread::current().id();
    let work = bulk_unchunked_on(
        scheduler.clone(),
        just(vec![None; 6]),
        6,
        |index, thread_ids| {
            thread_ids[index] = Some(thread::current().id());
            format!("ignored-{index}")
        },
    );

    let thread_ids = sync_wait(work)
        .expect("bulk_unchunked_on failed")
        .expect("bulk_unchunked_on stopped");

    assert_eq!(scheduler.schedule_count(), 6);
    assert!(thread_ids.iter().all(Option::is_some));
    assert!(
        thread_ids
            .into_iter()
            .flatten()
            .all(|thread_id| thread_id != main_thread)
    );
}

#[test]
fn bulk_unchunked_on_method_zero_shape_does_not_schedule_or_call_body() {
    let scheduler = counting_scheduler(InlineScheduler);
    let called = Arc::new(AtomicBool::new(false));
    let work = just(vec![1usize, 2, 3]).bulk_unchunked_on(scheduler.clone(), 0, {
        let called = called.clone();
        move |_index, _values| {
            called.store(true, Ordering::SeqCst);
        }
    });

    assert_eq!(sync_wait(work), Ok(Some(vec![1, 2, 3])));
    assert_eq!(scheduler.schedule_count(), 0);
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn bulk_chunked_on_schedules_chunks_through_task_scheduler() {
    let counting = counting_scheduler(InlineScheduler);
    let scheduler = task_scheduler(counting.clone());
    let work = bulk_chunked_on(
        scheduler,
        just(vec![0usize; 17]),
        17,
        |begin, end, values| {
            assert!(begin < end);
            for index in begin..end {
                values[index] += 1;
            }
        },
    );

    assert_eq!(sync_wait(work), Ok(Some(vec![1usize; 17])));
    assert!(counting.schedule_count() > 0);
    assert!(counting.schedule_count() <= 17);
}

#[test]
fn bulk_on_forwards_scheduler_error_and_stopped() {
    let error = bulk_on(
        error_scheduler(StopErr(7)),
        just(vec![0usize; 4]).map_error(StopErr::from),
        4,
        |_index, _values| {
            panic!("bulk_on body should not run after scheduler error");
        },
    );
    assert_eq!(sync_wait(error), Err(StopErr(7)));

    let stopped = bulk_on(
        stopped_scheduler(),
        just(vec![0usize; 4]),
        4,
        |_index, _values| {
            panic!("bulk_on body should not run after scheduler stopped");
        },
    );
    assert_eq!(sync_wait(stopped), Ok(None));
}

#[test]
fn bulk_completion_signatures_follow_source_scheduler_and_shape() {
    let plain = just(vec![0usize; 4]).bulk(4, |_index, _values| {});
    assert_eq!(
        completion_signatures_of_sender(&plain),
        CompletionSignatures::value::<Vec<usize>>()
    );

    let source_error = just_error_as::<Vec<usize>, _>(StopErr(1)).bulk(4, |_index, _values| {});
    assert_eq!(
        completion_signatures_of_sender(&source_error),
        CompletionSignatures::error::<StopErr>()
    );

    let inline_env = Env::with::<GetStartScheduler>(any_scheduler(InlineScheduler));
    let scheduled = just(vec![0usize; 4]).bulk(4, |_index, _values| {});
    assert_eq!(
        completion_signatures_of_sender_with_env(&scheduled, &inline_env),
        CompletionSignatures::new([
            CompletionSignature::value::<Vec<usize>>(),
            CompletionSignature::stopped(),
        ])
    );

    let error_env =
        Env::with::<GetStartScheduler<StopErr>>(any_scheduler(error_scheduler(StopErr(7))));
    let scheduler_error = just(vec![0usize; 4])
        .map_error(|never| -> StopErr { match never {} })
        .bulk(4, |_index, _values| {});
    assert_eq!(
        completion_signatures_of_sender_with_env(&scheduler_error, &error_env),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let zero_shape = just(vec![0usize; 4])
        .map_error(|never| -> StopErr { match never {} })
        .bulk(0, |_index, _values| {});
    assert_eq!(
        completion_signatures_of_sender_with_env(&zero_shape, &error_env),
        CompletionSignatures::value::<Vec<usize>>()
    );

    let explicit_scheduler_error = bulk_on(
        error_scheduler(StopErr(9)),
        just(vec![0usize; 4]).map_error(|never| -> StopErr { match never {} }),
        4,
        |_index, _values| {},
    );
    assert_eq!(
        completion_signatures_of_sender(&explicit_scheduler_error),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let explicit_zero_shape = bulk_on(
        error_scheduler(StopErr(9)),
        just(vec![0usize; 4]).map_error(|never| -> StopErr { match never {} }),
        0,
        |_index, _values| {},
    );
    assert_eq!(
        completion_signatures_of_sender(&explicit_zero_shape),
        CompletionSignatures::value::<Vec<usize>>()
    );
}

#[test]
fn bulk_chunked_completion_signatures_follow_environment_scheduler() {
    let error_env =
        Env::with::<GetStartScheduler<StopErr>>(any_scheduler(error_scheduler(StopErr(7))));
    let scheduled = just(vec![0usize; 4])
        .map_error(|never| -> StopErr { match never {} })
        .bulk_chunked(4, |_begin, _end, _values| {});
    assert_eq!(
        completion_signatures_of_sender_with_env(&scheduled, &error_env),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let zero_shape = just(vec![0usize; 4])
        .map_error(|never| -> StopErr { match never {} })
        .bulk_chunked(0, |_begin, _end, _values| {});
    assert_eq!(
        completion_signatures_of_sender_with_env(&zero_shape, &error_env),
        CompletionSignatures::value::<Vec<usize>>()
    );
}

#[test]
fn schedule_can_complete_with_error() {
    let work = schedule(error_scheduler("boom"));
    assert_eq!(sync_wait(work), Err("boom"));
}

#[test]
fn schedule_can_complete_stopped() {
    let work = schedule(stopped_scheduler());
    assert_eq!(sync_wait(work), Ok(None));
}

#[test]
fn counting_scheduler_observes_schedule_calls() {
    let scheduler = counting_scheduler(InlineScheduler);

    assert_eq!(scheduler.schedule_count(), 0);
    assert_eq!(sync_wait(schedule(scheduler.clone())), Ok(Some(())));
    assert_eq!(scheduler.schedule_count(), 1);
}

#[test]
fn counting_scheduler_preserves_underlying_execution_context() {
    let context = SingleThreadContext::new();
    let base_scheduler = context.scheduler();
    let expected = sync_wait(on(
        base_scheduler.clone(),
        just_from(|| thread::current().id()),
    ))
    .expect("base scheduler failed")
    .expect("base scheduler stopped");
    let scheduler = counting_scheduler(base_scheduler);

    assert_eq!(scheduler.schedule_count(), 0);
    let observed = sync_wait(on(scheduler.clone(), just_from(|| thread::current().id())))
        .expect("counting scheduler failed")
        .expect("counting scheduler stopped");

    assert_eq!(observed, expected);
    assert_eq!(scheduler.schedule_count(), 1);
}

#[test]
fn task_scheduler_can_schedule_work() {
    assert_eq!(
        sync_wait(schedule(task_scheduler(InlineScheduler))),
        Ok(Some(()))
    );
}

#[test]
fn task_scheduler_starts_work_on_underlying_context() {
    let context = SingleThreadContext::new();
    let expected = sync_wait(on(
        context.scheduler(),
        just_from(|| thread::current().id()),
    ))
    .expect("single-thread schedule failed")
    .expect("single-thread schedule stopped");

    let observed = sync_wait(job_rs::starts_on(
        task_scheduler(context.scheduler()),
        just_from(|| thread::current().id()),
    ))
    .expect("task scheduler start failed")
    .expect("task scheduler start stopped");

    assert_eq!(observed, expected);
}

#[test]
fn task_scheduler_schedule_observes_stop_token() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let work = schedule(task_scheduler(SingleThreadContext::new().scheduler()));

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(source.token())),
        Ok(None)
    );
}

#[test]
fn execute_on_impulse_scheduler_waits_for_manual_trigger() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    let handle = execute(scheduler.clone(), {
        let called = called.clone();
        move || {
            called.store(true, Ordering::SeqCst);
        }
    });

    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(scheduler.pending_len(), 1);
    assert!(scheduler.start_next());
    handle.join();
    assert!(called.load(Ordering::SeqCst));
    assert!(scheduler.is_empty());
}

#[test]
fn start_detached_can_wait_on_impulse_scheduler_work() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    start_detached(on(scheduler.clone(), {
        let called = called.clone();
        just_from(move || {
            called.store(true, Ordering::SeqCst);
        })
    }));

    while scheduler.pending_len() == 0 {
        thread::yield_now();
    }
    assert!(!called.load(Ordering::SeqCst));
    assert!(scheduler.start_next());
    while !called.load(Ordering::SeqCst) {
        thread::yield_now();
    }
    assert!(scheduler.is_empty());
}

#[test]
fn start_detached_with_env_provides_environment_to_sender() {
    let seen = Arc::new(Mutex::new(None));
    start_detached_with_env(
        read_env::<RequestId>().then({
            let seen = seen.clone();
            move |request_id| {
                *seen.lock().expect("seen poisoned") = Some(request_id);
            }
        }),
        Env::with::<RequestId>(42),
    );

    wait_until(|| seen.lock().expect("seen poisoned").is_some());
    assert_eq!(*seen.lock().expect("seen poisoned"), Some(42));
}

#[test]
fn start_detached_with_env_keeps_frame_allocation_until_sender_finishes() {
    let resource = MemoryResourceAdaptor::new();
    let frame_allocator = FrameAllocator::from_memory_resource(resource.clone());
    let started = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));

    start_detached_with_env(
        just_from({
            let started = started.clone();
            let release = release.clone();
            let done = done.clone();
            move || {
                started.store(true, Ordering::SeqCst);
                while !release.load(Ordering::SeqCst) {
                    thread::yield_now();
                }
                done.store(true, Ordering::SeqCst);
            }
        }),
        Env::with::<GetFrameAllocator>(frame_allocator),
    );

    wait_until(|| started.load(Ordering::SeqCst));
    assert_eq!(resource.outstanding_allocations(), 1);
    release.store(true, Ordering::SeqCst);
    wait_until(|| done.load(Ordering::SeqCst) && resource.outstanding_allocations() == 0);
}

#[test]
fn start_detached_with_env_uses_start_scheduler_from_environment() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    start_detached_with_env(
        just_from({
            let called = called.clone();
            move || {
                called.store(true, Ordering::SeqCst);
            }
        }),
        Env::with::<GetStartScheduler>(any_scheduler(scheduler.clone())),
    );

    wait_until(|| scheduler.pending_len() == 1);
    assert!(!called.load(Ordering::SeqCst));
    assert!(scheduler.start_next());
    wait_until(|| called.load(Ordering::SeqCst));
    assert!(scheduler.is_empty());
}

#[test]
fn start_detached_with_env_exposes_start_scheduler_to_sender() {
    struct ObserveStartScheduler {
        expected: job_rs::AnyScheduler,
        observed: Arc<AtomicBool>,
    }

    impl Sender for ObserveStartScheduler {
        type Output = ();
        type Error = Infallible;

        fn submit(self) -> Completion<Self::Output, Self::Error> {
            self.submit_with_env(Env::new())
        }

        fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
            let scheduler = env
                .query::<GetStartScheduler>()
                .expect("start scheduler should be present in root env");
            self.observed
                .store(scheduler == self.expected, Ordering::SeqCst);
            Completion::Value(())
        }
    }

    let scheduler = ImpulseScheduler::new();
    let erased = any_scheduler(scheduler.clone());
    let observed = Arc::new(AtomicBool::new(false));

    start_detached_with_env(
        ObserveStartScheduler {
            expected: erased.clone(),
            observed: observed.clone(),
        },
        Env::with::<GetStartScheduler>(erased),
    );

    wait_until(|| scheduler.pending_len() == 1);
    assert!(!observed.load(Ordering::SeqCst));
    assert!(scheduler.start_next());
    wait_until(|| observed.load(Ordering::SeqCst));
}

#[test]
fn start_detached_with_env_does_not_start_when_start_scheduler_stops() {
    let called = Arc::new(AtomicBool::new(false));
    start_detached_with_env(
        just_from({
            let called = called.clone();
            move || {
                called.store(true, Ordering::SeqCst);
            }
        }),
        Env::with::<GetStartScheduler>(any_scheduler(stopped_scheduler())),
    );

    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn single_thread_context_runs_work_on_one_worker_thread() {
    let context = SingleThreadContext::new();
    let scheduler = context.scheduler();
    let main_thread = thread::current().id();

    let first = sync_wait(on(scheduler.clone(), just_from(|| thread::current().id())))
        .expect("first scheduled work failed")
        .expect("first scheduled work stopped");
    let second = sync_wait(on(scheduler, just_from(|| thread::current().id())))
        .expect("second scheduled work failed")
        .expect("second scheduled work stopped");

    assert_ne!(first, main_thread);
    assert_eq!(first, second);
}

#[test]
fn single_thread_context_serializes_queued_work() {
    let context = SingleThreadContext::new();
    let scheduler = context.scheduler();
    let order = Arc::new(Mutex::new(Vec::new()));
    let first = execute(scheduler.clone(), {
        let order = order.clone();
        move || order.lock().expect("order poisoned").push(1)
    });
    let second = execute(scheduler.clone(), {
        let order = order.clone();
        move || order.lock().expect("order poisoned").push(2)
    });
    let third = execute(scheduler, {
        let order = order.clone();
        move || order.lock().expect("order poisoned").push(3)
    });

    first.join();
    second.join();
    third.join();

    assert_eq!(*order.lock().expect("order poisoned"), vec![1, 2, 3]);
}

#[test]
fn when_all_on_single_thread_context_runs_all_work_on_context_thread() {
    let context = SingleThreadContext::new();
    let scheduler = context.scheduler();
    let work = when_all((
        on(scheduler.clone(), just_from(|| thread::current().id())),
        on(scheduler.clone(), just_from(|| thread::current().id())),
        on(scheduler, just_from(|| thread::current().id())),
    ));

    let (first, second, third) = sync_wait(work)
        .expect("when_all failed")
        .expect("when_all stopped");
    assert_eq!(first, second);
    assert_eq!(second, third);
}

#[test]
fn when_all_on_single_thread_context_runs_every_task() {
    let context = SingleThreadContext::new();
    let scheduler = context.scheduler();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let work = when_all((
        on(scheduler.clone(), {
            let seen = seen.clone();
            just_from(move || seen.lock().expect("seen poisoned").push(1))
        }),
        on(scheduler.clone(), {
            let seen = seen.clone();
            just_from(move || seen.lock().expect("seen poisoned").push(2))
        }),
        on(scheduler, {
            let seen = seen.clone();
            just_from(move || seen.lock().expect("seen poisoned").push(3))
        }),
    ));

    assert_eq!(sync_wait(work), Ok(Some(((), (), ()))));
    let mut seen = seen.lock().expect("seen poisoned").clone();
    seen.sort_unstable();
    assert_eq!(seen, vec![1, 2, 3]);
}

#[test]
fn single_thread_context_can_run_on_with_side_effects() {
    let context = SingleThreadContext::new();
    let scheduler = context.scheduler();
    let order = Arc::new(Mutex::new(Vec::new()));
    let first = sync_wait(on(scheduler.clone(), {
        let order = order.clone();
        just_from(move || order.lock().expect("order poisoned").push(1))
    }));
    let second = sync_wait(on(scheduler.clone(), {
        let order = order.clone();
        just_from(move || order.lock().expect("order poisoned").push(2))
    }));
    let third = sync_wait(on(scheduler, {
        let order = order.clone();
        just_from(move || order.lock().expect("order poisoned").push(3))
    }));

    assert_eq!(first, Ok(Some(())));
    assert_eq!(second, Ok(Some(())));
    assert_eq!(third, Ok(Some(())));
    assert_eq!(*order.lock().expect("order poisoned"), vec![1, 2, 3]);
}

#[test]
fn when_any_across_single_thread_contexts_returns_first_completed_context() {
    let slow = SingleThreadContext::new();
    let fast = SingleThreadContext::new();
    let work = when_any((
        on(
            slow.scheduler(),
            just_from(|| {
                thread::sleep(std::time::Duration::from_millis(25));
                thread::current().id()
            }),
        ),
        on(fast.scheduler(), just_from(|| thread::current().id())),
    ));

    let completed = sync_wait(work)
        .expect("when_any failed")
        .expect("when_any stopped");
    assert!(matches!(completed, Either::Right(_)));
}

#[test]
fn static_thread_pool_can_schedule_on_each_worker_thread() {
    let pool = StaticThreadPool::new(4);
    let mut ids = std::collections::HashSet::new();

    for index in 0..pool.thread_count() {
        let thread_id = sync_wait(on(
            pool.get_scheduler_on_thread(index),
            just_from(|| thread::current().id()),
        ))
        .expect("targeted schedule failed")
        .expect("targeted schedule stopped");
        ids.insert(thread_id);
    }

    assert_eq!(ids.len(), pool.thread_count());
}

#[test]
fn static_thread_pool_targeted_scheduler_is_stable() {
    let pool = StaticThreadPool::new(3);
    let scheduler = pool.get_scheduler_on_thread(1);

    let first = sync_wait(on(scheduler.clone(), just_from(|| thread::current().id())))
        .expect("first targeted schedule failed")
        .expect("first targeted schedule stopped");
    let second = sync_wait(on(scheduler, just_from(|| thread::current().id())))
        .expect("second targeted schedule failed")
        .expect("second targeted schedule stopped");

    assert_eq!(first, second);
}

#[test]
fn schedule_all_static_thread_pool_runs_each_item() {
    let pool = StaticThreadPool::new(4);
    let items = collect_sequence(schedule_all(pool.scheduler(), 0usize..32));

    assert_eq!(items, Ok(Some((0usize..32).collect())));
}

#[test]
fn schedule_all_forwards_scheduler_error_and_stopped() {
    assert_eq!(
        collect_sequence(schedule_all(error_scheduler("boom"), 0usize..3)),
        Err("boom")
    );
    assert_eq!(
        collect_sequence(schedule_all(stopped_scheduler(), 0usize..3)),
        Ok(None)
    );
}

#[test]
fn schedule_all_observes_stop_token_before_enqueue() {
    let pool = StaticThreadPool::new(2);
    let source = InplaceStopSource::new();
    source.request_stop();

    assert_eq!(
        sync_wait_with_env(
            ignore_sequence_values(schedule_all(pool.scheduler(), 0usize..8)),
            Env::with::<GetStopToken>(source.token()),
        ),
        Ok(None)
    );
}

fn assert_provider_thread_pool_scheduler<S>(scheduler: S, domain: &'static str)
where
    S: Scheduler<Error = Infallible> + Clone,
{
    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::Parallel
    );
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&schedule(scheduler.clone())),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );
    assert_eq!(
        get_completion_domain::<SetValue, _>(&schedule(scheduler.clone())),
        Some(Domain::named(domain))
    );
    assert_eq!(
        get_env(&schedule(any_scheduler(scheduler.clone()))).query::<GetDomain>(),
        Some(Domain::named(domain))
    );

    let counter = Arc::new(AtomicUsize::new(0));
    let handle = execute(scheduler.clone(), {
        let counter = counter.clone();
        move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    handle.join();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
}

#[test]
fn provider_thread_pools_schedule_work_and_report_domains() {
    let asio = AsioThreadPool::new(2);
    assert_eq!(asio.available_parallelism(), 2);
    assert_eq!(asio.thread_count(), 2);
    assert_provider_thread_pool_scheduler(asio.get_scheduler(), "asio_thread_pool");

    let taskflow = TaskflowThreadPool::new(2);
    assert_eq!(taskflow.available_parallelism(), 2);
    assert_eq!(taskflow.thread_count(), 2);
    assert_provider_thread_pool_scheduler(taskflow.get_scheduler(), "taskflow_thread_pool");

    let tbb = TbbThreadPool::new(2);
    assert_eq!(tbb.available_parallelism(), 2);
    assert_eq!(tbb.thread_count(), 2);
    assert_provider_thread_pool_scheduler(tbb.get_scheduler(), "tbb_thread_pool");
}

fn assert_provider_thread_scheduler<S>(scheduler: S, domain: &'static str)
where
    S: Scheduler<Error = Infallible> + Clone,
{
    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::Concurrent
    );
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&schedule(scheduler.clone())),
        Some(CompletionBehavior::ASYNCHRONOUS_AFFINE)
    );
    assert_eq!(
        get_completion_domain::<SetValue, _>(&schedule(scheduler.clone())),
        Some(Domain::named(domain))
    );

    let first = sync_wait(on(scheduler.clone(), just_from(|| thread::current().id())))
        .expect("first provider targeted schedule failed")
        .expect("first provider targeted schedule stopped");
    let second = sync_wait(on(scheduler, just_from(|| thread::current().id())))
        .expect("second provider targeted schedule failed")
        .expect("second provider targeted schedule stopped");

    assert_eq!(first, second);
}

#[test]
fn provider_thread_pools_expose_targeted_affine_schedulers() {
    assert_provider_thread_scheduler(
        AsioThreadPool::new(2).get_scheduler_on_thread(1),
        "asio_thread_pool",
    );
    assert_provider_thread_scheduler(
        TaskflowThreadPool::new(2).get_scheduler_on_thread(1),
        "taskflow_thread_pool",
    );
    assert_provider_thread_scheduler(
        TbbThreadPool::new(2).get_scheduler_on_thread(1),
        "tbb_thread_pool",
    );
}

#[test]
fn asio_thread_pool_runs_async_inclusive_scan_shape() {
    struct ScanState {
        input: Vec<f64>,
        output: Vec<f64>,
        partials: Vec<f64>,
        tile_size: usize,
    }

    let input = vec![1.0, 2.0, -1.0, -2.0];
    let tile_count = 4;
    let tile_size = input.len().div_ceil(tile_count);
    let state = ScanState {
        input,
        output: vec![0.0; 4],
        partials: vec![0.0; tile_count + 1],
        tile_size,
    };
    let pool = AsioThreadPool::new(2);
    let scheduler = pool.get_scheduler();
    let work = continues_on(just(state), scheduler.clone())
        .bulk_with_policy(ExecutionPolicy::Par, tile_count, |tile, state| {
            let start = tile * state.tile_size;
            let end = state.input.len().min(start + state.tile_size);
            let mut running = 0.0;
            for index in start..end {
                running += state.input[index];
                state.output[index] = running;
            }
            state.partials[tile + 1] = running;
        })
        .then(|mut state| {
            let mut running = 0.0;
            for partial in &mut state.partials {
                running += *partial;
                *partial = running;
            }
            state
        })
        .bulk_with_policy(ExecutionPolicy::Par, tile_count, |tile, state| {
            let start = tile * state.tile_size;
            let end = state.output.len().min(start + state.tile_size);
            let offset = state.partials[tile];
            for index in start..end {
                state.output[index] += offset;
            }
        })
        .then(|state| state.output);

    assert_eq!(
        sync_wait_with_env(
            work,
            Env::with::<GetStartScheduler>(any_scheduler(scheduler))
        ),
        Ok(Some(vec![1.0, 3.0, 2.0, 0.0]))
    );
}

#[test]
fn libdispatch_queue_processes_tasks_and_exposes_completion_scheduler() {
    let queue = LibdispatchQueue::with_threads(2);
    let scheduler = queue.get_scheduler();
    let sender = job_rs::continues_on(just(vec![1, 2, 3, 4, 5]), scheduler.clone())
        .then(|values| values.iter().sum::<i32>());
    let completion_scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("libdispatch sender should expose completion scheduler");

    assert!(completion_scheduler == scheduler.erase());
    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("libdispatch_queue"))
    );
    assert_eq!(sync_wait(sender), Ok(Some(15)));
}

#[test]
fn libdispatch_queue_bulk_runs_body_and_preserves_completion_scheduler() {
    let queue = LibdispatchQueue::with_threads(2);
    let scheduler = queue.get_scheduler();
    let sender = job_rs::continues_on(just(vec![1, 2, 3, 4, 5]), scheduler.clone())
        .bulk(5, |index, values| values[index] *= 2)
        .then(|values| values.iter().sum::<i32>());
    let completion_scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("libdispatch bulk sender should expose completion scheduler");

    assert!(completion_scheduler == scheduler.erase());
    assert_eq!(sync_wait(sender), Ok(Some(30)));
}

#[test]
fn libdispatch_queue_bulk_with_policy_runs_parallel_shape() {
    let queue = LibdispatchQueue::with_threads(2);
    let scheduler = queue.get_scheduler();
    let sender = job_rs::continues_on(just(vec![1, 2, 3, 4, 5]), scheduler.clone())
        .bulk_with_policy(ExecutionPolicy::Par, 5, |index, values| values[index] *= 2)
        .then(|values| values.iter().sum::<i32>());
    let completion_scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("libdispatch policy bulk sender should expose completion scheduler");

    assert!(completion_scheduler == scheduler.erase());
    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("libdispatch_queue"))
    );
    assert_eq!(sync_wait(sender), Ok(Some(30)));
}

#[test]
fn libdispatch_queue_bulk_error_shape_uses_rust_result_channel() {
    let queue = LibdispatchQueue::with_threads(2);
    let scheduler = queue.get_scheduler();
    let sender = job_rs::continues_on(just(vec![1, 2, 3, 4, 5]), scheduler)
        .bulk(5, |index, values| values[index] *= 2)
        .then_result(|values| {
            if values[0] == 2 {
                Err(StopErr(999))
            } else {
                Ok(values.iter().sum::<i32>())
            }
        });

    assert_eq!(sync_wait(sender), Err(StopErr(999)));
}

#[test]
fn nvexec_stream_scheduler_marks_gpu_context_and_reports_domain() {
    let stream = NvexecStreamContext::with_threads(2);
    let scheduler = stream.get_scheduler();

    assert!(!nvexec_is_on_gpu());
    assert_eq!(
        get_completion_domain::<SetValue, _>(&schedule(scheduler.clone())),
        Some(Domain::named("nvexec_stream"))
    );
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&schedule(scheduler.clone())),
        Some(CompletionBehavior::ASYNCHRONOUS_AFFINE)
    );

    let observed = sync_wait(on(scheduler.clone(), just_from(nvexec_is_on_gpu)))
        .expect("nvexec schedule failed")
        .expect("nvexec schedule stopped");
    assert!(observed);

    let cpu_context = SingleThreadContext::new();
    let moved_back = sync_wait(
        on(scheduler, just_from(nvexec_is_on_gpu))
            .continues_on(cpu_context.get_scheduler())
            .then(|was_on_gpu| was_on_gpu && !nvexec_is_on_gpu()),
    )
    .expect("nvexec transfer back failed")
    .expect("nvexec transfer back stopped");
    assert!(moved_back);
}

#[test]
fn nvexec_bulk_on_runs_each_index_in_gpu_context() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let work = bulk_on(scheduler, just(vec![0usize; 8]), 8, |index, values| {
        if nvexec_is_on_gpu() {
            values[index] = index + 1;
        }
    });

    assert_eq!(sync_wait(work), Ok(Some((1usize..=8).collect::<Vec<_>>())));
}

#[test]
fn nvexec_continues_on_marks_downstream_value_adaptors() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let work = just((20, 22))
        .continues_on(scheduler)
        .then(|(left, right)| {
            assert!(nvexec_is_on_gpu());
            left + right
        })
        .let_value(|sum| {
            assert!(nvexec_is_on_gpu());
            just((sum, nvexec_is_on_gpu())).then_result(Ok::<(i32, bool), StopErr>)
        })
        .then(|(sum, let_value_was_on_gpu)| {
            assert!(nvexec_is_on_gpu());
            (sum, let_value_was_on_gpu)
        });

    assert_eq!(sync_wait(work), Ok(Some((42, true))));
}

#[test]
fn nvexec_continues_on_marks_downstream_error_and_stopped_adaptors() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();

    let recovered_error = just_error_as::<i32, _>(StopErr(41))
        .continues_on(scheduler.clone())
        .upon_error(|error| {
            assert!(nvexec_is_on_gpu());
            error.0 + 1
        })
        .then(|value| {
            assert!(nvexec_is_on_gpu());
            value
        });
    assert_eq!(sync_wait(recovered_error), Ok(Some(42)));

    let recovered_error_sender = just_error_as::<i32, _>(StopErr(21))
        .continues_on(scheduler.clone())
        .let_error(|error| {
            assert!(nvexec_is_on_gpu());
            just(error.0 * 2).then_result(Ok::<i32, StopErr>)
        })
        .then(|value| {
            assert!(nvexec_is_on_gpu());
            value
        });
    assert_eq!(sync_wait(recovered_error_sender), Ok(Some(42)));

    let recovered_stopped = just_stopped::<i32, StopErr>()
        .continues_on(scheduler.clone())
        .upon_stopped(|| {
            assert!(nvexec_is_on_gpu());
            42
        })
        .then(|value| {
            assert!(nvexec_is_on_gpu());
            value
        });
    assert_eq!(sync_wait(recovered_stopped), Ok(Some(42)));

    let recovered_stopped_sender = just_stopped::<i32, StopErr>()
        .continues_on(scheduler)
        .let_stopped(|| {
            assert!(nvexec_is_on_gpu());
            just(42).then_result(Ok::<i32, StopErr>)
        })
        .then(|value| {
            assert!(nvexec_is_on_gpu());
            value
        });
    assert_eq!(sync_wait(recovered_stopped_sender), Ok(Some(42)));
}

#[test]
fn nvexec_completion_context_restores_gpu_marker_after_panic() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    assert!(!nvexec_is_on_gpu());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = sync_wait(just(()).continues_on(scheduler).then(|()| {
            assert!(nvexec_is_on_gpu());
            panic!("nvexec completion context test panic");
        }));
    }));

    assert!(result.is_err());
    assert!(!nvexec_is_on_gpu());
}

#[test]
fn nvexec_value_adaptors_run_in_gpu_context_with_explicit_placement() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let work = on(
        scheduler,
        just((20, 22))
            .then(|(left, right)| {
                assert!(nvexec_is_on_gpu());
                left + right
            })
            .let_value(|sum| {
                assert!(nvexec_is_on_gpu());
                just((sum, nvexec_is_on_gpu()))
            })
            .then(|(sum, let_value_was_on_gpu)| {
                assert!(nvexec_is_on_gpu());
                (sum, let_value_was_on_gpu)
            }),
    );

    assert_eq!(sync_wait(work), Ok(Some((42, true))));
}

#[test]
fn nvexec_error_and_stopped_adaptors_run_in_gpu_context_with_explicit_placement() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();

    let recovered_error = on(
        scheduler.clone(),
        just_error_as::<i32, _>(StopErr(41))
            .upon_error(|error| {
                assert!(nvexec_is_on_gpu());
                error.0 + 1
            })
            .then(|value| {
                assert!(nvexec_is_on_gpu());
                value
            }),
    );
    assert_eq!(sync_wait(recovered_error), Ok(Some(42)));

    let recovered_error_sender = on(
        scheduler.clone(),
        just_error_as::<i32, _>(StopErr(21))
            .let_error(|error| {
                assert!(nvexec_is_on_gpu());
                just(error.0 * 2)
            })
            .then(|value| {
                assert!(nvexec_is_on_gpu());
                value
            }),
    );
    assert_eq!(sync_wait(recovered_error_sender), Ok(Some(42)));

    let recovered_stopped = on(
        scheduler.clone(),
        just_stopped::<i32, StopErr>()
            .upon_stopped(|| {
                assert!(nvexec_is_on_gpu());
                42
            })
            .then(|value| {
                assert!(nvexec_is_on_gpu());
                value
            }),
    );
    assert_eq!(sync_wait(recovered_stopped), Ok(Some(42)));

    let recovered_stopped_sender = on(
        scheduler,
        just_stopped::<i32, StopErr>()
            .let_stopped(|| {
                assert!(nvexec_is_on_gpu());
                just(42).then_result(Ok::<i32, StopErr>)
            })
            .then(|value| {
                assert!(nvexec_is_on_gpu());
                value
            }),
    );
    assert_eq!(sync_wait(recovered_stopped_sender), Ok(Some(42)));
}

#[test]
fn nvexec_ensure_started_and_start_detached_use_stream_context() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let eager_ran = Arc::new(AtomicBool::new(false));
    let started = ensure_started(on(
        scheduler.clone(),
        just_from({
            let eager_ran = eager_ran.clone();
            move || {
                assert!(nvexec_is_on_gpu());
                eager_ran.store(true, Ordering::SeqCst);
                41
            }
        }),
    ));

    wait_until(|| eager_ran.load(Ordering::SeqCst));
    let observed = sync_wait(on(
        scheduler.clone(),
        started.then(|value| {
            assert!(nvexec_is_on_gpu());
            value + 1
        }),
    ));
    assert_eq!(observed, Ok(Some(42)));

    let gate = Arc::new(AtomicBool::new(false));
    let detached_done = Arc::new(AtomicBool::new(false));
    start_detached(on(
        scheduler,
        just_from({
            let gate = gate.clone();
            let detached_done = detached_done.clone();
            move || {
                while !gate.load(Ordering::SeqCst) {
                    thread::yield_now();
                }
                assert!(nvexec_is_on_gpu());
                detached_done.store(true, Ordering::SeqCst);
            }
        }),
    ));

    assert!(!detached_done.load(Ordering::SeqCst));
    gate.store(true, Ordering::SeqCst);
    wait_until(|| detached_done.load(Ordering::SeqCst));
}

#[test]
fn nvexec_when_all_covers_stream_success_and_failure_paths() {
    let scheduler = NvexecStreamContext::with_threads(3).get_scheduler();
    let success = when_all((
        on(
            scheduler.clone(),
            just_from(|| {
                assert!(nvexec_is_on_gpu());
                1
            }),
        ),
        on(
            scheduler.clone(),
            just_from(|| {
                assert!(nvexec_is_on_gpu());
                2
            }),
        ),
        on(
            scheduler.clone(),
            just_from(|| {
                assert!(nvexec_is_on_gpu());
                3
            }),
        ),
        on(
            scheduler.clone(),
            just_from(|| {
                assert!(nvexec_is_on_gpu());
                4
            }),
        ),
        on(
            scheduler.clone(),
            just_from(|| {
                assert!(nvexec_is_on_gpu());
                5
            }),
        ),
    ));

    assert_eq!(sync_wait(success), Ok(Some((1, 2, 3, 4, 5))));

    let failing_branch_ran = Arc::new(AtomicBool::new(false));
    let ok_branch = on(
        scheduler.clone(),
        just_from(|| {
            assert!(nvexec_is_on_gpu());
            1
        })
        .then_result(Ok::<i32, StopErr>),
    );
    let failing_branch = on(
        scheduler,
        just_from({
            let failing_branch_ran = failing_branch_ran.clone();
            move || {
                assert!(nvexec_is_on_gpu());
                failing_branch_ran.store(true, Ordering::SeqCst);
                2
            }
        })
        .then_result(|_| Err::<i32, _>(StopErr(7))),
    );

    assert_eq!(
        sync_wait(when_all((ok_branch, failing_branch))),
        Err(StopErr(7))
    );
    assert!(failing_branch_ran.load(Ordering::SeqCst));
}

#[test]
fn nvexec_launch_mutates_value_with_launch_shape() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let config = NvexecLaunchConfig {
        grid_size: 4,
        block_size: 8,
    };
    let input = (1..=16).collect::<Vec<i32>>();
    let work = nvexec_launch(on(scheduler, just(input)), config, |config, values| {
        assert!(nvexec_is_on_gpu());
        let limit = config.grid_size * config.block_size;
        for value in values.iter_mut().take(limit) {
            *value *= 2;
        }
    })
    .then(|values| values.into_iter().sum::<i32>());

    assert_eq!(
        sync_wait(work),
        Ok(Some((1..=16).map(|value| value * 2).sum()))
    );
}

#[test]
fn nvexec_reduce_sums_and_accepts_custom_reducer() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let sum = nvexec_reduce(on(scheduler.clone(), just(vec![1i32; 2048])), 42i32);
    assert_eq!(sync_wait(sum), Ok(Some(2090)));

    let minimum = nvexec_reduce_with(
        on(scheduler, just(vec![5i32, 3, 7])),
        42i32,
        |left, right| {
            assert!(nvexec_is_on_gpu());
            left.min(right)
        },
    );
    assert_eq!(sync_wait(minimum), Ok(Some(3)));
}

#[test]
fn nvexec_nvtx_records_push_scoped_and_pop_events() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let log = NvtxLog::new();
    let inner_ran = Arc::new(AtomicBool::new(false));

    let work = on(scheduler, just(()))
        .nvtx_push("manual push", log.clone())
        .nvtx_scoped(
            "scope",
            just_from({
                let inner_ran = inner_ran.clone();
                move || {
                    inner_ran.store(true, Ordering::SeqCst);
                }
            }),
            log.clone(),
        )
        .nvtx_pop(log.clone());

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert!(inner_ran.load(Ordering::SeqCst));

    let events = log.events();
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].kind, NvtxEventKind::Push);
    assert_eq!(events[0].name.as_deref(), Some("manual push"));
    assert_eq!(events[1].kind, NvtxEventKind::ScopedEnter);
    assert_eq!(events[1].name.as_deref(), Some("scope"));
    assert_eq!(events[2].kind, NvtxEventKind::ScopedExit);
    assert_eq!(events[2].name.as_deref(), Some("scope"));
    assert_eq!(events[3].kind, NvtxEventKind::Pop);
    assert_eq!(events[3].name, None);
}

#[test]
fn nvexec_nvtx_scoped_records_exit_when_inner_errors() {
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum NvtxTestError {
        Boom,
    }

    impl From<Infallible> for NvtxTestError {
        fn from(never: Infallible) -> Self {
            match never {}
        }
    }

    let log = NvtxLog::new();
    let work = just(())
        .nvtx_scoped(
            "scope",
            just_error_as::<(), _>(NvtxTestError::Boom),
            log.clone(),
        )
        .upon_error(|error| {
            assert_eq!(error, NvtxTestError::Boom);
        });

    assert_eq!(sync_wait(work), Ok(Some(())));
    let events = log.events();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].kind, NvtxEventKind::ScopedEnter);
    assert_eq!(events[1].kind, NvtxEventKind::ScopedExit);
}

#[test]
fn nvexec_split_example_reuses_one_gpu_fork_for_multiple_branches() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let source_count = Arc::new(AtomicUsize::new(0));
    let branch_bulk_count = Arc::new(AtomicUsize::new(0));
    let branch_then_count = Arc::new(AtomicUsize::new(0));

    let fork = bulk_on(scheduler.clone(), schedule(scheduler.clone()), 4, {
        let source_count = source_count.clone();
        move |_index, ()| {
            assert!(nvexec_is_on_gpu());
            source_count.fetch_add(1, Ordering::SeqCst);
        }
    })
    .split();

    let first = bulk_on(scheduler.clone(), fork.clone(), 4, {
        let branch_bulk_count = branch_bulk_count.clone();
        move |_index, ()| {
            assert!(nvexec_is_on_gpu());
            branch_bulk_count.fetch_add(1, Ordering::SeqCst);
        }
    });
    let second = on(
        scheduler.clone(),
        fork.clone().then({
            let branch_then_count = branch_then_count.clone();
            move |()| {
                assert!(nvexec_is_on_gpu());
                branch_then_count.fetch_add(1, Ordering::SeqCst);
            }
        }),
    );
    let third = bulk_on(scheduler.clone(), fork, 4, {
        let branch_bulk_count = branch_bulk_count.clone();
        move |_index, ()| {
            assert!(nvexec_is_on_gpu());
            branch_bulk_count.fetch_add(1, Ordering::SeqCst);
        }
    });

    assert_eq!(
        sync_wait(transfer_when_all(scheduler, (first, second, third))),
        Ok(Some(((), (), ())))
    );
    assert_eq!(source_count.load(Ordering::SeqCst), 4);
    assert_eq!(branch_bulk_count.load(Ordering::SeqCst), 8);
    assert_eq!(branch_then_count.load(Ordering::SeqCst), 1);
}

#[test]
fn nvexec_monotonic_buffer_resource_releases_chunks_on_drop() {
    let upstream = MemoryResourceAdaptor::new();
    {
        let buffer = NvexecMonotonicBufferResource::new(1024, upstream.clone());
        let first = buffer.allocate(128, 8);
        let second = buffer.allocate(256, 16);

        assert!(!first.as_ptr().is_null());
        assert!(!second.as_ptr().is_null());
        assert_ne!(first.as_ptr(), second.as_ptr());
        assert_eq!(upstream.outstanding_allocations(), 1);

        buffer.deallocate(first);
        buffer.deallocate(second);
        assert_eq!(upstream.outstanding_allocations(), 1);
    }
    assert_eq!(upstream.outstanding_allocations(), 0);
}

#[test]
fn nvexec_monotonic_buffer_resource_tracks_chunks_and_alignment() {
    let upstream = MemoryResourceAdaptor::new();
    {
        let buffer = NvexecMonotonicBufferResource::new(1024, upstream.clone());
        let first = buffer.allocate(128, 8);
        let second = buffer.allocate(256, 16);
        let third = buffer.allocate(1024, 1);
        let fourth = buffer.allocate(512, 2);

        assert_ne!(first.as_ptr(), second.as_ptr());
        assert_ne!(second.as_ptr(), third.as_ptr());
        assert_ne!(third.as_ptr(), fourth.as_ptr());
        assert_eq!(upstream.outstanding_allocations(), 2);

        buffer.deallocate(first);
        buffer.deallocate(second);
        buffer.deallocate(third);
        buffer.deallocate(fourth);
        assert_eq!(upstream.outstanding_allocations(), 2);
    }
    assert_eq!(upstream.outstanding_allocations(), 0);

    let buffer = NvexecMonotonicBufferResource::with_chunk_size(2048);
    let first = buffer.allocate(32, 8);
    let second = buffer.allocate(32, 8);
    assert_eq!(second.as_ptr() as usize - first.as_ptr() as usize, 32);

    for alignment in [1usize, 2, 4, 8, 16, 32, 64, 128, 256] {
        let allocation = buffer.allocate(32, alignment);
        assert!(allocation.is_aligned_to(alignment));
        buffer.deallocate(allocation);
    }
}

#[test]
fn nvexec_synchronized_pool_resource_caches_and_releases_blocks() {
    let upstream = MemoryResourceAdaptor::new();
    {
        let pool = NvexecSynchronizedPoolResource::new(upstream.clone());
        for _ in 0..10 {
            let first = pool.allocate(128, 8);
            let second = pool.allocate(256, 16);

            assert!(!first.as_ptr().is_null());
            assert!(!second.as_ptr().is_null());
            assert_ne!(first.as_ptr(), second.as_ptr());
            assert_eq!(upstream.outstanding_allocations(), 2);

            pool.deallocate(second);
            pool.deallocate(first);
            assert_eq!(upstream.outstanding_allocations(), 2);
        }
    }
    assert_eq!(upstream.outstanding_allocations(), 0);
}

#[test]
fn nvexec_synchronized_pool_resource_preserves_cached_memory_and_alignment() {
    let pool = NvexecSynchronizedPoolResource::with_default_resource();

    for n in [32usize, 64, 128, 256] {
        let bytes = n * std::mem::size_of::<i32>();
        let first = pool.allocate(bytes, std::mem::align_of::<i32>());
        let first_ptr = first.as_ptr() as *mut i32;
        for index in 0..n {
            unsafe {
                first_ptr.add(index).write((index + n) as i32);
            }
        }
        pool.deallocate(first);

        let second = pool.allocate(bytes, std::mem::align_of::<i32>());
        let second_ptr = second.as_ptr() as *mut i32;
        for index in 0..n {
            let value = unsafe { second_ptr.add(index).read() };
            assert_eq!(value, (index + n) as i32);
        }
        pool.deallocate(second);
    }

    for alignment in [1usize, 2, 4, 8, 16, 32, 64, 128, 256] {
        let allocation = pool.allocate(32, alignment);
        assert!(allocation.is_aligned_to(alignment));
        pool.deallocate(allocation);
    }
}

#[test]
fn nvexec_variant_reports_static_layout() {
    assert_eq!(NvexecVariant1::<f64>::MAX_SIZE, std::mem::size_of::<f64>());
    assert_eq!(
        NvexecVariant2::<i32, f64>::MAX_SIZE,
        std::mem::size_of::<f64>()
    );
    assert_eq!(
        NvexecVariant3::<u8, i32, f64>::MAX_SIZE,
        std::mem::size_of::<f64>()
    );
    assert_eq!(
        NvexecVariant2::<u8, i32>::MAX_SIZE,
        std::mem::size_of::<i32>()
    );
    assert_eq!(
        NvexecVariant1::<f64>::MAX_ALIGN,
        std::mem::align_of::<f64>()
    );
    assert_eq!(
        NvexecVariant2::<i32, f64>::MAX_ALIGN,
        std::mem::align_of::<f64>()
    );
    assert_eq!(
        NvexecVariant3::<u8, i32, f64>::MAX_ALIGN,
        std::mem::align_of::<f64>()
    );
    assert_eq!(
        NvexecVariant2::<u8, i32>::MAX_ALIGN,
        std::mem::align_of::<i32>()
    );
    assert_eq!(NvexecVariant1::<f64>::SIZE, 1);
    assert_eq!(NvexecVariant2::<i32, f64>::SIZE, 2);
    assert_eq!(NvexecVariant3::<u8, i32, f64>::SIZE, 3);
}

#[test]
fn nvexec_variant_emplaces_and_visits_from_cpu() {
    let mut variant = NvexecVariant2::<i32, f64>::default();
    assert_eq!(variant.index(), 0);

    variant.emplace_second(4.2f64);
    assert_eq!(variant.index(), 1);
    assert!(variant.visit_ref(|_| false, |value| (*value - 4.2).abs() < f64::EPSILON));

    variant.emplace_second(42.0f64);
    assert!(variant.visit_ref(|_| false, |value| (*value - 42.0).abs() < f64::EPSILON));
}

#[test]
fn nvexec_variant_emplaces_from_gpu_context_workaround() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let variant = Arc::new(Mutex::new(NvexecVariant2::<i32, f64>::default()));

    sync_wait(on(
        scheduler.clone(),
        just_from({
            let variant = variant.clone();
            move || {
                assert!(nvexec_is_on_gpu());
                variant
                    .lock()
                    .expect("variant poisoned")
                    .emplace_second(4.2f64);
            }
        }),
    ))
    .expect("nvexec variant emplace failed")
    .expect("nvexec variant emplace stopped");

    assert!(
        variant
            .lock()
            .expect("variant poisoned")
            .visit_ref(|_| false, |value| (*value - 4.2).abs() < f64::EPSILON)
    );

    sync_wait(on(
        scheduler,
        just_from({
            let variant = variant.clone();
            move || {
                assert!(nvexec_is_on_gpu());
                variant
                    .lock()
                    .expect("variant poisoned")
                    .emplace_second(42.0f64);
            }
        }),
    ))
    .expect("nvexec variant emplace failed")
    .expect("nvexec variant emplace stopped");

    assert!(
        variant
            .lock()
            .expect("variant poisoned")
            .visit_ref(|_| false, |value| (*value - 42.0).abs() < f64::EPSILON)
    );
}

#[test]
fn nvexec_variant_supports_tuple_payloads_and_index_bypass() {
    let mut variant = NvexecVariant2::<(i32, f64), (char, i32)>::default();
    assert_eq!(variant.index(), 0);

    variant.emplace_first((42, 4.2));
    assert!(variant.visit_ref(
        |tuple| tuple.0 == 42 && (tuple.1 - 4.2).abs() < f64::EPSILON,
        |_| false
    ));
    assert!(variant.visit_ref_at(
        0,
        |tuple| tuple.0 == 42 && (tuple.1 - 4.2).abs() < f64::EPSILON,
        |_| false
    ));

    variant.emplace_second(('f', 4));
    assert!(variant.visit_ref(|_| false, |tuple| tuple.0 == 'f' && tuple.1 == 4));
    assert!(variant.visit_ref_at(1, |_| false, |tuple| tuple.0 == 'f' && tuple.1 == 4));
}

#[test]
fn maxwell_serial_and_thread_pool_scheduler_match_summary() {
    let config = MaxwellConfig::new(12, 4);
    let serial = run_maxwell_serial(config);
    let pool = StaticThreadPool::new(2);
    let scheduled = match run_maxwell_on_scheduler(pool.get_scheduler(), config) {
        Completion::Value(summary) => summary,
        Completion::Error(never) => match never {},
        Completion::Stopped => panic!("maxwell scheduler stopped"),
    };

    assert_eq!(serial.n, scheduled.n);
    assert_eq!(serial.cells, scheduled.cells);
    assert_eq!(serial.iterations, scheduled.iterations);
    assert!((serial.time - scheduled.time).abs() <= f32::EPSILON);
    assert!((serial.ez_energy - scheduled.ez_energy).abs() <= 1.0e-12);
    assert!((serial.dz_energy - scheduled.dz_energy).abs() <= 1.0e-12);
    assert!((serial.h_energy - scheduled.h_energy).abs() <= 1.0e-12);
    assert!(!scheduled.observed_gpu_context);
    assert!(scheduled.ez_energy > 0.0);
}

#[test]
fn maxwell_nvexec_stream_scheduler_observes_gpu_context() {
    let scheduler = NvexecStreamContext::with_threads(2).get_scheduler();
    let summary = match run_maxwell_on_scheduler(scheduler, MaxwellConfig::new(10, 3)) {
        Completion::Value(summary) => summary,
        Completion::Error(never) => match never {},
        Completion::Stopped => panic!("maxwell nvexec scheduler stopped"),
    };

    assert!(summary.observed_gpu_context);
    assert_eq!(summary.cells, 100);
    assert!(summary.ez_energy > 0.0);
}

#[test]
fn maxwell_distributed_partitions_cover_rows() {
    let config = MaxwellConfig::new(11, 2);
    let pool = StaticThreadPool::new(2);
    let distributed = match run_maxwell_distributed_on_scheduler(pool.get_scheduler(), config, 4) {
        Completion::Value(summary) => summary,
        Completion::Error(never) => match never {},
        Completion::Stopped => panic!("maxwell distributed scheduler stopped"),
    };

    assert_eq!(
        distributed.partitions,
        vec![
            maxwell_even_share(11, 0, 4),
            maxwell_even_share(11, 1, 4),
            maxwell_even_share(11, 2, 4),
            maxwell_even_share(11, 3, 4),
        ]
    );
    assert_eq!(distributed.partitions.first().unwrap().start, 0);
    assert_eq!(distributed.partitions.last().unwrap().end, 11);
    assert_eq!(distributed.summary.cells, 121);
    assert!(distributed.summary.ez_energy > 0.0);
}

#[test]
fn windows_thread_pool_schedules_work_and_reports_domain() {
    let pool = WindowsThreadPool::with_limits(2, 4);
    assert_eq!(pool.min_threads(), 2);
    assert_eq!(pool.max_threads(), 4);
    assert_eq!(pool.thread_count(), 4);
    assert_eq!(pool.available_parallelism(), 4);

    let scheduler = pool.get_scheduler();
    assert_provider_thread_pool_scheduler(scheduler.clone(), "windows_thread_pool");

    let main_thread = thread::current().id();
    let worker_thread = sync_wait(on(scheduler.clone(), just_from(|| thread::current().id())))
        .expect("windows thread pool schedule failed")
        .expect("windows thread pool schedule stopped");
    assert_ne!(worker_thread, main_thread);

    assert_eq!(
        get_completion_domain::<SetValue, _>(&schedule_after(scheduler, Duration::from_millis(1))),
        Some(Domain::named("windows_thread_pool"))
    );
}

#[test]
fn windows_thread_pool_timed_scheduler_waits_and_observes_stop() {
    let scheduler = WindowsThreadPool::with_limits(1, 2).get_scheduler();
    let start = now(scheduler.clone());
    assert_eq!(
        sync_wait(schedule_after(scheduler.clone(), Duration::from_millis(10))),
        Ok(Some(()))
    );
    assert!(now(scheduler.clone()) >= start + Duration::from_millis(10));

    let deadline = now(scheduler.clone()) + Duration::from_millis(10);
    assert_eq!(
        sync_wait(schedule_at(scheduler.clone(), deadline)),
        Ok(Some(()))
    );
    assert!(now(scheduler.clone()) >= deadline);

    let source = InplaceStopSource::new();
    source.request_stop();
    let stopped_start = Instant::now();
    assert_eq!(
        sync_wait_with_env(
            schedule_after(scheduler, Duration::from_secs(5)),
            Env::with::<GetStopToken>(source.token()),
        ),
        Ok(None)
    );
    assert!(stopped_start.elapsed() < Duration::from_millis(100));
}

#[test]
fn io_uring_context_schedule_runs_on_context_thread_and_stops() {
    let context = IoUringContext::new();
    assert!(!context.is_running());
    assert!(!context.stop_requested());

    let scheduler = context.get_scheduler();
    let context_for_thread = context.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let io_thread = thread::spawn(move || {
        tx.send(thread::current().id())
            .expect("io thread id receiver dropped");
        context_for_thread.run_until_stopped();
    });
    let io_thread_id = rx.recv().expect("io thread did not start");
    wait_until(|| context.is_running());

    let observed = sync_wait(on(scheduler.clone(), just_from(|| thread::current().id())))
        .expect("io_uring schedule failed")
        .expect("io_uring schedule stopped");

    assert_eq!(observed, io_thread_id);
    assert_eq!(
        get_completion_domain::<SetValue, _>(&schedule(scheduler.clone())),
        Some(Domain::named("io_uring_context"))
    );

    context.request_stop();
    io_thread.join().expect("io thread panicked");
    assert!(!context.is_running());
    assert!(context.stop_requested());
}

#[test]
fn io_uring_context_schedules_from_multiple_threads_on_context_thread() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let context_for_thread = context.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let io_thread = thread::spawn(move || {
        tx.send(thread::current().id())
            .expect("io thread id receiver dropped");
        context_for_thread.run_until_stopped();
    });
    let io_thread_id = rx.recv().expect("io thread did not start");
    wait_until(|| context.is_running());

    let producers = (0..2)
        .map(|_| {
            let scheduler = scheduler.clone();
            thread::spawn(move || {
                let mut observed = Vec::new();
                for _ in 0..10 {
                    let thread_id =
                        sync_wait(on(scheduler.clone(), just_from(|| thread::current().id())))
                            .expect("io_uring concurrent schedule failed")
                            .expect("io_uring concurrent schedule stopped");
                    assert_eq!(thread_id, io_thread_id);
                    observed.push(thread_id);
                }
                observed
            })
        })
        .collect::<Vec<_>>();

    let observed = producers
        .into_iter()
        .flat_map(|producer| producer.join().expect("producer thread panicked"))
        .collect::<Vec<_>>();
    assert_eq!(observed.len(), 20);
    assert!(observed.iter().all(|thread_id| *thread_id == io_thread_id));

    context.request_stop();
    io_thread.join().expect("io thread panicked");
    assert!(!context.is_running());
    assert!(context.stop_requested());
}

#[test]
fn io_uring_context_schedules_timers_from_multiple_threads_on_context_thread() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let context_for_thread = context.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let io_thread = thread::spawn(move || {
        tx.send(thread::current().id())
            .expect("io thread id receiver dropped");
        context_for_thread.run_until_stopped();
    });
    let io_thread_id = rx.recv().expect("io thread did not start");
    wait_until(|| context.is_running());

    let producers = (0..2)
        .map(|_| {
            let scheduler = scheduler.clone();
            thread::spawn(move || {
                let mut observed = Vec::new();
                for _ in 0..3 {
                    let at_deadline = Instant::now() + Duration::from_millis(1);
                    let at_thread = sync_wait(
                        schedule_at(scheduler.clone(), at_deadline)
                            .then_on_completion(|()| thread::current().id()),
                    )
                    .expect("io_uring concurrent schedule_at failed")
                    .expect("io_uring concurrent schedule_at stopped");
                    assert_eq!(at_thread, io_thread_id);
                    observed.push(at_thread);

                    let after_thread = sync_wait(
                        schedule_after(scheduler.clone(), Duration::from_millis(1))
                            .then_on_completion(|()| thread::current().id()),
                    )
                    .expect("io_uring concurrent schedule_after failed")
                    .expect("io_uring concurrent schedule_after stopped");
                    assert_eq!(after_thread, io_thread_id);
                    observed.push(after_thread);
                }
                observed
            })
        })
        .collect::<Vec<_>>();

    let observed = producers
        .into_iter()
        .flat_map(|producer| producer.join().expect("producer thread panicked"))
        .collect::<Vec<_>>();
    assert_eq!(observed.len(), 12);
    assert!(observed.iter().all(|thread_id| *thread_id == io_thread_id));

    context.request_stop();
    io_thread.join().expect("io thread panicked");
    assert!(!context.is_running());
    assert!(context.stop_requested());
}

#[test]
fn io_uring_context_run_until_empty_drains_detached_work() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let called = Arc::new(AtomicBool::new(false));

    start_detached(on(scheduler, {
        let called = called.clone();
        let context = context.clone();
        just_from(move || {
            assert!(context.is_running());
            called.store(true, Ordering::SeqCst);
        })
    }));

    context.run_until_empty();

    assert!(called.load(Ordering::SeqCst));
    assert!(!context.is_running());
    assert!(!context.stop_requested());
}

#[test]
fn io_uring_context_now_tracks_instant_clock() {
    let scheduler = IoUringContext::new().get_scheduler();
    let before = Instant::now();
    thread::sleep(Duration::from_millis(5));
    let observed = now(scheduler);
    let after = Instant::now();

    assert!(observed >= before + Duration::from_millis(5));
    assert!(observed <= after);
}

#[test]
fn io_uring_context_run_until_empty_called_from_sender_drives_timer() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let called = Arc::new(AtomicBool::new(false));
    let context_for_branch = context.clone();
    let work = when_all((
        schedule_after(scheduler, Duration::from_millis(5)).then({
            let called = called.clone();
            move |()| {
                called.store(true, Ordering::SeqCst);
            }
        }),
        just_from(move || {
            context_for_branch.run_until_empty();
        }),
    ));

    assert_eq!(sync_wait(work), Ok(Some(((), ()))));
    assert!(called.load(Ordering::SeqCst));
    assert!(!context.is_running());
    assert!(!context.stop_requested());
}

#[test]
fn io_uring_context_run_sender_drives_when_any_and_requests_stop() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let completion = sync_wait(when_any((
        on(scheduler, just_from(|| 13)),
        context.run().then(|()| 0),
    )))
    .expect("io_uring when_any failed")
    .expect("io_uring when_any stopped");

    assert!(matches!(completion, Either::Left(13)));
    wait_until(|| context.stop_requested() && !context.is_running());
}

#[test]
fn io_uring_context_run_sender_requires_reset_before_reuse() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();

    let first = sync_wait(when_any((schedule(scheduler.clone()), context.run())))
        .expect("first io_uring run failed")
        .expect("first io_uring run stopped");
    assert!(matches!(first, Either::Left(())));
    wait_until(|| context.stop_requested() && !context.is_running());

    assert_eq!(sync_wait(schedule(scheduler.clone())), Ok(None));

    context.reset();
    let context_for_thread = context.clone();
    let io_thread = thread::spawn(move || context_for_thread.run_until_empty());
    assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
    io_thread.join().expect("io_uring run thread panicked");
    assert!(!context.stop_requested());
}

#[test]
fn io_uring_context_finally_can_request_stop_from_another_scheduler() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let cleanup_context = SingleThreadContext::new();
    let cleanup_scheduler = cleanup_context.scheduler();
    let context_for_thread = context.clone();
    let io_thread = thread::spawn(move || context_for_thread.run_until_stopped());
    wait_until(|| context.is_running());

    let called = Arc::new(AtomicBool::new(false));
    let work = schedule(scheduler.clone())
        .then({
            let called = called.clone();
            move |()| {
                called.store(true, Ordering::SeqCst);
            }
        })
        .finally(on(cleanup_scheduler, {
            let context = context.clone();
            just_from(move || context.request_stop())
        }));

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert!(called.load(Ordering::SeqCst));
    io_thread.join().expect("io_uring thread panicked");
    assert!(context.stop_requested());
    assert!(!context.is_running());

    let after_stop_called = Arc::new(AtomicBool::new(false));
    assert_eq!(
        sync_wait(schedule(scheduler).then({
            let after_stop_called = after_stop_called.clone();
            move |()| after_stop_called.store(true, Ordering::SeqCst)
        })),
        Ok(None)
    );
    assert!(!after_stop_called.load(Ordering::SeqCst));
}

#[test]
fn io_uring_context_run_until_empty_sender_drives_timers() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let called = Arc::new(AtomicBool::new(false));

    let work = when_all((
        schedule_after(scheduler, Duration::from_millis(5)).then({
            let called = called.clone();
            move |()| {
                called.store(true, Ordering::SeqCst);
            }
        }),
        context.run_until_empty_sender(),
    ));

    assert_eq!(sync_wait(work), Ok(Some(((), ()))));
    assert!(called.load(Ordering::SeqCst));
    assert!(!context.is_running());
    assert!(!context.stop_requested());
}

#[test]
fn io_uring_context_zero_and_past_deadline_timers_run_on_context_thread() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();
    let context_for_thread = context.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let io_thread = thread::spawn(move || {
        tx.send(thread::current().id())
            .expect("io thread id receiver dropped");
        context_for_thread.run_until_stopped();
    });
    let io_thread_id = rx.recv().expect("io thread did not start");
    wait_until(|| context.is_running());

    let zero_start = Instant::now();
    let zero_observed = sync_wait(
        schedule_after(scheduler.clone(), Duration::ZERO)
            .then_on_completion(|()| thread::current().id()),
    )
    .expect("io_uring zero schedule_after failed")
    .expect("io_uring zero schedule_after stopped");
    assert_eq!(zero_observed, io_thread_id);
    assert!(zero_start.elapsed() < Duration::from_millis(100));

    let past_deadline = Instant::now() - Duration::from_millis(1);
    let past_start = Instant::now();
    let past_observed = sync_wait(
        schedule_at(scheduler.clone(), past_deadline)
            .then_on_completion(|()| thread::current().id()),
    )
    .expect("io_uring past schedule_at failed")
    .expect("io_uring past schedule_at stopped");
    assert_eq!(past_observed, io_thread_id);
    assert!(past_start.elapsed() < Duration::from_millis(100));

    context.request_stop();
    io_thread.join().expect("io thread panicked");
}

#[test]
fn io_uring_context_stopped_scheduler_completes_stopped_and_can_reset() {
    let context = IoUringContext::new();
    let scheduler = context.get_scheduler();

    context.request_stop();
    assert_eq!(sync_wait(schedule(scheduler.clone())), Ok(None));

    context.reset();
    let context_for_thread = context.clone();
    let io_thread = thread::spawn(move || context_for_thread.run_until_empty());
    assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
    io_thread.join().expect("io thread panicked");
    assert!(!context.stop_requested());
}

#[test]
fn timed_thread_scheduler_now_tracks_instant_clock() {
    let context = TimedThreadContext::new();
    let scheduler = context.get_scheduler();
    let before = Instant::now();
    let observed = now(scheduler);
    let after = Instant::now();

    assert!(observed >= before);
    assert!(observed <= after);
}

#[test]
fn timed_thread_scheduler_schedule_after_waits_for_duration() {
    let scheduler = TimedThreadContext::new().scheduler();
    let delay = Duration::from_millis(10);
    let start = Instant::now();

    assert_eq!(sync_wait(schedule_after(scheduler, delay)), Ok(Some(())));
    assert!(start.elapsed() >= delay);
}

#[test]
fn timed_thread_scheduler_schedule_at_waits_until_deadline() {
    let scheduler = TimedThreadContext::new().scheduler();
    let delay = Duration::from_millis(10);
    let deadline = Instant::now() + delay;

    assert_eq!(sync_wait(schedule_at(scheduler, deadline)), Ok(Some(())));
    assert!(Instant::now() >= deadline);
}

#[test]
fn timed_thread_scheduler_when_any_picks_shorter_timer() {
    let scheduler = TimedThreadContext::new().scheduler();
    let start = Instant::now();
    let work = when_any((
        schedule_after(scheduler, Duration::from_millis(10)).then(|()| 1),
        schedule_after(scheduler, Duration::from_millis(60)).then(|()| 2),
    ));

    assert_eq!(sync_wait(work), Ok(Some(Either::Left(1))));
    assert!(start.elapsed() >= Duration::from_millis(10));
}

#[test]
fn timed_thread_scheduler_observes_requested_stop_token() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let called = Arc::new(AtomicBool::new(false));
    let work = schedule_after(
        TimedThreadContext::new().scheduler(),
        Duration::from_millis(50),
    )
    .then({
        let called = called.clone();
        move |()| {
            called.store(true, Ordering::SeqCst);
        }
    });

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStopToken>(source.token())),
        Ok(None)
    );
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn timed_thread_scheduler_wakes_when_stop_requested_during_wait() {
    let source = InplaceStopSource::new();
    let token = source.token();
    let work = schedule_after(
        TimedThreadContext::new().scheduler(),
        Duration::from_secs(5),
    );
    let start = Instant::now();
    let handle = thread::spawn(move || sync_wait_with_env(work, Env::with::<GetStopToken>(token)));

    thread::sleep(Duration::from_millis(25));
    source.request_stop();

    assert_eq!(handle.join().expect("timer thread panicked"), Ok(None));
    assert!(start.elapsed() < Duration::from_millis(500));
}

#[test]
fn async_scope_can_wait_for_many_timers() {
    let scheduler = TimedThreadContext::new().scheduler();
    let scope = AsyncScope::new();
    let completed = Arc::new(AtomicUsize::new(0));

    for _ in 0..16 {
        scope.spawn(schedule_after(scheduler, Duration::from_millis(5)).then({
            let completed = completed.clone();
            move |()| {
                completed.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }

    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert_eq!(completed.load(Ordering::SeqCst), 16);
}

#[test]
fn schedule_sender_env_exposes_completion_scheduler() {
    let sender = schedule(get_parallel_scheduler());
    let scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("schedule sender should expose a completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::Parallel
    );
    assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
}

#[test]
fn parallel_scheduler_instances_are_copyable_and_equal() {
    let scheduler = get_parallel_scheduler();
    let copied = scheduler;
    let another = get_parallel_scheduler();

    assert_eq!(scheduler, copied);
    assert_eq!(scheduler, another);
}

#[test]
fn parallel_scheduler_backend_can_be_replaced_and_observed() {
    let schedules = Arc::new(AtomicUsize::new(0));
    let spawns = Arc::new(AtomicUsize::new(0));
    let _guard = replace_parallel_scheduler_backend(RecordingParallelBackend {
        schedules: schedules.clone(),
        spawns: spawns.clone(),
    });

    let before_schedules = schedules.load(Ordering::SeqCst);
    let before_spawns = spawns.load(Ordering::SeqCst);

    assert_eq!(sync_wait(schedule(get_parallel_scheduler())), Ok(Some(())));
    assert!(schedules.load(Ordering::SeqCst) > before_schedules);
    assert!(spawns.load(Ordering::SeqCst) > before_spawns);

    let main_thread = thread::current().id();
    let before_direct_spawns = spawns.load(Ordering::SeqCst);
    let worker_thread = get_parallel_scheduler()
        .spawn(|| thread::current().id())
        .join();

    assert!(spawns.load(Ordering::SeqCst) > before_direct_spawns);
    assert_ne!(worker_thread, main_thread);
}

#[test]
fn parallel_scheduler_bulk_unchunked_runs_items_off_current_thread() {
    let main_thread = thread::current().id();
    let item_count = 16;
    let item_threads = Arc::new(Mutex::new(vec![None; item_count]));
    let scheduler = get_parallel_scheduler();
    let work = schedule(scheduler).bulk_unchunked_with_policy(ExecutionPolicy::Par, item_count, {
        let item_threads = item_threads.clone();
        move |index, ()| {
            item_threads.lock().expect("item threads poisoned")[index] =
                Some(thread::current().id());
        }
    });

    assert_eq!(
        sync_wait_with_env(
            work,
            Env::with::<GetStartScheduler>(any_scheduler(get_parallel_scheduler()))
        ),
        Ok(Some(()))
    );

    let item_threads = item_threads.lock().expect("item threads poisoned");
    assert!(item_threads.iter().all(Option::is_some));
    assert!(
        item_threads
            .iter()
            .all(|thread_id| thread_id != &Some(main_thread))
    );
}

#[test]
fn parallel_scheduler_bulk_chunked_covers_entire_range() {
    let item_count = 200;
    let covered = Arc::new(Mutex::new(vec![false; item_count]));
    let chunk_sizes = Arc::new(Mutex::new(Vec::new()));
    let work = schedule(get_parallel_scheduler()).bulk_chunked_with_policy(
        ExecutionPolicy::Par,
        item_count,
        {
            let covered = covered.clone();
            let chunk_sizes = chunk_sizes.clone();
            move |begin, end, ()| {
                chunk_sizes
                    .lock()
                    .expect("chunk sizes poisoned")
                    .push(end - begin);
                let mut covered = covered.lock().expect("covered flags poisoned");
                for index in begin..end {
                    covered[index] = true;
                }
            }
        },
    );

    assert_eq!(
        sync_wait_with_env(
            work,
            Env::with::<GetStartScheduler>(any_scheduler(get_parallel_scheduler()))
        ),
        Ok(Some(()))
    );

    assert!(
        covered
            .lock()
            .expect("covered flags poisoned")
            .iter()
            .all(|covered| *covered)
    );
    assert!(
        chunk_sizes
            .lock()
            .expect("chunk sizes poisoned")
            .iter()
            .any(|size| *size > 1)
    );
}

#[test]
fn parallel_scheduler_bulk_chunked_seq_uses_one_chunk() {
    let item_count = 64;
    let chunks = Arc::new(Mutex::new(Vec::new()));
    let work = schedule(get_parallel_scheduler()).bulk_chunked_with_policy(
        ExecutionPolicy::Seq,
        item_count,
        {
            let chunks = chunks.clone();
            move |begin, end, ()| {
                chunks.lock().expect("chunks poisoned").push((begin, end));
            }
        },
    );

    assert_eq!(
        sync_wait_with_env(
            work,
            Env::with::<GetStartScheduler>(any_scheduler(get_parallel_scheduler()))
        ),
        Ok(Some(()))
    );
    assert_eq!(
        *chunks.lock().expect("chunks poisoned"),
        vec![(0, item_count)]
    );
}

#[test]
fn get_env_reads_schedule_sender_environment() {
    let sender = schedule(InlineScheduler);
    let scheduler = get_env(&sender)
        .query::<job_rs::GetCompletionScheduler>()
        .expect("schedule sender env should expose completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn schedule_sender_env_exposes_completion_behavior() {
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&schedule(InlineScheduler)),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetStopped, _>(&schedule(InlineScheduler)),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&schedule(get_parallel_scheduler())),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );

    let context = SingleThreadContext::new();
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&schedule(context.scheduler())),
        Some(CompletionBehavior::ASYNCHRONOUS_AFFINE)
    );
}

#[test]
fn schedule_sender_env_exposes_completion_domain() {
    let pool = StaticThreadPool::new(1);
    let sender = schedule(pool.get_scheduler());
    let env = get_env(&sender);

    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("static_thread_pool"))
    );
    assert_eq!(
        env.query::<GetCompletionDomain<SetValue>>(),
        Some(Domain::named("static_thread_pool"))
    );
    assert_eq!(
        env.query::<GetCompletionDomain<SetStopped>>(),
        Some(Domain::named("static_thread_pool"))
    );
    assert_eq!(
        env.query::<GetDomain>(),
        Some(Domain::named("static_thread_pool"))
    );
}

#[test]
fn domain_scheduler_overrides_scheduler_completion_domain() {
    let sender = schedule(domain_scheduler(
        InlineScheduler,
        Domain::named("custom_inline"),
    ));

    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("custom_inline"))
    );
    assert_eq!(
        get_env(&sender).query::<GetDomain>(),
        Some(Domain::named("custom_inline"))
    );
    assert_eq!(sync_wait(sender), Ok(Some(())));
}

#[test]
fn domain_scheduler_domain_survives_adaptors_and_erasure() {
    let scheduler = domain_scheduler(InlineScheduler, Domain::named("custom_inline"));
    let adapted = schedule(scheduler.clone()).then(|()| 13);
    let erased = schedule(any_scheduler(scheduler));

    assert_eq!(
        get_completion_domain::<SetValue, _>(&adapted),
        Some(Domain::named("custom_inline"))
    );
    assert_eq!(
        get_completion_domain::<SetValue, _>(&erased),
        Some(Domain::named("custom_inline"))
    );
}

#[test]
fn write_env_sender_env_preserves_child_sender_environment() {
    let sender = schedule(InlineScheduler).write_env(Env::with::<RequestId>(7));
    let env = get_env(&sender);
    let scheduler = env
        .query::<job_rs::GetCompletionScheduler>()
        .expect("write_env should preserve child sender completion scheduler");

    assert_eq!(env.query::<RequestId>(), Some(7));
    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn then_forwards_child_sender_completion_scheduler() {
    let sender = schedule(InlineScheduler).then(|()| 13);
    let scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("then should forward child completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn then_on_completion_forwards_child_sender_completion_scheduler() {
    let sender = schedule(InlineScheduler).then_on_completion(|()| 13);
    let scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("then_on_completion should forward child completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
    assert_eq!(sync_wait(sender), Ok(Some(13)));
}

#[test]
fn then_forwards_schedule_completion_behavior_query() {
    let sender = schedule(get_parallel_scheduler()).then(|()| 13);

    assert_eq!(
        get_completion_behavior::<SetValue, _>(&sender),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );
}

#[test]
fn inline_factories_expose_completion_behavior_queries() {
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&just(13)),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&just_from(|| 13)),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&read_env::<RequestId>()),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetError, _>(&just_error_as::<i32, _>("boom")),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetStopped, _>(&just_stopped::<i32, Infallible>()),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
}

#[test]
fn then_forwards_child_completion_behavior_query() {
    let sender = just(13).then(|value| value + 1);

    assert_eq!(
        get_completion_behavior::<SetValue, _>(&sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(sync_wait(sender), Ok(Some(14)));
}

#[test]
fn wrapper_adaptors_forward_child_sender_environment() {
    let sender = schedule(InlineScheduler)
        .then(|()| vec![0; 2])
        .bulk(2, |index, values| values[index] = index)
        .ignore_all_values()
        .into_tuple()
        .into_variant();
    let scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("wrapper adaptors should forward child completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn any_sender_preserves_erased_sender_environment() {
    let sender = schedule(InlineScheduler).boxed();
    let scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("any sender should preserve erased completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn any_sender_forwards_receiver_stop_token_to_erased_sender() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let called = Arc::new(AtomicBool::new(false));
    let sender = when_any((just_from({
        let called = called.clone();
        move || {
            called.store(true, Ordering::SeqCst);
            21
        }
    }),))
    .boxed();

    assert_eq!(
        sync_wait_with_env(sender, Env::with::<GetStopToken>(source.token())),
        Ok(None)
    );
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn any_sender_preserves_erased_sender_type_identity() {
    let sender = just(42).boxed();

    assert!(sender.is::<job_rs::Just<i32>>());
    assert_eq!(
        sender.type_id(),
        std::any::TypeId::of::<job_rs::Just<i32>>()
    );
    assert!(sender.type_name().contains("Just"));
    assert_eq!(sync_wait(sender), Ok(Some(42)));
}

#[test]
fn any_sender_preserves_erased_completion_signatures() {
    let value_sender = just(42).boxed();
    assert_eq!(
        completion_signatures_of_sender(&value_sender),
        CompletionSignatures::value::<i32>()
    );

    let error_sender = just_error_as::<i32, _>(StopErr(7)).boxed();
    assert_eq!(
        completion_signatures_of_sender(&error_sender),
        CompletionSignatures::error::<StopErr>()
    );

    let stopped_sender = just_stopped::<i32, StopErr>().boxed();
    assert_eq!(
        completion_signatures_of_sender(&stopped_sender),
        CompletionSignatures::stopped()
    );
}

#[test]
fn any_sender_recomputes_erased_completion_signatures_with_receiver_env() {
    let erased = just(5).unless_stop_requested().boxed();
    assert_eq!(
        completion_signatures_of_sender(&erased),
        CompletionSignatures::value::<i32>()
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    assert_eq!(
        completion_signatures_of_sender_with_env(&erased, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(sync_wait_with_env(erased, env), Ok(Some(5)));
}

#[test]
fn any_scheduler_preserves_completion_behavior_query() {
    let sender = schedule(any_scheduler(InlineScheduler));

    assert_eq!(
        get_completion_behavior::<SetValue, _>(&sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetStopped, _>(&sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );

    let error_sender = schedule(any_scheduler(error_scheduler("boom")));
    assert_eq!(
        get_completion_behavior::<SetError, _>(&error_sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
}

#[test]
fn any_scheduler_erased_schedule_forwards_value_stopped_and_error() {
    assert_eq!(
        sync_wait(schedule(any_scheduler(InlineScheduler))),
        Ok(Some(()))
    );
    assert_eq!(
        sync_wait(schedule(any_scheduler(stopped_scheduler()))),
        Ok(None)
    );
    assert_eq!(
        sync_wait(schedule(any_scheduler(error_scheduler("boom")))),
        Err("boom")
    );
}

#[test]
fn any_scheduler_schedule_sender_keeps_original_scheduler_snapshot() {
    let mut scheduler = any_scheduler(InlineScheduler);
    let original_sender = schedule(scheduler.clone());

    scheduler = any_scheduler(stopped_scheduler());

    assert_eq!(sync_wait(schedule(scheduler)), Ok(None));
    assert_eq!(sync_wait(original_sender), Ok(Some(())));
}

#[test]
fn completion_shape_adaptors_forward_custom_sender_environment() {
    let sender = just(Completion::<_, Infallible>::Value(7))
        .write_env(Env::with::<RequestId>(11))
        .materialize();

    assert_eq!(get_env(&sender).query::<RequestId>(), Some(11));
}

#[test]
fn split_and_ensure_started_preserve_source_sender_environment() {
    let split_sender = schedule(InlineScheduler).split();
    assert!(
        get_completion_scheduler::<Infallible, _>(&split_sender).is_some(),
        "split should preserve source completion scheduler"
    );
    assert_eq!(sync_wait(split_sender), Ok(Some(())));

    let started_sender = schedule(InlineScheduler).ensure_started();
    assert!(
        get_completion_scheduler::<Infallible, _>(&started_sender).is_some(),
        "ensure_started should preserve source completion scheduler"
    );
    assert_eq!(sync_wait(started_sender), Ok(Some(())));
}

#[test]
fn unless_stop_requested_forwards_child_sender_environment() {
    let sender = schedule(InlineScheduler).unless_stop_requested();

    assert!(
        get_completion_scheduler::<Infallible, _>(&sender).is_some(),
        "unless_stop_requested should forward child completion scheduler"
    );
}

#[test]
fn transfer_just_waits_for_scheduler_before_producing_value() {
    let scheduler = ImpulseScheduler::new();
    let work = transfer_just(scheduler.clone(), 13);

    let handle = thread::spawn(move || sync_wait(work));

    wait_until(|| scheduler.pending_len() == 1);
    assert!(!handle.is_finished());

    assert!(scheduler.start_next());
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Ok(Some(13))
    );
    assert!(scheduler.is_empty());
}

#[test]
fn transfer_just_forwards_scheduler_error_and_stopped() {
    assert_eq!(
        sync_wait(transfer_just(error_scheduler("boom"), 13)),
        Err("boom")
    );
    assert_eq!(sync_wait(transfer_just(stopped_scheduler(), 13)), Ok(None));
}

#[test]
fn scheduler_backed_senders_report_scheduler_completion_signatures() {
    assert_eq!(
        completion_signatures_of_sender(&schedule(InlineScheduler)),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&schedule(error_scheduler("boom"))),
        CompletionSignatures::new([
            CompletionSignature::error::<&'static str>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&schedule(stopped_scheduler())),
        CompletionSignatures::stopped()
    );

    assert_eq!(
        completion_signatures_of_sender(&transfer_just(InlineScheduler, 13)),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&transfer_just(error_scheduler(StopErr(7)), 13)),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn transfer_just_sender_env_exposes_completion_scheduler() {
    let sender = transfer_just(InlineScheduler, 13);
    let scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("transfer_just sender should expose completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
    assert_eq!(sync_wait(schedule(scheduler)), Ok(Some(())));
}

#[test]
fn transfer_just_sender_env_exposes_completion_behavior() {
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&transfer_just(InlineScheduler, 13)),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetStopped, _>(&transfer_just(InlineScheduler, 13)),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetError, _>(&transfer_just(error_scheduler("boom"), 13)),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&transfer_just(get_parallel_scheduler(), 13)),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );
}

#[test]
fn transfer_just_sender_env_exposes_completion_domain() {
    let pool = StaticThreadPool::new(1);
    let sender = transfer_just(pool.get_scheduler(), 13);

    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("static_thread_pool"))
    );
}

#[test]
fn on_sender_env_exposes_start_scheduler() {
    let sender = on(InlineScheduler, just(()));
    let scheduler = get_env(&sender)
        .query::<GetStartScheduler>()
        .expect("on sender env should expose start scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn on_exposes_start_scheduler_to_child_sender() {
    let work = on(InlineScheduler, read_env::<GetStartScheduler>())
        .then(|scheduler| get_forward_progress_guarantee(&scheduler));

    assert_eq!(
        sync_wait(work),
        Ok(Some(ForwardProgressGuarantee::WeaklyParallel))
    );
}

#[test]
fn starts_on_exposes_start_scheduler_to_child_sender() {
    let work = job_rs::starts_on(get_parallel_scheduler(), read_env::<GetStartScheduler>())
        .then(|scheduler| get_forward_progress_guarantee(&scheduler));

    assert_eq!(
        sync_wait(work),
        Ok(Some(ForwardProgressGuarantee::Parallel))
    );
}

#[test]
fn continues_on_sender_env_exposes_start_scheduler() {
    let sender = job_rs::continues_on(just(()), InlineScheduler);
    let scheduler = get_env(&sender)
        .query::<GetStartScheduler>()
        .expect("continues_on sender env should expose start scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn continues_on_source_reads_incoming_start_scheduler() {
    let source_scheduler = any_scheduler(get_parallel_scheduler());
    let work = job_rs::continues_on(read_env::<GetStartScheduler>(), InlineScheduler)
        .then(|scheduler| get_forward_progress_guarantee(&scheduler));

    assert_eq!(
        sync_wait_with_env(work, Env::with::<GetStartScheduler>(source_scheduler)),
        Ok(Some(ForwardProgressGuarantee::Parallel))
    );
}

#[test]
fn scheduler_adaptors_gate_child_completion_signatures() {
    assert_eq!(
        completion_signatures_of_sender(&job_rs::continues_on(just(13), InlineScheduler)),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::continues_on(
            just_error_as::<i32, _>(StopErr(7)),
            InlineScheduler,
        )),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::continues_on(
            just(13).map_error(|never| -> StopErr { match never {} }),
            error_scheduler(StopErr(9)),
        )),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::starts_on(
            error_scheduler(StopErr(7)),
            just(13).map_error(|never| -> StopErr { match never {} }),
        )),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let env = Env::with::<GetStartScheduler<StopErr>>(any_scheduler(error_scheduler(StopErr(11))));
    let sender = job_rs::starts_on(
        InlineScheduler,
        just(13).map_error(|never| -> StopErr { match never {} }),
    );
    assert_eq!(
        completion_signatures_of_sender_with_env(&sender, &env),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn continues_on_starts_source_before_target_scheduler_runs() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    let work = just_from({
        let called = called.clone();
        move || {
            called.store(true, Ordering::SeqCst);
            21
        }
    })
    .continues_on(scheduler.clone());

    let handle = thread::spawn(move || sync_wait(work));

    wait_until(|| called.load(Ordering::SeqCst) && scheduler.pending_len() == 1);
    assert!(!handle.is_finished());

    assert!(scheduler.start_next());
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Ok(Some(21))
    );
    assert!(scheduler.is_empty());
}

#[test]
fn on_transitions_value_completion_back_to_environment_start_scheduler() {
    let start = ImpulseScheduler::new();
    let finish = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    let work = on(start.clone(), {
        let called = called.clone();
        just_from(move || {
            called.store(true, Ordering::SeqCst);
            19
        })
    });
    let env = Env::with::<GetStartScheduler>(any_scheduler(finish.clone()));

    let handle = thread::spawn(move || sync_wait_with_env(work, env));

    wait_until(|| start.pending_len() == 1);
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(finish.pending_len(), 0);

    assert!(start.start_next());
    wait_until(|| called.load(Ordering::SeqCst) && finish.pending_len() == 1);
    assert!(!handle.is_finished());

    assert!(finish.start_next());
    assert_eq!(
        handle.join().expect("sync_wait thread panicked"),
        Ok(Some(19))
    );
    assert!(start.is_empty());
    assert!(finish.is_empty());
}

#[test]
fn on_uses_environment_start_scheduler_completion_result() {
    let work = on(InlineScheduler, just(13));
    let env = Env::with::<GetStartScheduler>(any_scheduler(stopped_scheduler()));

    assert_eq!(sync_wait_with_env(work, env), Ok(None));
}

#[test]
fn any_scheduler_completion_scheduler_preserves_identity() {
    let scheduler = any_scheduler(InlineScheduler);
    let sender = schedule(scheduler.clone());
    let completion_scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("any scheduler should round-trip through sender env");

    assert!(completion_scheduler == scheduler);
    assert_eq!(sync_wait(schedule(completion_scheduler)), Ok(Some(())));
}

#[test]
fn any_scheduler_preserves_completion_domain_query() {
    let pool = StaticThreadPool::new(1);
    let sender = schedule(any_scheduler(pool.get_scheduler()));

    assert_eq!(
        get_completion_domain::<SetValue, _>(&sender),
        Some(Domain::named("static_thread_pool"))
    );
}

#[test]
fn error_schedule_sender_env_exposes_error_completion_scheduler() {
    let sender = schedule(error_scheduler("boom"));
    let scheduler = get_completion_scheduler::<&'static str, _>(&sender)
        .expect("error scheduler should expose a completion scheduler");

    assert_eq!(sync_wait(schedule(scheduler)), Err("boom"));
}

#[test]
fn error_and_stopped_schedule_sender_env_expose_channel_completion_behavior() {
    let error_sender = schedule(error_scheduler("boom"));
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&error_sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetError, _>(&error_sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetStopped, _>(&error_sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );

    let stopped_sender = schedule(stopped_scheduler());
    assert_eq!(
        get_completion_behavior::<SetValue, _>(&stopped_sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
    assert_eq!(
        get_completion_behavior::<SetStopped, _>(&stopped_sender),
        Some(CompletionBehavior::INLINE_COMPLETION)
    );
}

#[test]
fn timed_schedule_sender_env_exposes_completion_scheduler() {
    let scheduler = TimedThreadContext::new().scheduler();
    let sender = schedule_after(scheduler, Duration::from_millis(1));
    let completion_scheduler = get_completion_scheduler::<Infallible, _>(&sender)
        .expect("timed scheduler should expose a completion scheduler");

    assert_eq!(
        get_forward_progress_guarantee(&completion_scheduler),
        ForwardProgressGuarantee::Concurrent
    );
    assert_eq!(sync_wait(schedule(completion_scheduler)), Ok(Some(())));
}

#[test]
fn timed_schedule_sender_env_exposes_completion_behavior() {
    let sender = schedule_after(
        TimedThreadContext::new().scheduler(),
        Duration::from_millis(1),
    );

    assert_eq!(
        get_completion_behavior::<SetValue, _>(&sender),
        Some(CompletionBehavior::ASYNCHRONOUS)
    );
}

#[test]
fn trampoline_scheduler_allows_deep_retry_without_stack_growth() {
    let remaining_errors = Arc::new(AtomicUsize::new(50_000));
    let work = job_rs::retry(on(
        TrampolineScheduler,
        FailsBeforeSuccess {
            remaining_errors: remaining_errors.clone(),
        },
    ));

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert_eq!(remaining_errors.load(Ordering::SeqCst), 0);
}

#[test]
fn any_scheduler_wraps_inline_scheduler() {
    let scheduler = any_scheduler(InlineScheduler);
    let copied = scheduler.clone();
    let called = Arc::new(AtomicBool::new(false));

    assert!(copied == scheduler);
    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        get_forward_progress_guarantee(&InlineScheduler)
    );
    assert_eq!(
        sync_wait(schedule(scheduler).then({
            let called = called.clone();
            move |()| {
                called.store(true, Ordering::SeqCst);
            }
        })),
        Ok(Some(()))
    );
    assert!(called.load(Ordering::SeqCst));
}

#[test]
fn any_scheduler_runs_child_work_on_wrapped_scheduler() {
    let main_thread = thread::current().id();
    let scheduler = any_scheduler(get_parallel_scheduler());
    let worker_thread = sync_wait(on(scheduler, just_from(|| thread::current().id())))
        .expect("any scheduler work failed")
        .expect("any scheduler work stopped");

    assert_ne!(worker_thread, main_thread);
}

#[test]
fn any_scheduler_wraps_static_thread_pool_scheduler() {
    let main_thread = thread::current().id();
    let pool = StaticThreadPool::new(1);
    let scheduler = any_scheduler(pool.scheduler());

    assert_eq!(
        get_forward_progress_guarantee(&scheduler),
        ForwardProgressGuarantee::Parallel
    );
    let worker_thread = sync_wait(on(scheduler, just_from(|| thread::current().id())))
        .expect("pool any scheduler work failed")
        .expect("pool any scheduler work stopped");
    assert_ne!(worker_thread, main_thread);
}

#[test]
fn any_scheduler_forwards_error_and_stopped_schedule_completions() {
    assert_eq!(
        sync_wait(schedule(any_scheduler(error_scheduler("boom")))),
        Err("boom")
    );
    assert_eq!(
        sync_wait(schedule(any_scheduler(stopped_scheduler()))),
        Ok(None)
    );
}

#[test]
fn any_scheduler_schedule_sender_keeps_scheduler_snapshot() {
    let scheduler = any_scheduler(InlineScheduler);
    let original_work = schedule(scheduler.clone());
    let scheduler = any_scheduler(stopped_scheduler());

    assert_eq!(sync_wait(schedule(scheduler)), Ok(None));
    assert_eq!(sync_wait(original_work), Ok(Some(())));
}

#[test]
fn finally_runs_cleanup_after_value_error_and_stopped() {
    let value_cleaned = Arc::new(AtomicBool::new(false));
    let value = just(42).finally({
        let value_cleaned = value_cleaned.clone();
        just_from(move || {
            value_cleaned.store(true, Ordering::SeqCst);
        })
    });
    assert_eq!(sync_wait(value), Ok(Some(42)));
    assert!(value_cleaned.load(Ordering::SeqCst));

    let error_cleaned = Arc::new(AtomicBool::new(false));
    let error = just_error_as::<i32, _>(StopErr(7)).finally({
        let error_cleaned = error_cleaned.clone();
        just_from(move || {
            error_cleaned.store(true, Ordering::SeqCst);
        })
        .map_error(StopErr::from)
    });
    assert_eq!(sync_wait(error), Err(StopErr(7)));
    assert!(error_cleaned.load(Ordering::SeqCst));

    let stopped_cleaned = Arc::new(AtomicBool::new(false));
    let stopped = just_stopped::<i32, Infallible>()
        .map_error(StopErr::from)
        .finally({
            let stopped_cleaned = stopped_cleaned.clone();
            just_from(move || {
                stopped_cleaned.store(true, Ordering::SeqCst);
            })
            .map_error(StopErr::from)
        });
    assert_eq!(sync_wait(stopped), Ok(None));
    assert!(stopped_cleaned.load(Ordering::SeqCst));
}

#[test]
fn finally_cleanup_error_or_stopped_overrides_original_completion() {
    let cleanup_error = just(42)
        .map_error(StopErr::from)
        .finally(just_error_as::<(), _>(StopErr(9)));
    assert_eq!(sync_wait(cleanup_error), Err(StopErr(9)));

    let cleanup_error_after_source_error =
        just_error_as::<i32, _>(StopErr(7)).finally(just_error_as::<(), _>(StopErr(9)));
    assert_eq!(sync_wait(cleanup_error_after_source_error), Err(StopErr(9)));

    let cleanup_stopped = just(42)
        .map_error(StopErr::from)
        .finally(just_stopped::<(), StopErr>());
    assert_eq!(sync_wait(cleanup_stopped), Ok(None));
}

#[test]
fn finally_sender_env_merges_source_and_cleanup_environments() {
    let sender = just(42)
        .write_env(Env::with::<RequestId>(7))
        .map_error(StopErr::from)
        .finally(
            just(())
                .write_env(Env::with::<TenantId>("blue"))
                .map_error(StopErr::from),
        );
    let env = get_env(&sender);

    assert_eq!(env.query::<RequestId>(), Some(7));
    assert_eq!(env.query::<TenantId>(), Some("blue"));
    assert_eq!(sync_wait(sender), Ok(Some(42)));
}

#[test]
fn finally_sender_env_recomputes_common_domain() {
    let sender = just(42)
        .write_env(Env::with::<GetDomain>(Domain::default_derived("source")))
        .map_error(StopErr::from)
        .finally(
            just(())
                .write_env(Env::with::<GetDomain>(Domain::default_derived("cleanup")))
                .map_error(StopErr::from),
        );

    assert_eq!(get_env(&sender).query::<GetDomain>(), Some(Domain::Default));
    assert_eq!(sync_wait(sender), Ok(Some(42)));
}

#[test]
fn continues_on_error_scheduler_forwards_error() {
    let work = job_rs::continues_on(
        just(42).map_error(|never| -> &'static str { match never {} }),
        error_scheduler("boom"),
    );

    assert_eq!(sync_wait(work), Err("boom"));
}

#[test]
fn stopped_as_optional_converts_scheduler_stopped_to_none_value() {
    let work = on(stopped_scheduler(), just(13)).stopped_as_optional();
    assert_eq!(sync_wait(work), Ok(Some(None)));
}

#[test]
fn stopped_as_error_converts_scheduler_stopped_to_error() {
    let work = on(stopped_scheduler(), just(13)).stopped_as_error(StopErr(-1));
    assert_eq!(sync_wait(work), Err(StopErr(-1)));
}

#[test]
fn into_variant_forwards_scheduler_stopped() {
    let work = on(stopped_scheduler(), just(13)).into_variant();
    assert_eq!(sync_wait(work), Ok(None));
}

#[test]
fn completion_behavior_matches_stdexec_bit_rules() {
    let asynchronous = CompletionBehavior::ASYNCHRONOUS;
    let asynchronous_affine = CompletionBehavior::ASYNCHRONOUS_AFFINE;
    let inline_completion = CompletionBehavior::INLINE_COMPLETION;

    assert!(!asynchronous.is_affine());
    assert!(asynchronous_affine.is_affine());
    assert!(inline_completion.is_affine());

    assert_eq!(asynchronous | asynchronous, asynchronous);
    assert_eq!(
        asynchronous_affine | asynchronous_affine,
        asynchronous_affine
    );
    assert_eq!(inline_completion | inline_completion, inline_completion);
    assert_eq!(asynchronous | asynchronous_affine, asynchronous);
    assert_eq!(
        asynchronous | inline_completion,
        CompletionBehavior::UNKNOWN
    );

    assert!((asynchronous | asynchronous_affine).is_always_asynchronous());
    assert!(!(asynchronous_affine | inline_completion).is_always_asynchronous());
    assert!((asynchronous_affine | inline_completion).is_affine());
    assert!((asynchronous_affine | inline_completion).may_be_asynchronous());
    assert!(!inline_completion.may_be_asynchronous());
}

#[test]
fn schedulers_report_forward_progress_guarantees() {
    assert_eq!(
        get_forward_progress_guarantee(&InlineScheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
    assert_eq!(
        get_forward_progress_guarantee(&get_parallel_scheduler()),
        ForwardProgressGuarantee::Parallel
    );
    assert_eq!(
        get_forward_progress_guarantee(&StaticThreadPool::new(2)),
        ForwardProgressGuarantee::Parallel
    );
    assert_eq!(
        get_forward_progress_guarantee(&StaticThreadPool::new(2).get_scheduler_on_thread(0)),
        ForwardProgressGuarantee::Concurrent
    );
    assert_eq!(
        get_forward_progress_guarantee(&SingleThreadContext::new().scheduler()),
        ForwardProgressGuarantee::Concurrent
    );
    assert_eq!(
        get_forward_progress_guarantee(&ImpulseScheduler::new()),
        ForwardProgressGuarantee::WeaklyParallel
    );
    assert_eq!(
        get_forward_progress_guarantee(&TrampolineScheduler),
        ForwardProgressGuarantee::WeaklyParallel
    );
    assert_eq!(
        get_forward_progress_guarantee(&error_scheduler("boom")),
        ForwardProgressGuarantee::WeaklyParallel
    );
    assert_eq!(
        get_forward_progress_guarantee(&stopped_scheduler()),
        ForwardProgressGuarantee::WeaklyParallel
    );
}

#[test]
fn standard_queries_are_marked_forwarding() {
    assert!(forwarding_query::<GetAllocator>());
    assert!(forwarding_query::<GetStopToken>());
    assert!(forwarding_query::<GetScheduler>());
    assert!(forwarding_query::<GetDelegationScheduler>());
    assert!(forwarding_query::<GetDelegateeScheduler>());
    assert!(forwarding_query::<RequestId>());
    assert!(!forwarding_query::<NonForwardingQuery>());
}

#[test]
fn associate_with_null_token_is_identity_for_value_error_and_stopped() {
    assert_eq!(sync_wait(just(42).associate(NullToken)), Ok(Some(42)));

    let error_sender = just_error_as::<i32, _>("boom").associate(NullToken);
    assert_eq!(sync_wait(error_sender), Err("boom"));

    let stopped_sender = just_stopped::<i32, Infallible>()
        .associate(NullToken)
        .upon_stopped(|| 67);
    assert_eq!(sync_wait(stopped_sender), Ok(Some(67)));
}

#[test]
fn associate_completion_signatures_add_stopped_or_report_expired_token() {
    assert_eq!(
        completion_signatures_of_sender(&just(42).associate(NullToken)),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&just_error_as::<i32, _>(StopErr(7)).associate(NullToken)),
        CompletionSignatures::new([
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    assert_eq!(
        completion_signatures_of_sender(&just_stopped::<i32, Infallible>().associate(NullToken)),
        CompletionSignatures::stopped()
    );

    assert_eq!(
        completion_signatures_of_sender(&just(42).associate(ExpiredToken)),
        CompletionSignatures::stopped()
    );

    let scope = CountingScope::new();
    let sender = just(42)
        .unless_stop_requested()
        .associate(scope.get_token());
    assert_eq!(
        completion_signatures_of_sender(&sender),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn associate_with_expired_token_completes_stopped() {
    let work = just(true).associate(ExpiredToken).upon_stopped(|| false);

    assert_eq!(sync_wait(work), Ok(Some(false)));
}

#[test]
fn associate_clone_rechecks_scope_state() {
    let scope = ManualScope::new();
    let work = just(42).associate(scope.token());

    assert_eq!(sync_wait(work.clone().upon_stopped(|| 67)), Ok(Some(42)));

    scope.close();

    assert_eq!(sync_wait(work.clone().upon_stopped(|| 67)), Ok(Some(67)));
    assert_eq!(sync_wait(work), Ok(Some(42)));
}

#[derive(Clone)]
struct DropFlag {
    dropped: Arc<AtomicBool>,
}

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[test]
fn associate_eagerly_drops_sender_payload_when_token_is_expired() {
    let dropped = Arc::new(AtomicBool::new(false));
    let payload = DropFlag {
        dropped: dropped.clone(),
    };

    let _work = just(payload).associate(ExpiredToken);

    assert!(dropped.load(Ordering::SeqCst));
}

#[test]
fn counting_scope_association_tracks_in_flight_count() {
    let scope = CountingScope::new();
    assert!(scope.is_open());
    assert!(scope.is_empty());
    assert_eq!(scope.op_count(), 0);
    assert!(CountingScope::MAX_ASSOCIATIONS > 0);

    let association = scope
        .get_token()
        .association()
        .expect("open counting scope should associate");

    assert!(!scope.is_empty());
    assert_eq!(scope.op_count(), 1);

    drop(association);

    assert!(scope.is_empty());
    assert_eq!(scope.op_count(), 0);
}

#[test]
fn counting_scope_unused_and_closed_scopes_are_safe_to_drop() {
    {
        let scope = CountingScope::new();
        assert!(scope.is_empty());
    }

    {
        let scope = CountingScope::new();
        scope.close();
        assert!(!scope.is_open());
        assert!(scope.is_empty());
    }
}

#[test]
fn counting_scope_join_waits_for_outstanding_association() {
    let scope = CountingScope::new();
    let association = scope
        .get_token()
        .association()
        .expect("open counting scope should associate");
    let joined = Arc::new(AtomicBool::new(false));
    let handle = thread::spawn({
        let joined = joined.clone();
        let join = scope.join();
        move || {
            assert_eq!(sync_wait(join), Ok(Some(())));
            joined.store(true, Ordering::SeqCst);
        }
    });

    thread::yield_now();
    assert!(!joined.load(Ordering::SeqCst));

    drop(association);

    handle.join().expect("join thread panicked");
    assert!(joined.load(Ordering::SeqCst));
}

#[test]
fn counting_scope_close_refuses_new_associations() {
    let scope = CountingScope::new();
    let first = associate(just(true), scope.get_token());
    assert_eq!(sync_wait(first), Ok(Some(true)));

    scope.close();
    assert!(!scope.is_open());

    let second = associate(just(true), scope.get_token()).upon_stopped(|| false);
    assert_eq!(sync_wait(second), Ok(Some(false)));
    assert_eq!(sync_wait(scope.join()), Ok(Some(())));
}

#[test]
fn counting_scope_request_stop_is_visible_to_associated_sender() {
    let scope = CountingScope::new();
    scope.request_stop();

    let work = associate(read_env::<GetStopToken>(), scope.get_token())
        .then(|token| token.stop_requested());

    assert_eq!(sync_wait(work), Ok(Some(true)));
    assert_eq!(sync_wait(scope.join()), Ok(Some(())));
}

#[test]
fn counting_scope_spawn_tracks_many_associated_operations() {
    let scope = CountingScope::new();
    let completed = Arc::new(AtomicUsize::new(0));

    for _ in 0..128 {
        spawn(
            just_from({
                let completed = completed.clone();
                move || {
                    completed.fetch_add(1, Ordering::SeqCst);
                }
            }),
            scope.get_token(),
        );
    }

    assert_eq!(sync_wait(scope.join()), Ok(Some(())));
    assert_eq!(completed.load(Ordering::SeqCst), 128);
    assert!(scope.is_empty());
}

#[test]
fn counting_scope_spawn_concurrent_join_senders_wait_for_inner_scope() {
    let pool = StaticThreadPool::new(4);
    let outer = CountingScope::new();
    let inner = CountingScope::new();
    let association = inner
        .get_token()
        .association()
        .expect("inner scope should start open");
    let completed = Arc::new(AtomicUsize::new(0));

    for _ in 0..32 {
        spawn(
            job_rs::starts_on(pool.get_scheduler(), inner.join()).then({
                let completed = completed.clone();
                move |()| {
                    completed.fetch_add(1, Ordering::SeqCst);
                }
            }),
            outer.get_token(),
        );
    }

    wait_until(|| outer.op_count() == 32);
    assert_eq!(completed.load(Ordering::SeqCst), 0);

    drop(association);

    assert_eq!(sync_wait(outer.join()), Ok(Some(())));
    assert_eq!(completed.load(Ordering::SeqCst), 32);
}

#[test]
fn simple_counting_scope_alias_matches_counting_scope_runtime_shape() {
    let scope = SimpleCountingScope::new();
    let work = associate(just(42), scope.get_token());

    assert_eq!(sync_wait(work), Ok(Some(42)));
    assert_eq!(sync_wait(scope.join()), Ok(Some(())));
}

#[test]
fn spawn_with_null_token_starts_sender() {
    let called = Arc::new(AtomicBool::new(false));
    spawn(
        {
            let called = called.clone();
            just_from(move || {
                called.store(true, Ordering::SeqCst);
            })
        },
        NullToken,
    );

    wait_until(|| called.load(Ordering::SeqCst));
}

#[test]
fn spawn_with_expired_token_drops_sender_without_running() {
    let dropped = Arc::new(AtomicBool::new(false));
    let called = Arc::new(AtomicBool::new(false));
    spawn(
        just(DropFlag {
            dropped: dropped.clone(),
        })
        .then({
            let called = called.clone();
            move |_payload| {
                called.store(true, Ordering::SeqCst);
            }
        }),
        ExpiredToken,
    );

    assert!(dropped.load(Ordering::SeqCst));
    assert!(!called.load(Ordering::SeqCst));
}

#[test]
fn spawn_with_env_provides_environment_to_sender() {
    let seen = Arc::new(Mutex::new(None));
    spawn_with_env(
        read_env::<RequestId>().then({
            let seen = seen.clone();
            move |request_id| {
                *seen.lock().expect("seen poisoned") = Some(request_id);
            }
        }),
        NullToken,
        Env::with::<RequestId>(42),
    );

    wait_until(|| seen.lock().expect("seen poisoned").is_some());
    assert_eq!(*seen.lock().expect("seen poisoned"), Some(42));
}

#[test]
fn spawn_with_env_uses_start_scheduler_from_environment() {
    let scheduler = ImpulseScheduler::new();
    let called = Arc::new(AtomicBool::new(false));
    spawn_with_env(
        just_from({
            let called = called.clone();
            move || {
                called.store(true, Ordering::SeqCst);
            }
        }),
        NullToken,
        Env::with::<GetStartScheduler>(any_scheduler(scheduler.clone())),
    );

    wait_until(|| scheduler.pending_len() == 1);
    assert!(!called.load(Ordering::SeqCst));
    assert!(scheduler.start_next());
    wait_until(|| called.load(Ordering::SeqCst));
}

#[test]
fn spawn_future_with_null_token_is_equivalent_to_sender() {
    let future = spawn_future(just((42, "hello".to_owned())), NullToken);

    assert_eq!(sync_wait(future), Ok(Some((42, "hello".to_owned()))));
}

#[test]
fn spawn_future_with_expired_token_completes_stopped() {
    let future = spawn_future(just(42), ExpiredToken).upon_stopped(|| 67);

    assert_eq!(sync_wait(future), Ok(Some(67)));
}

#[test]
fn spawn_future_starts_work_before_waiting_on_returned_sender() {
    let started = Arc::new(AtomicBool::new(false));
    let future = spawn_future(
        {
            let started = started.clone();
            just_from(move || {
                started.store(true, Ordering::SeqCst);
                42
            })
        },
        NullToken,
    );

    while !started.load(Ordering::SeqCst) {
        thread::yield_now();
    }

    assert_eq!(sync_wait(future), Ok(Some(42)));
}

#[test]
fn spawn_future_shares_one_result_across_multiple_waiters() {
    let calls = Arc::new(AtomicUsize::new(0));
    let future = spawn_future(
        {
            let calls = calls.clone();
            just_from(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                42
            })
        },
        NullToken,
    );

    assert_eq!(sync_wait(future.clone()), Ok(Some(42)));
    assert_eq!(sync_wait(future), Ok(Some(42)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn spawn_future_with_env_overlays_environment_for_started_work() {
    let future = spawn_future_with_env(
        read_env::<RequestId>(),
        NullToken,
        Env::with::<RequestId>(42),
    );

    assert_eq!(sync_wait(future), Ok(Some(42)));
}

#[test]
fn spawn_future_with_env_keeps_frame_allocation_until_future_is_observed() {
    let resource = MemoryResourceAdaptor::new();
    let frame_allocator = FrameAllocator::from_memory_resource(resource.clone());
    let future = spawn_future_with_env(
        read_env::<GetFrameAllocator>().then(|allocator| allocator.kind()),
        NullToken,
        Env::with::<GetFrameAllocator>(frame_allocator),
    );

    assert_eq!(resource.outstanding_allocations(), 1);
    assert_eq!(
        sync_wait(future),
        Ok(Some(FrameAllocatorKind::MemoryResource))
    );
    assert_eq!(resource.outstanding_allocations(), 0);
}

#[test]
fn spawn_future_reads_frame_allocator_from_sender_environment() {
    let resource = MemoryResourceAdaptor::new();
    let frame_allocator = FrameAllocator::from_memory_resource(resource.clone());
    let sender = get_frame_allocator()
        .then(|allocator| allocator.kind())
        .write_env(Env::with::<GetFrameAllocator>(frame_allocator));

    let future = spawn_future(sender, NullToken);

    assert_eq!(resource.outstanding_allocations(), 1);
    assert_eq!(
        sync_wait(future),
        Ok(Some(FrameAllocatorKind::MemoryResource))
    );
    assert_eq!(resource.outstanding_allocations(), 0);
}

#[test]
fn spawn_future_with_env_uses_explicit_frame_allocator_for_operation_frame() {
    let resource = MemoryResourceAdaptor::new();
    let sender = get_frame_allocator()
        .then(|allocator| allocator.kind())
        .write_env(Env::with::<GetFrameAllocator>(
            FrameAllocator::from_allocator(Allocator),
        ));

    let future = spawn_future_with_env(
        sender,
        NullToken,
        Env::with::<GetFrameAllocator>(FrameAllocator::from_memory_resource(resource.clone())),
    );

    assert_eq!(resource.outstanding_allocations(), 1);
    assert_eq!(
        sync_wait(future),
        Ok(Some(FrameAllocatorKind::SimpleAllocator))
    );
    assert_eq!(resource.outstanding_allocations(), 0);
}

#[test]
fn dropping_spawn_future_releases_frame_allocation() {
    let resource = MemoryResourceAdaptor::new();
    let frame_allocator = FrameAllocator::from_memory_resource(resource.clone());
    let future = spawn_future_with_env(
        just(42),
        NullToken,
        Env::with::<GetFrameAllocator>(frame_allocator),
    );

    assert_eq!(resource.outstanding_allocations(), 1);
    drop(future);

    wait_until(|| resource.outstanding_allocations() == 0);
}

#[test]
fn dropping_last_spawn_future_requests_stop_and_releases_frame() {
    let resource = MemoryResourceAdaptor::new();
    let frame_allocator = FrameAllocator::from_memory_resource(resource.clone());
    let started = Arc::new(AtomicBool::new(false));
    let stop_requested = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let future = spawn_future_with_env(
        read_env::<GetStopToken>().then({
            let started = started.clone();
            let stop_requested = stop_requested.clone();
            let done = done.clone();
            move |token| {
                let _callback = token.register_callback({
                    let stop_requested = stop_requested.clone();
                    move || {
                        stop_requested.store(true, Ordering::SeqCst);
                    }
                });
                started.store(true, Ordering::SeqCst);
                while !stop_requested.load(Ordering::SeqCst) {
                    thread::yield_now();
                }
                done.store(true, Ordering::SeqCst);
                42
            }
        }),
        NullToken,
        Env::with::<GetFrameAllocator>(frame_allocator),
    );

    wait_until(|| started.load(Ordering::SeqCst) && resource.outstanding_allocations() == 1);
    drop(future);
    wait_until(|| {
        stop_requested.load(Ordering::SeqCst)
            && done.load(Ordering::SeqCst)
            && resource.outstanding_allocations() == 0
    });
}

#[test]
fn async_scope_tracks_in_flight_work_until_completion() {
    let scope = AsyncScope::new();
    assert!(scope.is_empty());
    assert_eq!(scope.op_count(), 0);

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    scope.spawn(just_from(move || {
        started_tx.send(()).expect("started receiver dropped");
        release_rx.recv().expect("release sender dropped");
    }));

    started_rx.recv().expect("spawned task did not start");
    assert!(!scope.is_empty());
    assert_eq!(scope.op_count(), 1);

    release_tx.send(()).expect("spawned task dropped");
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert!(scope.is_empty());
    assert_eq!(scope.op_count(), 0);
}

#[test]
fn async_scope_on_empty_waits_for_work_spawned_by_work() {
    let scope = AsyncScope::new();
    let count = Arc::new(AtomicUsize::new(0));
    scope.spawn({
        let nested_scope = scope.clone();
        let count = count.clone();
        just_from(move || {
            count.fetch_add(1, Ordering::SeqCst);
            nested_scope.spawn({
                let count = count.clone();
                just_from(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                })
            });
        })
    });

    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert!(scope.is_empty());
}

#[test]
fn async_scope_nest_sender_can_be_discarded_without_work() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));

    {
        let nested = scope.nest(job_rs::starts_on(
            scheduler.clone(),
            just(()).then({
                let executed = executed.clone();
                move |()| {
                    executed.store(true, Ordering::SeqCst);
                }
            }),
        ));
        let _ = nested;
    }

    assert!(scope.is_empty());
    assert_eq!(scheduler.pending_len(), 0);
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert!(!executed.load(Ordering::SeqCst));
}

#[test]
fn async_scope_nest_tracks_started_sender_until_completion() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));
    let nested = scope.nest(job_rs::starts_on(
        scheduler.clone(),
        just(()).then({
            let executed = executed.clone();
            move |()| {
                executed.store(true, Ordering::SeqCst);
            }
        }),
    ));
    let started = Arc::new(AtomicBool::new(false));
    let join = thread::spawn({
        let started = started.clone();
        move || {
            started.store(true, Ordering::SeqCst);
            assert_eq!(sync_wait(nested), Ok(Some(())));
        }
    });

    wait_until(|| {
        started.load(Ordering::SeqCst) && scheduler.pending_len() == 1 && scope.op_count() == 1
    });
    assert!(!scope.is_empty());
    assert!(!executed.load(Ordering::SeqCst));

    assert!(scheduler.start_next());
    join.join().expect("nested sender thread panicked");
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));

    assert!(scope.is_empty());
    assert_eq!(scope.op_count(), 0);
    assert!(executed.load(Ordering::SeqCst));
}

#[test]
fn async_scope_spawn_with_env_provides_environment_to_sender() {
    let scope = AsyncScope::new();
    let seen = Arc::new(Mutex::new(None));
    scope.spawn_with_env(
        read_env::<RequestId>().then({
            let seen = seen.clone();
            move |request_id| {
                *seen.lock().expect("seen poisoned") = Some(request_id);
            }
        }),
        Env::with::<RequestId>(42),
    );

    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert_eq!(*seen.lock().expect("seen poisoned"), Some(42));
}

#[test]
fn async_scope_spawn_future_uses_sender_frame_allocator() {
    let scope = AsyncScope::new();
    let scheduler = ImpulseScheduler::new();
    let resource = MemoryResourceAdaptor::new();
    let frame_allocator = FrameAllocator::from_memory_resource(resource.clone());
    let sender = job_rs::starts_on(
        scheduler.clone(),
        get_frame_allocator()
            .then(|allocator| allocator.kind())
            .write_env(Env::with::<GetFrameAllocator>(frame_allocator)),
    );

    let future = scope.spawn_future(sender);

    wait_until(|| scheduler.pending_len() == 1 && resource.outstanding_allocations() == 1);
    assert_eq!(resource.outstanding_allocations(), 1);
    assert!(scheduler.start_next());
    assert_eq!(
        sync_wait(future),
        Ok(Some(FrameAllocatorKind::MemoryResource))
    );
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert_eq!(resource.outstanding_allocations(), 0);
}

#[test]
fn async_scope_request_stop_is_visible_to_spawned_work() {
    let scope = AsyncScope::new();
    scope.request_stop();

    let observed = Arc::new(AtomicBool::new(false));
    scope.spawn({
        let observed = observed.clone();
        read_env::<GetStopToken>().then(move |token| {
            observed.store(token.stop_requested(), Ordering::SeqCst);
        })
    });

    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert!(observed.load(Ordering::SeqCst));
}

#[test]
fn async_scope_can_be_dropped_empty() {
    {
        let scope = AsyncScope::new();
        assert!(scope.is_empty());
    }
}

#[test]
fn async_scope_drop_after_on_empty_keeps_spawned_work_completed() {
    let pool = StaticThreadPool::new(4);
    let completed = Arc::new(AtomicUsize::new(0));

    {
        let scope = AsyncScope::new();
        for _ in 0..10 {
            scope.spawn(job_rs::starts_on(
                pool.get_scheduler(),
                just(()).then({
                    let completed = completed.clone();
                    move |()| {
                        completed.fetch_add(1, Ordering::SeqCst);
                    }
                }),
            ));
        }

        assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    }

    assert_eq!(completed.load(Ordering::SeqCst), 10);
}

#[test]
fn async_scope_spawn_future_returned_sender_can_be_dropped() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));

    {
        let _future = scope.spawn_future(job_rs::starts_on(
            scheduler.clone(),
            just(()).then({
                let executed = executed.clone();
                move |()| {
                    executed.store(true, Ordering::SeqCst);
                }
            }),
        ));
    }

    assert!(!executed.load(Ordering::SeqCst));
    wait_until(|| scheduler.pending_len() == 1);
    assert!(scheduler.start_next());
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert!(executed.load(Ordering::SeqCst));
}

#[test]
fn async_scope_spawn_future_connected_receiver_is_not_notified_until_started() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));
    let future = scope.spawn_future(job_rs::starts_on(
        scheduler.clone(),
        just(()).then({
            let executed = executed.clone();
            move |()| {
                executed.store(true, Ordering::SeqCst);
            }
        }),
    ));
    let receiver = EnvRecordingReceiver::<(), Infallible>::new(Env::new());
    let observed = receiver.clone();
    let _operation = connect(future, receiver);

    assert!(!executed.load(Ordering::SeqCst));
    wait_until(|| scheduler.pending_len() == 1);
    assert!(scheduler.start_next());
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));

    assert!(executed.load(Ordering::SeqCst));
    assert_eq!(observed.completion(), None);
}

#[test]
fn async_scope_spawn_future_started_receiver_observes_completion() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));
    let future = scope.spawn_future(job_rs::starts_on(
        scheduler.clone(),
        just(()).then({
            let executed = executed.clone();
            move |()| {
                executed.store(true, Ordering::SeqCst);
            }
        }),
    ));
    let receiver = EnvRecordingReceiver::<(), Infallible>::new(Env::new());
    let observed = receiver.clone();
    let operation = connect(future, receiver);
    let started = Arc::new(AtomicBool::new(false));
    let join = thread::spawn({
        let started = started.clone();
        move || {
            started.store(true, Ordering::SeqCst);
            start(operation);
        }
    });

    wait_until(|| started.load(Ordering::SeqCst) && scheduler.pending_len() == 1);
    assert!(!executed.load(Ordering::SeqCst));
    assert_eq!(observed.completion(), None);

    assert!(scheduler.start_next());
    join.join().expect("operation thread panicked");
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));

    assert!(executed.load(Ordering::SeqCst));
    assert_eq!(observed.completion(), Some(Completion::Value(())));
}

#[test]
fn async_scope_spawn_future_returned_sender_can_start_after_source_completed() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));
    let future = scope.spawn_future(job_rs::starts_on(
        scheduler.clone(),
        just(()).then({
            let executed = executed.clone();
            move |()| {
                executed.store(true, Ordering::SeqCst);
            }
        }),
    ));

    assert!(!executed.load(Ordering::SeqCst));
    wait_until(|| scheduler.pending_len() == 1);
    assert!(scheduler.start_next());
    wait_until(|| executed.load(Ordering::SeqCst));

    let receiver = EnvRecordingReceiver::<(), Infallible>::new(Env::new());
    let observed = receiver.clone();
    start(connect(future, receiver));

    assert_eq!(observed.completion(), Some(Completion::Value(())));
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
}

#[test]
fn async_scope_spawn_future_accepts_value_error_and_stopped_senders() {
    let scope = AsyncScope::new();

    assert_eq!(sync_wait(scope.spawn_future(just(13))), Ok(Some(13)));
    assert_eq!(
        sync_wait(scope.spawn_future(just_error_as::<i32, _>(StopErr(9)))),
        Err(StopErr(9))
    );
    assert_eq!(
        sync_wait(scope.spawn_future(just_stopped::<i32, StopErr>())),
        Ok(None)
    );
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
}

#[test]
fn async_scope_spawn_future_keeps_scope_non_empty_until_work_runs() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));

    let _future = scope.spawn_future(job_rs::starts_on(
        scheduler.clone(),
        just(()).then({
            let executed = executed.clone();
            move |()| {
                executed.store(true, Ordering::SeqCst);
            }
        }),
    ));

    assert!(!scope.is_empty());
    assert_eq!(scope.op_count(), 1);
    assert!(!executed.load(Ordering::SeqCst));

    wait_until(|| scheduler.pending_len() == 1);
    assert!(scheduler.start_next());
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));

    assert!(scope.is_empty());
    assert_eq!(scope.op_count(), 0);
    assert!(executed.load(Ordering::SeqCst));
}

#[test]
fn async_scope_request_stop_nested_spawn_future_finishes() {
    let scheduler = ImpulseScheduler::new();
    let scope = AsyncScope::new();
    let inner = scope.spawn_future(job_rs::starts_on(scheduler.clone(), just(())));
    let outer = scope.spawn_future(inner);

    scope.request_stop();

    wait_until(|| scheduler.pending_len() == 1);
    assert!(scheduler.start_next());
    assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
    assert_eq!(sync_wait(outer), Ok(Some(())));
    assert!(scope.is_empty());
}

#[test]
fn async_scope_on_empty_can_be_awaited_from_task() {
    let scope = AsyncScope::new();
    let work = task(async move { await_sender(scope.on_empty()).await });

    assert_eq!(sync_wait(work), Ok(Some(())));
}

#[test]
fn start_now_spawns_one_sender_and_waits_asynchronously() {
    let scope = AsyncScope::new();
    let executed = Arc::new(AtomicBool::new(false));
    let stage = start_now(
        scope,
        ({
            let executed = executed.clone();
            just_from(move || {
                executed.store(true, Ordering::SeqCst);
            })
        },),
    );

    assert_eq!(sync_wait(stage.async_wait()), Ok(Some(())));
    assert!(executed.load(Ordering::SeqCst));
}

#[test]
fn start_now_spawns_multiple_senders() {
    let scope = AsyncScope::new();
    let count = Arc::new(AtomicUsize::new(0));
    let stage = start_now(
        scope,
        (
            {
                let count = count.clone();
                just_from(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                })
            },
            {
                let count = count.clone();
                just_from(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                })
            },
        ),
    );

    assert_eq!(sync_wait(stage.async_wait()), Ok(Some(())));
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[test]
fn start_now_spawns_five_senders() {
    let scope = AsyncScope::new();
    let count = Arc::new(AtomicUsize::new(0));
    let sender = |count: Arc<AtomicUsize>| {
        just_from(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })
    };
    let stage = start_now(
        scope,
        (
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
        ),
    );

    assert_eq!(sync_wait(stage.async_wait()), Ok(Some(())));
    assert_eq!(count.load(Ordering::SeqCst), 5);
}

#[test]
fn start_now_accepts_eight_senders() {
    let scope = AsyncScope::new();
    let count = Arc::new(AtomicUsize::new(0));
    let sender = |count: Arc<AtomicUsize>| {
        just_from(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })
    };
    let stage = start_now(
        scope,
        (
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
            sender(count.clone()),
        ),
    );

    assert_eq!(sync_wait(stage.async_wait()), Ok(Some(())));
    assert_eq!(count.load(Ordering::SeqCst), 8);
}

#[test]
fn start_now_with_env_provides_environment_and_scope_stop_token() {
    let scope = AsyncScope::new();
    scope.request_stop();
    let seen_request = Arc::new(Mutex::new(None));
    let seen_stop = Arc::new(AtomicBool::new(false));
    let stage = start_now_with_env(
        scope,
        (
            read_env::<RequestId>().then({
                let seen_request = seen_request.clone();
                move |request_id| {
                    *seen_request.lock().expect("seen request poisoned") = Some(request_id);
                }
            }),
            read_env::<GetStopToken>().then({
                let seen_stop = seen_stop.clone();
                move |token| {
                    seen_stop.store(token.stop_requested(), Ordering::SeqCst);
                }
            }),
        ),
        Env::with::<RequestId>(99),
    );

    assert_eq!(sync_wait(stage.async_wait()), Ok(Some(())));
    assert_eq!(
        *seen_request.lock().expect("seen request poisoned"),
        Some(99)
    );
    assert!(seen_stop.load(Ordering::SeqCst));
}

#[test]
fn fork_join_broadcasts_value_to_multiple_branches() {
    let work = fork_join(
        just(42),
        (
            |value| just(value + 1),
            |value| just(value * 2),
            |value| just(value - 2),
        ),
    );

    assert_eq!(sync_wait(work), Ok(Some((43, 84, 40))));
}

#[test]
fn fork_join_accepts_five_branches() {
    let work = fork_join(
        just(10),
        (
            |value| just(value + 1),
            |value| just(value + 2),
            |value| just(value + 3),
            |value| just(value + 4),
            |value| just(value + 5),
        ),
    );

    assert_eq!(sync_wait(work), Ok(Some((11, 12, 13, 14, 15))));
}

#[test]
fn fork_join_can_be_used_as_sender_ext_method() {
    let work = just(10).fork_join((|value| just(value + 1), |value| just(value + 2)));

    assert_eq!(sync_wait(work), Ok(Some((11, 12))));
}

#[test]
fn fork_join_with_empty_value_channel_runs_void_branches() {
    let witness = Arc::new(AtomicUsize::new(0));
    let work = fork_join(
        just(()),
        (
            {
                let witness = witness.clone();
                move |()| {
                    just_from(move || {
                        witness.fetch_add(1, Ordering::SeqCst);
                    })
                }
            },
            {
                let witness = witness.clone();
                move |()| {
                    just_from(move || {
                        witness.fetch_add(1, Ordering::SeqCst);
                    })
                }
            },
        ),
    );

    assert_eq!(sync_wait(work), Ok(Some(((), ()))));
    assert_eq!(witness.load(Ordering::SeqCst), 2);
}

#[test]
fn fork_join_can_be_nested() {
    let witness = Arc::new(AtomicUsize::new(0));
    let work = just_from({
        let witness = witness.clone();
        move || {
            witness.fetch_add(1, Ordering::SeqCst);
        }
    })
    .fork_join((
        {
            let witness = witness.clone();
            move |()| {
                just_from(move || {
                    witness.fetch_add(1, Ordering::SeqCst);
                })
            }
        },
        {
            let witness = witness.clone();
            move |()| {
                fork_join(
                    just(()),
                    (
                        {
                            let witness = witness.clone();
                            move |()| {
                                just_from(move || {
                                    witness.fetch_add(1, Ordering::SeqCst);
                                })
                            }
                        },
                        {
                            let witness = witness.clone();
                            move |()| {
                                just_from(move || {
                                    witness.fetch_add(1, Ordering::SeqCst);
                                })
                            }
                        },
                    ),
                )
            }
        },
    ));

    assert_eq!(sync_wait(work), Ok(Some(((), ((), ())))));
    assert_eq!(witness.load(Ordering::SeqCst), 4);
}

#[test]
fn fork_join_forwards_source_error_without_running_branches() {
    let branch_ran = Arc::new(AtomicBool::new(false));
    let work = fork_join(
        just_error_as::<i32, _>(StopErr(5)),
        ({
            let branch_ran = branch_ran.clone();
            move |value| {
                branch_ran.store(true, Ordering::SeqCst);
                just(value).map_error(StopErr::from)
            }
        },),
    );

    assert_eq!(sync_wait(work), Err(StopErr(5)));
    assert!(!branch_ran.load(Ordering::SeqCst));
}

#[test]
fn fork_join_forwards_branch_error() {
    let work = fork_join(
        just(42).map_error(|never| -> StopErr { match never {} }),
        (
            |value| just(value).map_error(StopErr::from),
            |_value| just_error_as::<i32, _>(StopErr(7)),
        ),
    );

    assert_eq!(sync_wait(work), Err(StopErr(7)));
}

#[test]
fn fork_join_accepts_eight_branches_and_forwards_error() {
    let work = fork_join(
        just(10).map_error(|never| -> StopErr { match never {} }),
        (
            |value| just(value + 1).map_error(StopErr::from),
            |value| just(value + 2).map_error(StopErr::from),
            |value| just(value + 3).map_error(StopErr::from),
            |_value| just_error_as::<i32, _>(StopErr(8)),
            |value| just(value + 5).map_error(StopErr::from),
            |value| just(value + 6).map_error(StopErr::from),
            |value| just(value + 7).map_error(StopErr::from),
            |value| just(value + 8).map_error(StopErr::from),
        ),
    );

    assert_eq!(sync_wait(work), Err(StopErr(8)));
}

#[test]
fn fork_join_forwards_stopped_completion() {
    let source_stopped = fork_join(
        just_stopped::<i32, StopErr>(),
        (|value| just(value).map_error(StopErr::from),),
    );
    assert_eq!(sync_wait(source_stopped), Ok(None));

    let branch_stopped = fork_join(
        just(42).map_error(|never| -> StopErr { match never {} }),
        (
            |value| just(value).map_error(StopErr::from),
            |_value| just_stopped::<i32, StopErr>(),
        ),
    );
    assert_eq!(sync_wait(branch_stopped), Ok(None));
}

#[test]
fn fork_join_forwards_source_sender_environment() {
    let sender = just(13)
        .write_env(Env::with::<RequestId>(99))
        .map_error(StopErr::from)
        .fork_join((|value| just(value + 1).map_error(StopErr::from),));

    assert_eq!(get_env(&sender).query::<RequestId>(), Some(99));
    assert_eq!(sync_wait(sender), Ok(Some((14,))));
}

#[test]
fn fork_join_completion_signatures_follow_source_reachability() {
    let source_error = fork_join(
        just_error_as::<i32, _>(StopErr(5)),
        (|value| just(value + 1).map_error(|never| -> StopErr { match never {} }),),
    );
    assert_eq!(
        completion_signatures_of_sender(&source_error),
        CompletionSignatures::error::<StopErr>()
    );

    let source_stopped = fork_join(
        just_stopped::<i32, StopErr>(),
        (|value| just(value + 1).map_error(|never| -> StopErr { match never {} }),),
    );
    assert_eq!(
        completion_signatures_of_sender(&source_stopped),
        CompletionSignatures::stopped()
    );

    let empty_branches = fork_join(just(42).map_error(StopErr::from), ());
    assert_eq!(
        completion_signatures_of_sender(&empty_branches),
        CompletionSignatures::value::<()>()
    );

    let source_value_or_error = fork_join(
        just(42).then_result(|value| -> Result<i32, StopErr> { Ok(value) }),
        (
            |value| just(value + 1).map_error(|never| -> StopErr { match never {} }),
            |value| just(value + 2).map_error(|never| -> StopErr { match never {} }),
        ),
    );
    assert_eq!(
        completion_signatures_of_sender(&source_value_or_error),
        CompletionSignatures::new([
            CompletionSignature::value::<(i32, i32)>(),
            CompletionSignature::error::<StopErr>(),
            CompletionSignature::stopped(),
        ])
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let stop_sensitive_source = fork_join(
        just(42).unless_stop_requested(),
        (|value| just(value + 1).map_error(|never| -> Infallible { match never {} }),),
    );
    assert_eq!(
        completion_signatures_of_sender_with_env(&stop_sensitive_source, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<(i32,)>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn sequence_with_no_senders_completes_unit() {
    assert_eq!(sync_wait(sequence(())), Ok(Some(())));
}

#[test]
fn sequence_with_one_sender_preserves_completion() {
    assert_eq!(sync_wait(sequence((just(42),))), Ok(Some(42)));
    assert_eq!(
        sync_wait(sequence((just_error_as::<i32, _>(StopErr(1)),))),
        Err(StopErr(1))
    );
    assert_eq!(
        sync_wait(sequence((just_stopped::<i32, StopErr>(),))),
        Ok(None)
    );
}

#[test]
fn sequence_runs_prefix_senders_before_final_sender() {
    let calls = Arc::new(AtomicUsize::new(0));
    let work = sequence((
        {
            let calls = calls.clone();
            just_from(move || {
                calls.fetch_add(1, Ordering::SeqCst);
            })
        },
        {
            let calls = calls.clone();
            just_from(move || {
                calls.fetch_add(1, Ordering::SeqCst);
            })
        },
        just(42),
    ));

    assert_eq!(sync_wait(work), Ok(Some(42)));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn sequence_accepts_five_senders() {
    let calls = Arc::new(AtomicUsize::new(0));
    let step = |calls: Arc<AtomicUsize>| {
        just_from(move || {
            calls.fetch_add(1, Ordering::SeqCst);
        })
        .map_error(StopErr::from)
    };
    let work = sequence((
        step(calls.clone()),
        step(calls.clone()),
        step(calls.clone()),
        step(calls.clone()),
        just(42).map_error(StopErr::from),
    ));

    assert_eq!(sync_wait(work), Ok(Some(42)));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[test]
fn sequence_short_circuits_on_prefix_error() {
    let ran_final = Arc::new(AtomicBool::new(false));
    let work = sequence((just_error_as::<(), _>(StopErr(7)), {
        let ran_final = ran_final.clone();
        just_from(move || {
            ran_final.store(true, Ordering::SeqCst);
            42
        })
        .map_error(StopErr::from)
    }));

    assert_eq!(sync_wait(work), Err(StopErr(7)));
    assert!(!ran_final.load(Ordering::SeqCst));
}

#[test]
fn sequence_eight_way_short_circuits_on_prefix_error() {
    let calls = Arc::new(AtomicUsize::new(0));
    let step = |calls: Arc<AtomicUsize>| {
        just_from(move || {
            calls.fetch_add(1, Ordering::SeqCst);
        })
        .map_error(StopErr::from)
    };
    let work = sequence((
        step(calls.clone()),
        step(calls.clone()),
        just_error_as::<(), _>(StopErr(8)),
        step(calls.clone()),
        step(calls.clone()),
        step(calls.clone()),
        step(calls.clone()),
        just(42).map_error(StopErr::from),
    ));

    assert_eq!(sync_wait(work), Err(StopErr(8)));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn sequence_short_circuits_on_final_error() {
    let work = sequence((
        just(()).map_error(StopErr::from),
        just_error_as::<i32, _>(StopErr(8)),
    ));

    assert_eq!(sync_wait(work), Err(StopErr(8)));
}

#[test]
fn sequence_short_circuits_on_stopped() {
    assert_eq!(
        sync_wait(sequence((just_stopped::<(), Infallible>(), just(42)))),
        Ok(None)
    );
    assert_eq!(
        sync_wait(sequence((just(()), just_stopped::<i32, Infallible>()))),
        Ok(None)
    );
}

#[test]
fn sequence_forwards_environment_to_each_sender() {
    let work = sequence((
        read_env::<RequestId>().then(|request_id| assert_eq!(request_id, 41)),
        read_env::<RequestId>().then(|request_id| request_id + 1),
    ));

    assert_eq!(
        sync_wait_with_env(work, Env::with::<RequestId>(41)),
        Ok(Some(42))
    );
}

#[test]
fn sequence_sender_env_merges_child_environments() {
    let first_env = make_env(
        Env::with::<RequestId>(7),
        Env::with::<GetDomain>(Domain::default_derived("first")),
    );
    let second_env = make_env(
        Env::with::<TenantId>("blue"),
        Env::with::<GetDomain>(Domain::default_derived("second")),
    );
    let sender = sequence((
        just(()).write_env(first_env),
        just(42).write_env(second_env),
    ));
    let env = get_env(&sender);

    assert_eq!(env.query::<RequestId>(), Some(7));
    assert_eq!(env.query::<TenantId>(), Some("blue"));
    assert_eq!(env.query::<GetDomain>(), Some(Domain::Default));
    assert_eq!(sync_wait(sender), Ok(Some(42)));
}

#[test]
fn sequence_completion_signatures_follow_reachable_prefixes() {
    assert_eq!(
        completion_signatures_of_sender(&sequence(())),
        CompletionSignatures::value::<()>()
    );
    assert_eq!(
        completion_signatures_of_sender(&sequence((just(42),))),
        CompletionSignatures::value::<i32>()
    );
    assert_eq!(
        completion_signatures_of_sender(&sequence((just_error_as::<i32, _>(StopErr(1)),))),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&sequence((just_stopped::<i32, StopErr>(),))),
        CompletionSignatures::stopped()
    );

    let prefix_error = sequence((
        just_error_as::<(), _>(StopErr(7)),
        just(42).map_error(|never| -> StopErr { match never {} }),
    ));
    assert_eq!(
        completion_signatures_of_sender(&prefix_error),
        CompletionSignatures::error::<StopErr>()
    );

    let prefix_stopped = sequence((
        just_stopped::<(), StopErr>(),
        just(42).map_error(|never| -> StopErr { match never {} }),
    ));
    assert_eq!(
        completion_signatures_of_sender(&prefix_stopped),
        CompletionSignatures::stopped()
    );

    let prefix_value_or_error = sequence((
        just(()).then_result(|()| -> Result<(), StopErr> { Ok(()) }),
        just(42).map_error(|never| -> StopErr { match never {} }),
    ));
    assert_eq!(
        completion_signatures_of_sender(&prefix_value_or_error),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::error::<StopErr>(),
        ])
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let stop_sensitive_prefix = sequence((just(()).unless_stop_requested(), just(42)));
    assert_eq!(
        completion_signatures_of_sender_with_env(&stop_sensitive_prefix, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<i32>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn repeat_n_sender_runs_zero_times() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_n_sender(RepeatStep::new(counter.clone()), 0);

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}

#[test]
fn repeat_n_completion_signatures_follow_iteration_count_and_child_sender() {
    assert_eq!(
        completion_signatures_of_sender(&repeat_n_sender(just(()), 3)),
        CompletionSignatures::value::<()>()
    );
    assert_eq!(
        completion_signatures_of_sender(&repeat_n_sender(just_error_as::<(), _>(StopErr(7)), 3)),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&repeat_n_sender(just_stopped::<(), StopErr>(), 3)),
        CompletionSignatures::stopped()
    );

    let zero_from_error_child = repeat_n_sender(just_error_as::<(), _>(StopErr(7)), 0);
    assert_eq!(
        completion_signatures_of_sender(&zero_from_error_child),
        CompletionSignatures::value::<()>()
    );

    let zero_from_factory = job_rs::repeat_n(0, |_| just_error_as::<(), _>(StopErr(7)));
    assert_eq!(
        completion_signatures_of_sender(&zero_from_factory),
        CompletionSignatures::value::<()>()
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let stop_aware = repeat_n_sender(just(()).unless_stop_requested(), 3);
    assert_eq!(
        completion_signatures_of_sender_with_env(&stop_aware, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::stopped(),
        ])
    );

    let env_child = read_env::<RequestId>().then(|_| ());
    assert_eq!(
        completion_signatures_of_sender(&repeat_n_sender(env_child, 3)),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::error::<EnvError>(),
        ])
    );
}

#[test]
fn repeat_until_completion_signatures_follow_cloneable_child_sender() {
    assert_eq!(
        completion_signatures_of_sender(&job_rs::repeat_until(just(true))),
        CompletionSignatures::value::<()>()
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::repeat_until(just_error_as::<bool, _>(StopErr(
            7
        )))),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::repeat_until(just_stopped::<bool, StopErr>())),
        CompletionSignatures::stopped()
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let stop_aware = job_rs::repeat_until(just(false).unless_stop_requested());
    assert_eq!(
        completion_signatures_of_sender_with_env(&stop_aware, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<()>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn repeat_completion_signatures_only_preserve_non_value_child_completions() {
    assert_eq!(
        completion_signatures_of_sender(&job_rs::repeat(just(()))),
        CompletionSignatures::empty()
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::repeat(just_error_as::<(), _>(StopErr(7)))),
        CompletionSignatures::error::<StopErr>()
    );
    assert_eq!(
        completion_signatures_of_sender(&job_rs::repeat(just_stopped::<(), StopErr>())),
        CompletionSignatures::stopped()
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let stop_aware = job_rs::repeat(just(()).unless_stop_requested());
    assert_eq!(
        completion_signatures_of_sender_with_env(&stop_aware, &env),
        CompletionSignatures::stopped()
    );
}

#[test]
fn repeat_n_sender_runs_multiple_times() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_n_sender(RepeatStep::new(counter.clone()), 3);

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}

#[test]
fn repeat_n_sender_ext_method_repeats_cloneable_sender() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = just(counter.clone()).then(|counter| {
        counter.fetch_add(1, Ordering::SeqCst);
    });

    assert_eq!(sync_wait(work.repeat_n(4)), Ok(Some(())));
    assert_eq!(counter.load(Ordering::SeqCst), 4);
}

#[test]
fn repeat_n_sender_forwards_error_and_stops_repeating() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_n_sender(RepeatStep::new(counter.clone()).fail_at(3), 10);

    assert_eq!(sync_wait(work), Err(StopErr(3)));
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}

#[test]
fn repeat_n_sender_forwards_stopped_and_stops_repeating() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_n_sender(RepeatStep::new(counter.clone()).stop_at(3), 10);

    assert_eq!(sync_wait(work), Ok(None));
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}

#[test]
fn repeat_n_sender_handles_deep_loops_without_recursion() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_n_sender(RepeatStep::new(counter.clone()), 100_000);

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert_eq!(counter.load(Ordering::SeqCst), 100_000);
}

#[test]
fn repeat_n_sender_forwards_environment_each_iteration() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = read_env::<RequestId>()
        .then({
            let counter = counter.clone();
            move |request_id| {
                assert_eq!(request_id, 42);
                counter.fetch_add(1, Ordering::SeqCst);
            }
        })
        .repeat_n(3);

    assert_eq!(
        sync_wait_with_env(work, Env::with::<RequestId>(42)),
        Ok(Some(()))
    );
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}

#[test]
fn repeat_until_repeats_until_predicate_is_true() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_until_with({
        let counter = counter.clone();
        move || {
            let counter = counter.clone();
            just_from(move || counter.fetch_add(1, Ordering::SeqCst) + 1 >= 5)
        }
    });

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert_eq!(counter.load(Ordering::SeqCst), 5);
}

#[test]
fn repeat_until_forwards_error() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_until_with({
        let counter = counter.clone();
        move || {
            let counter = counter.clone();
            just_from(move || counter.fetch_add(1, Ordering::SeqCst) + 1)
                .map_error(|never| -> &'static str { match never {} })
                .then_result(|iteration| {
                    if iteration == 3 {
                        Err("boom")
                    } else {
                        Ok(false)
                    }
                })
        }
    });

    assert_eq!(sync_wait(work), Err("boom"));
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}

#[test]
fn repeat_until_forwards_stopped() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_until_with({
        let counter = counter.clone();
        move || {
            let iteration = counter.fetch_add(1, Ordering::SeqCst) + 1;
            if iteration == 3 {
                just_stopped::<bool, Infallible>().boxed()
            } else {
                just(false).boxed()
            }
        }
    });

    assert_eq!(sync_wait(work), Ok(None));
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}

#[test]
fn repeat_until_handles_deep_loops_without_recursion() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_until_with({
        let counter = counter.clone();
        move || {
            let counter = counter.clone();
            just_from(move || counter.fetch_add(1, Ordering::SeqCst) + 1 == 10_000)
        }
    });

    assert_eq!(sync_wait(work), Ok(Some(())));
    assert_eq!(counter.load(Ordering::SeqCst), 10_000);
}

#[test]
fn repeat_repeats_until_error() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_with({
        let counter = counter.clone();
        move || {
            let counter = counter.clone();
            just_from(move || counter.fetch_add(1, Ordering::SeqCst) + 1)
                .map_error(|never| -> &'static str { match never {} })
                .then_result(
                    |iteration| {
                        if iteration == 4 { Err("done") } else { Ok(()) }
                    },
                )
        }
    });

    assert_eq!(sync_wait(work), Err("done"));
    assert_eq!(counter.load(Ordering::SeqCst), 4);
}

#[test]
fn repeat_repeats_until_stopped() {
    let counter = Arc::new(AtomicUsize::new(0));
    let work = repeat_with({
        let counter = counter.clone();
        move || {
            let iteration = counter.fetch_add(1, Ordering::SeqCst) + 1;
            if iteration == 4 {
                just_stopped::<(), Infallible>().boxed()
            } else {
                just(()).boxed()
            }
        }
    });

    assert_eq!(sync_wait(work), Ok(None));
    assert_eq!(counter.load(Ordering::SeqCst), 4);
}

#[test]
fn variant_sender_defaults_to_first_alternative() {
    let variant = variant_sender_first::<_, job_rs::Just<i32>>(just(()));

    assert_eq!(variant.index(), 0);
    assert_eq!(sync_wait(variant), Ok(Some(Either::Left(()))));
}

#[test]
fn variant_sender_can_emplace_second_alternative() {
    let mut variant = variant_sender_first::<_, job_rs::Just<i32>>(just(()));
    variant.emplace_second(just(42));

    assert_eq!(variant.index(), 1);
    assert_eq!(sync_wait(variant), Ok(Some(Either::Right(42))));
}

#[test]
fn variant_sender_can_be_dispatched_in_then() {
    let mut variant = variant_sender_first::<_, job_rs::Just<i32>>(just(()));
    let first = variant.clone().then(|value| match value {
        Either::Left(()) => 0,
        Either::Right(value) => value,
    });
    assert_eq!(sync_wait(first), Ok(Some(0)));

    variant.emplace_second(just(42));
    let second = variant.then(|value| match value {
        Either::Left(()) => 0,
        Either::Right(value) => value,
    });
    assert_eq!(sync_wait(second), Ok(Some(42)));
}

#[test]
fn variant_sender_forwards_error_from_active_alternative() {
    let variant = variant_sender_second::<job_rs::Just<i32>, _>(just_error_as::<i32, _>("boom"));

    assert_eq!(sync_wait(variant), Err(Either::Right("boom")));
}

#[test]
fn variant_sender_forwards_stopped_from_active_alternative() {
    let variant = variant_sender_second::<job_rs::Just<i32>, _>(just_stopped::<i32, Infallible>());

    assert_eq!(sync_wait(variant), Ok(None));
}

#[test]
fn variant_sender_completion_signatures_follow_active_alternative() {
    let first = variant_sender_first::<_, job_rs::Just<i32>>(just(()));
    assert_eq!(
        completion_signatures_of_sender(&first),
        CompletionSignatures::value::<Either<(), i32>>()
    );

    let second_error =
        variant_sender_second::<job_rs::Just<i32>, _>(just_error_as::<i32, _>(StopErr(7)));
    assert_eq!(
        completion_signatures_of_sender(&second_error),
        CompletionSignatures::error::<Either<Infallible, StopErr>>()
    );

    let second_stopped =
        variant_sender_second::<job_rs::Just<i32>, _>(just_stopped::<i32, StopErr>());
    assert_eq!(
        completion_signatures_of_sender(&second_stopped),
        CompletionSignatures::stopped()
    );

    let source = InplaceStopSource::new();
    let env = Env::with::<GetStopToken>(source.token());
    let stop_sensitive =
        variant_sender_first::<_, job_rs::Just<i32>>(just(13).unless_stop_requested());
    assert_eq!(
        completion_signatures_of_sender_with_env(&stop_sensitive, &env),
        CompletionSignatures::new([
            CompletionSignature::value::<Either<i32, i32>>(),
            CompletionSignature::stopped(),
        ])
    );
}

#[test]
fn variant_sender_env_follows_active_alternative() {
    let first =
        variant_sender_first::<_, job_rs::Just<i32>>(just(()).write_env(Env::with::<RequestId>(7)));
    assert_eq!(get_env(&first).query::<RequestId>(), Some(7));

    let second = variant_sender_second::<job_rs::Just<()>, _>(
        just(42).write_env(Env::with::<RequestId>(11)),
    );
    assert_eq!(get_env(&second).query::<RequestId>(), Some(11));
}

#[test]
fn sender_can_be_collected_as_single_item_sequence() {
    assert_eq!(collect_sequence(just(42)), Ok(Some(vec![42])));
}

#[test]
fn sender_sequence_forwards_error_and_stopped_completion() {
    assert_eq!(
        collect_sequence(just_error_as::<i32, _>(StopErr(9))),
        Err(StopErr(9))
    );
    assert_eq!(collect_sequence(just_stopped::<i32, StopErr>()), Ok(None));
}

#[test]
fn sequence_ignore_all_values_accepts_plain_sender() {
    assert_eq!(sync_wait(ignore_sequence_values(just(42))), Ok(Some(())));
    assert_eq!(
        sync_wait(ignore_sequence_values(just_error_as::<i32, _>("boom"))),
        Err("boom")
    );
    assert_eq!(
        sync_wait(ignore_sequence_values(just_stopped::<i32, Infallible>())),
        Ok(None)
    );
}

#[test]
fn sequence_transform_each_accepts_plain_sender() {
    let seen = Arc::new(AtomicUsize::new(0));
    let sequence = transform_each(just(42usize), {
        let seen = seen.clone();
        move |value| {
            let seen = seen.clone();
            just_from(move || seen.fetch_add(value, Ordering::SeqCst))
        }
    });

    assert_eq!(sync_wait(ignore_sequence_values(sequence)), Ok(Some(())));
    assert_eq!(seen.load(Ordering::SeqCst), 42);
}

#[test]
fn sequence_merge_accepts_plain_senders() {
    let sequence = merge_sequences((just(84), just(-42)));

    assert_eq!(collect_sequence(sequence), Ok(Some(vec![84, -42])));
}

#[test]
fn any_sequence_type_erases_plain_sender_sequence() {
    let sequence: AnySequence<i32, Infallible> = AnySequence::new(just(42));

    assert_eq!(collect_sequence(sequence), Ok(Some(vec![42])));
}

#[test]
fn sequence_iterate_collects_items() {
    let items = collect_sequence(iterate([42, 43, 44]));
    assert_eq!(items, Ok(Some(vec![42, 43, 44])));
}

#[test]
fn sequence_iterate_observes_requested_stop_token() {
    let source = InplaceStopSource::new();
    source.request_stop();
    let called = Arc::new(AtomicUsize::new(0));
    let sequence = transform_each(iterate(0usize..4), {
        let called = called.clone();
        move |value| {
            let called = called.clone();
            just_from(move || {
                called.fetch_add(1, Ordering::SeqCst);
                value
            })
        }
    });

    assert_eq!(
        sync_wait_with_env(
            ignore_sequence_values(sequence),
            Env::with::<GetStopToken>(source.token())
        ),
        Ok(None)
    );
    assert_eq!(called.load(Ordering::SeqCst), 0);
}

#[test]
fn sequence_iterate_can_sum_items_with_transform_each() {
    let total = Arc::new(AtomicUsize::new(0));
    let sequence = transform_each(iterate(0usize..10), {
        let total = total.clone();
        move |value| {
            let total = total.clone();
            just_from(move || {
                total.fetch_add(value, Ordering::SeqCst);
            })
        }
    });

    assert_eq!(sync_wait(ignore_sequence_values(sequence)), Ok(Some(())));
    assert_eq!(total.load(Ordering::SeqCst), 45);
}

#[test]
fn sequence_transform_each_stops_between_items_when_token_requested() {
    let source = InplaceStopSource::new();
    let seen = Arc::new(AtomicUsize::new(0));
    let sequence = transform_each(iterate(0usize..5), {
        let source = source.clone();
        let seen = seen.clone();
        move |value| {
            let source = source.clone();
            let seen = seen.clone();
            just_from(move || {
                seen.fetch_add(1, Ordering::SeqCst);
                if value == 1 {
                    source.request_stop();
                }
                value
            })
        }
    });

    assert_eq!(
        sync_wait_with_env(
            ignore_sequence_values(sequence),
            Env::with::<GetStopToken>(source.token())
        ),
        Ok(None)
    );
    assert_eq!(seen.load(Ordering::SeqCst), 2);
}

#[test]
fn sequence_transform_each_applies_to_no_elements() {
    let counter = Arc::new(AtomicUsize::new(0));
    let sequence = transform_each(empty_sequence::<usize, Infallible>(), {
        let counter = counter.clone();
        move |value| {
            let counter = counter.clone();
            just_from(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                value
            })
        }
    });

    assert_eq!(collect_sequence(sequence), Ok(Some(Vec::<usize>::new())));
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}

#[test]
fn sequence_transform_each_collects_transformed_values() {
    let sequence = transform_each(iterate([1, 2, 3]), |value| just(value * value));

    assert_eq!(collect_sequence(sequence), Ok(Some(vec![1, 4, 9])));
}

#[test]
fn sequence_ignore_all_values_for_empty_sequence_completes_value() {
    let sequence = empty_sequence::<usize, Infallible>();

    assert_eq!(sync_wait(ignore_sequence_values(sequence)), Ok(Some(())));
}

#[test]
fn sequence_transform_each_forwards_item_error() {
    let sequence = transform_each(iterate([1, 2, 3]), |value| {
        just(value).map_error(StopErr::from).then_result(|value| {
            if value == 2 {
                Err(StopErr(2))
            } else {
                Ok(value)
            }
        })
    });

    assert_eq!(collect_sequence(sequence), Err(StopErr(2)));
}

#[test]
fn sequence_transform_each_forwards_item_stopped() {
    let sequence = transform_each(iterate([1, 2, 3]), |value| {
        if value == 2 {
            just_stopped::<usize, Infallible>().boxed()
        } else {
            just(value).boxed()
        }
    });

    assert_eq!(collect_sequence(sequence), Ok(None));
}

struct CompletionSequence<T, E> {
    completion: Completion<Vec<T>, E>,
}

impl<T, E> SequenceSender for CompletionSequence<T, E> {
    type Item = T;
    type Error = E;

    fn run_sequence_with_env(self, _env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        self.completion
    }
}

fn stoperr_sequence(items: Vec<usize>) -> impl SequenceSender<Item = usize, Error = StopErr> {
    transform_each(iterate(items), |value| just(value).map_error(StopErr::from))
}

struct ConcurrentProbeSequence {
    value: usize,
    started: Arc<AtomicUsize>,
    release_at: usize,
}

impl SequenceSender for ConcurrentProbeSequence {
    type Item = usize;
    type Error = StopErr;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        self.started.fetch_add(1, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(1);
        while self.started.load(Ordering::SeqCst) < self.release_at && Instant::now() < deadline {
            thread::yield_now();
        }

        if self.started.load(Ordering::SeqCst) < self.release_at {
            Completion::Error(StopErr(-(self.value as i32)))
        } else {
            Completion::Value(vec![self.value])
        }
    }
}

struct StopAwareDelaySequence {
    value: usize,
    delay: Duration,
    error: Option<StopErr>,
    stop_seen: Arc<AtomicBool>,
}

impl SequenceSender for StopAwareDelaySequence {
    type Item = usize;
    type Error = StopErr;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let deadline = Instant::now() + self.delay;
        while Instant::now() < deadline {
            if env
                .query::<GetStopToken>()
                .unwrap_or_default()
                .stop_requested()
            {
                self.stop_seen.store(true, Ordering::SeqCst);
                return Completion::Stopped;
            }
            thread::sleep(Duration::from_millis(1));
        }

        if let Some(error) = self.error {
            Completion::Error(error)
        } else {
            Completion::Value(vec![self.value])
        }
    }
}

#[test]
fn sequence_merge_empty_sequences_completes_empty() {
    let sequence = merge_sequences((
        empty_sequence::<usize, Infallible>(),
        empty_sequence::<usize, Infallible>(),
    ));

    assert_eq!(collect_sequence(sequence), Ok(Some(Vec::<usize>::new())));
    assert_eq!(
        sync_wait(ignore_sequence_values(merge_empty_sequence::<
            usize,
            Infallible,
        >())),
        Ok(Some(()))
    );
}

#[test]
fn sequence_merge_tuple_concatenates_items_in_order() {
    let sequence = merge_sequences((
        iterate(0usize..3),
        iterate([3usize, 4]),
        iterate(vec![5usize, 6, 7]),
    ));

    assert_eq!(collect_sequence(sequence), Ok(Some((0usize..8).collect())));
}

#[test]
fn sequence_merge_tuple_can_drive_followup_work() {
    let total = Arc::new(AtomicUsize::new(0));
    let count = Arc::new(AtomicUsize::new(0));
    let sequence = transform_each(
        merge_sequences((iterate(0usize..3), iterate(3usize..6), iterate(6usize..9))),
        {
            let total = total.clone();
            let count = count.clone();
            move |value| {
                let total = total.clone();
                let count = count.clone();
                just_from(move || {
                    total.fetch_add(value, Ordering::SeqCst);
                    count.fetch_add(1, Ordering::SeqCst);
                })
            }
        },
    );

    assert_eq!(sync_wait(ignore_sequence_values(sequence)), Ok(Some(())));
    assert_eq!(total.load(Ordering::SeqCst), 36);
    assert_eq!(count.load(Ordering::SeqCst), 9);
}

#[test]
fn sequence_merge_vec_concatenates_homogeneous_sequences() {
    let sequence = merge_sequence_vec(vec![
        iterate(vec![1, 2]),
        iterate(vec![3, 4]),
        iterate(vec![]),
    ]);

    assert_eq!(collect_sequence(sequence), Ok(Some(vec![1, 2, 3, 4])));
}

#[test]
fn sequence_merge_each_flattens_sequence_items() {
    let sequence = merge_each(iterate(vec![iterate(vec![1, 2]), iterate(vec![3, 4])]));

    assert_eq!(collect_sequence(sequence), Ok(Some(vec![1, 2, 3, 4])));
}

#[test]
fn sequence_flat_map_sequence_flattens_sequences_returned_by_function() {
    let sequence = flat_map_sequence(iterate(1usize..=3), |value| iterate(0usize..value));

    assert_eq!(collect_sequence(sequence), Ok(Some(vec![0, 0, 1, 0, 1, 2])));
}

#[test]
fn sequence_flat_map_sequence_forwards_inner_error_and_stopped() {
    let error_sequence = flat_map_sequence(iterate(vec![1usize, 2, 3]), |value| {
        if value == 2 {
            AnySequence::new(just_error_as::<usize, _>(StopErr(7)))
        } else {
            AnySequence::new(stoperr_sequence(vec![value]))
        }
    });
    assert_eq!(collect_sequence(error_sequence), Err(StopErr(7)));

    let stopped_sequence = flat_map_sequence(iterate(vec![1usize, 2, 3]), |value| {
        if value == 2 {
            AnySequence::new(just_stopped::<usize, StopErr>())
        } else {
            AnySequence::new(stoperr_sequence(vec![value]))
        }
    });
    assert_eq!(collect_sequence(stopped_sequence), Ok(None));
}

#[test]
fn sequence_merge_each_flattens_items_from_multiple_contexts() {
    let ctx1 = SingleThreadContext::new();
    let ctx2 = SingleThreadContext::new();
    let expected1 = sync_wait(on(ctx1.scheduler(), just_from(|| thread::current().id())))
        .expect("ctx1 schedule failed")
        .expect("ctx1 schedule stopped");
    let expected2 = sync_wait(on(ctx2.scheduler(), just_from(|| thread::current().id())))
        .expect("ctx2 schedule failed")
        .expect("ctx2 schedule stopped");

    let seq1: AnySequence<(usize, thread::ThreadId), Infallible> =
        AnySequence::new(transform_each(iterate(100usize..120), {
            let scheduler = ctx1.scheduler();
            move |value| {
                on(
                    scheduler.clone(),
                    just_from(move || (value, thread::current().id())),
                )
            }
        }));
    let empty: AnySequence<(usize, thread::ThreadId), Infallible> =
        AnySequence::new(empty_sequence());
    let seq2: AnySequence<(usize, thread::ThreadId), Infallible> =
        AnySequence::new(transform_each(iterate(200usize..220), {
            let scheduler = ctx2.scheduler();
            move |value| {
                on(
                    scheduler.clone(),
                    just_from(move || (value, thread::current().id())),
                )
            }
        }));
    let items = collect_sequence(merge_each(iterate(vec![seq1, empty, seq2])))
        .expect("merge_each failed")
        .expect("merge_each stopped");

    assert_eq!(items.len(), 40);
    let values = items
        .iter()
        .map(|(value, _)| *value)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        values,
        (100usize..120)
            .chain(200usize..220)
            .collect::<BTreeSet<_>>()
    );
    let thread_ids = items
        .iter()
        .map(|(_, thread_id)| *thread_id)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        thread_ids,
        [expected1, expected2]
            .into_iter()
            .collect::<std::collections::HashSet<_>>()
    );
}

#[test]
fn sequence_flat_map_sequence_concurrent_runs_mapped_sequences_together() {
    let started = Arc::new(AtomicUsize::new(0));
    let sequence = flat_map_sequence_concurrent(iterate(vec![1usize, 2]), {
        let started = started.clone();
        move |value| ConcurrentProbeSequence {
            value,
            started: started.clone(),
            release_at: 2,
        }
    });

    let items = collect_sequence(sequence)
        .expect("concurrent flat-map sequence failed")
        .expect("concurrent flat-map sequence stopped");

    assert_eq!(started.load(Ordering::SeqCst), 2);
    assert_eq!(
        items.into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([1, 2])
    );
}

#[test]
fn sequence_flat_map_sequence_concurrent_requests_stop_after_inner_error() {
    let slow_stop_seen = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let sequence = flat_map_sequence_concurrent(iterate(vec![0usize, 1]), {
        let slow_stop_seen = slow_stop_seen.clone();
        move |value| {
            AnySequence::new(StopAwareDelaySequence {
                value,
                delay: if value == 0 {
                    Duration::from_millis(20)
                } else {
                    Duration::from_millis(500)
                },
                error: (value == 0).then_some(StopErr(7)),
                stop_seen: if value == 0 {
                    Arc::new(AtomicBool::new(false))
                } else {
                    slow_stop_seen.clone()
                },
            })
        }
    });

    assert_eq!(collect_sequence(sequence), Err(StopErr(7)));
    assert!(slow_stop_seen.load(Ordering::SeqCst));
    assert!(started.elapsed() < Duration::from_millis(250));
}

#[test]
fn sequence_merge_each_concurrent_runs_inner_sequences_together() {
    let started = Arc::new(AtomicUsize::new(0));
    let sequence = merge_each_concurrent(iterate(vec![
        ConcurrentProbeSequence {
            value: 1,
            started: started.clone(),
            release_at: 2,
        },
        ConcurrentProbeSequence {
            value: 2,
            started: started.clone(),
            release_at: 2,
        },
    ]));

    let items = collect_sequence(sequence)
        .expect("concurrent merge_each failed")
        .expect("concurrent merge_each stopped");

    assert_eq!(started.load(Ordering::SeqCst), 2);
    assert_eq!(
        items.into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([1, 2])
    );
}

#[test]
fn sequence_merge_each_concurrent_requests_stop_after_inner_error() {
    let slow_stop_seen = Arc::new(AtomicBool::new(false));
    let err_stop_seen = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let sequence = merge_each_concurrent(iterate(vec![
        StopAwareDelaySequence {
            value: 0,
            delay: Duration::from_millis(20),
            error: Some(StopErr(7)),
            stop_seen: err_stop_seen,
        },
        StopAwareDelaySequence {
            value: 99,
            delay: Duration::from_millis(500),
            error: None,
            stop_seen: slow_stop_seen.clone(),
        },
    ]));

    assert_eq!(collect_sequence(sequence), Err(StopErr(7)));
    assert!(slow_stop_seen.load(Ordering::SeqCst));
    assert!(started.elapsed() < Duration::from_millis(250));
}

#[test]
fn sequence_merge_each_concurrent_requests_stop_after_inner_stopped() {
    let slow_stop_seen = Arc::new(AtomicBool::new(false));
    let stopped: AnySequence<usize, StopErr> = AnySequence::new(just_stopped::<usize, StopErr>());
    let slow: AnySequence<usize, StopErr> = AnySequence::new(StopAwareDelaySequence {
        value: 99,
        delay: Duration::from_millis(500),
        error: None,
        stop_seen: slow_stop_seen.clone(),
    });
    let started = Instant::now();

    assert_eq!(
        collect_sequence(merge_each_concurrent(iterate(vec![stopped, slow]))),
        Ok(None)
    );
    assert!(slow_stop_seen.load(Ordering::SeqCst));
    assert!(started.elapsed() < Duration::from_millis(250));
}

#[test]
fn sequence_merge_each_concurrent_propagates_external_stop_token() {
    let source = InplaceStopSource::new();
    let first_stop_seen = Arc::new(AtomicBool::new(false));
    let second_stop_seen = Arc::new(AtomicBool::new(false));
    let sequence = merge_each_concurrent(iterate(vec![
        AnySequence::new(StopAwareDelaySequence {
            value: 1,
            delay: Duration::from_millis(500),
            error: None,
            stop_seen: first_stop_seen.clone(),
        }),
        AnySequence::new(StopAwareDelaySequence {
            value: 2,
            delay: Duration::from_millis(500),
            error: None,
            stop_seen: second_stop_seen.clone(),
        }),
    ]));
    let stopper = thread::spawn({
        let source = source.clone();
        move || {
            thread::sleep(Duration::from_millis(20));
            source.request_stop();
        }
    });
    let started = Instant::now();

    assert_eq!(
        sequence
            .run_sequence_with_env(Env::with::<GetStopToken>(source.token()))
            .into_result(),
        Ok(None)
    );
    stopper.join().expect("stopper thread panicked");
    assert!(first_stop_seen.load(Ordering::SeqCst));
    assert!(second_stop_seen.load(Ordering::SeqCst));
    assert!(started.elapsed() < Duration::from_millis(250));
}

#[test]
fn sequence_merge_each_forwards_error_and_stopped_inner_sequences() {
    let called = Arc::new(AtomicBool::new(false));
    let ok: AnySequence<usize, StopErr> = AnySequence::new(stoperr_sequence(vec![1usize, 2]));
    let error: AnySequence<usize, StopErr> =
        AnySequence::new(just_error_as::<usize, _>(StopErr(7)));
    let later: AnySequence<usize, StopErr> = AnySequence::new(
        just_from({
            let called = called.clone();
            move || {
                called.store(true, Ordering::SeqCst);
                99usize
            }
        })
        .map_error(StopErr::from),
    );

    assert_eq!(
        collect_sequence(merge_each(iterate(vec![ok, error, later]))),
        Err(StopErr(7))
    );
    assert!(!called.load(Ordering::SeqCst));

    let ok: AnySequence<usize, StopErr> = AnySequence::new(stoperr_sequence(vec![1usize, 2]));
    let stopped: AnySequence<usize, StopErr> = AnySequence::new(just_stopped::<usize, StopErr>());

    assert_eq!(
        collect_sequence(merge_each(iterate(vec![ok, stopped]))),
        Ok(None)
    );
}

#[test]
fn sequence_merge_forwards_error_completion() {
    let sequence = merge_sequences((
        stoperr_sequence(vec![1]),
        CompletionSequence {
            completion: Completion::Error(StopErr(7)),
        },
    ));

    assert_eq!(collect_sequence(sequence), Err(StopErr(7)));
}

#[test]
fn sequence_merge_forwards_stopped_completion() {
    let sequence = merge_sequences((
        stoperr_sequence(vec![1]),
        CompletionSequence {
            completion: Completion::<Vec<usize>, StopErr>::Stopped,
        },
    ));

    assert_eq!(collect_sequence(sequence), Ok(None));
}

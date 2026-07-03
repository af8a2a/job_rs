use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::ptr::NonNull;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle};

pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanicError {
    message: String,
}

impl PanicError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    fn from_panic(payload: Box<dyn Any + Send + 'static>) -> Self {
        let payload = match payload.downcast::<&'static str>() {
            Ok(message) => return Self::new(*message),
            Err(payload) => payload,
        };
        match payload.downcast::<String>() {
            Ok(message) => Self::new(*message),
            Err(_) => Self::new("non-string panic payload"),
        }
    }
}

impl std::fmt::Display for PanicError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "panic while polling future: {}", self.message)
    }
}

impl std::error::Error for PanicError {}

thread_local! {
    static NVEXEC_GPU_CONTEXT: RefCell<bool> = const { RefCell::new(false) };
}

pub fn nvexec_is_on_gpu() -> bool {
    NVEXEC_GPU_CONTEXT.with(|flag| *flag.borrow())
}

fn with_nvexec_gpu_context<F, T>(f: F) -> T
where
    F: FnOnce() -> T,
{
    NVEXEC_GPU_CONTEXT.with(|flag| {
        let previous = flag.replace(true);
        let result = f();
        flag.replace(previous);
        result
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TypeList<T>(PhantomData<fn() -> T>);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetValueSignature<T>(PhantomData<fn() -> T>);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetErrorSignature<E>(PhantomData<fn() -> E>);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetStoppedSignature;

pub trait MetaTypeFn<T> {
    type Output;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetaIdentity;

impl<T> MetaTypeFn<T> for MetaIdentity {
    type Output = T;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetaAsOption;

impl<T> MetaTypeFn<T> for MetaAsOption {
    type Output = Option<T>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetaSetValueSignature;

impl<T> MetaTypeFn<T> for MetaSetValueSignature {
    type Output = SetValueSignature<T>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetaSetErrorSignature;

impl<T> MetaTypeFn<T> for MetaSetErrorSignature {
    type Output = SetErrorSignature<T>;
}

pub trait MetaContinuation<T> {
    type Output;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetaList;

impl<T> MetaContinuation<T> for MetaList {
    type Output = TypeList<T>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetaUnwrapSingle;

impl<T> MetaContinuation<(T,)> for MetaUnwrapSingle {
    type Output = T;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetaTuple;

impl<T> MetaContinuation<T> for MetaTuple {
    type Output = T;
}

pub trait MetaTransform<F, C = MetaList> {
    type Output;
}

impl<F, C> MetaTransform<F, C> for ()
where
    C: MetaContinuation<()>,
{
    type Output = C::Output;
}

impl<A, F, C> MetaTransform<F, C> for (A,)
where
    F: MetaTypeFn<A>,
    C: MetaContinuation<(<F as MetaTypeFn<A>>::Output,)>,
{
    type Output = C::Output;
}

impl<A, B, F, C> MetaTransform<F, C> for (A, B)
where
    F: MetaTypeFn<A> + MetaTypeFn<B>,
    C: MetaContinuation<(<F as MetaTypeFn<A>>::Output, <F as MetaTypeFn<B>>::Output)>,
{
    type Output = C::Output;
}

impl<A, B, C0, F, C> MetaTransform<F, C> for (A, B, C0)
where
    F: MetaTypeFn<A> + MetaTypeFn<B> + MetaTypeFn<C0>,
    C: MetaContinuation<(
        <F as MetaTypeFn<A>>::Output,
        <F as MetaTypeFn<B>>::Output,
        <F as MetaTypeFn<C0>>::Output,
    )>,
{
    type Output = C::Output;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionDisposition {
    Value,
    Error,
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompletionSignature {
    disposition: CompletionDisposition,
    payload_type: TypeId,
    payload_name: &'static str,
}

impl CompletionSignature {
    pub fn value<T>() -> Self
    where
        T: 'static,
    {
        Self {
            disposition: CompletionDisposition::Value,
            payload_type: TypeId::of::<T>(),
            payload_name: std::any::type_name::<T>(),
        }
    }

    pub fn error<E>() -> Self
    where
        E: 'static,
    {
        Self {
            disposition: CompletionDisposition::Error,
            payload_type: TypeId::of::<E>(),
            payload_name: std::any::type_name::<E>(),
        }
    }

    pub fn stopped() -> Self {
        Self {
            disposition: CompletionDisposition::Stopped,
            payload_type: TypeId::of::<()>(),
            payload_name: std::any::type_name::<()>(),
        }
    }

    pub fn disposition(&self) -> CompletionDisposition {
        self.disposition
    }

    pub fn payload_type(&self) -> TypeId {
        self.payload_type
    }

    pub fn payload_name(&self) -> &'static str {
        self.payload_name
    }
}

#[derive(Debug, Clone, Default)]
pub struct CompletionSignatures {
    signatures: Vec<CompletionSignature>,
}

impl CompletionSignatures {
    pub fn new<I>(signatures: I) -> Self
    where
        I: IntoIterator<Item = CompletionSignature>,
    {
        let mut output = Vec::new();
        for signature in signatures {
            if !output.contains(&signature) {
                output.push(signature);
            }
        }
        Self { signatures: output }
    }

    pub fn empty() -> Self {
        Self::default()
    }

    pub fn value<T>() -> Self
    where
        T: 'static,
    {
        Self::new([CompletionSignature::value::<T>()])
    }

    pub fn error<E>() -> Self
    where
        E: 'static,
    {
        Self::new([CompletionSignature::error::<E>()])
    }

    pub fn stopped() -> Self {
        Self::new([CompletionSignature::stopped()])
    }

    pub fn for_sender<S>() -> Self
    where
        S: Sender,
        S::Output: 'static,
        S::Error: 'static,
    {
        let mut signatures = vec![
            CompletionSignature::value::<S::Output>(),
            CompletionSignature::stopped(),
        ];
        if TypeId::of::<S::Error>() != TypeId::of::<Infallible>() {
            signatures.push(CompletionSignature::error::<S::Error>());
        }
        Self::new(signatures)
    }

    pub fn size(&self) -> usize {
        self.signatures.len()
    }

    pub fn is_empty(&self) -> bool {
        self.signatures.is_empty()
    }

    pub fn signatures(&self) -> &[CompletionSignature] {
        &self.signatures
    }

    pub fn contains(&self, signature: CompletionSignature) -> bool {
        self.signatures.contains(&signature)
    }

    pub fn contains_value<T>(&self) -> bool
    where
        T: 'static,
    {
        self.contains(CompletionSignature::value::<T>())
    }

    pub fn contains_error<E>(&self) -> bool
    where
        E: 'static,
    {
        self.contains(CompletionSignature::error::<E>())
    }

    pub fn contains_stopped(&self) -> bool {
        self.contains(CompletionSignature::stopped())
    }

    pub fn count(&self, disposition: CompletionDisposition) -> usize {
        self.signatures
            .iter()
            .filter(|signature| signature.disposition == disposition)
            .count()
    }

    pub fn payload_types(&self, disposition: CompletionDisposition) -> Vec<TypeId> {
        self.signatures
            .iter()
            .filter(|signature| signature.disposition == disposition)
            .map(|signature| signature.payload_type)
            .collect()
    }

    pub fn payload_names(&self, disposition: CompletionDisposition) -> Vec<&'static str> {
        self.signatures
            .iter()
            .filter(|signature| signature.disposition == disposition)
            .map(|signature| signature.payload_name)
            .collect()
    }

    pub fn value_types(&self) -> Vec<TypeId> {
        self.payload_types(CompletionDisposition::Value)
    }

    pub fn error_types(&self) -> Vec<TypeId> {
        self.payload_types(CompletionDisposition::Error)
    }

    pub fn sends_stopped(&self) -> bool {
        self.count(CompletionDisposition::Stopped) != 0
    }

    pub fn select(&self, disposition: CompletionDisposition) -> Self {
        self.filter(|signature| signature.disposition == disposition)
    }

    pub fn filter<F>(&self, mut predicate: F) -> Self
    where
        F: FnMut(CompletionSignature) -> bool,
    {
        Self::new(
            self.signatures
                .iter()
                .copied()
                .filter(|signature| predicate(*signature)),
        )
    }

    pub fn union(&self, other: &Self) -> Self {
        Self::new(
            self.signatures
                .iter()
                .chain(other.signatures.iter())
                .copied(),
        )
    }

    pub fn transform_values_to<T>(&self) -> Self
    where
        T: 'static,
    {
        let values = (self.count(CompletionDisposition::Value) != 0)
            .then_some(CompletionSignature::value::<T>());
        Self::new(
            self.signatures
                .iter()
                .copied()
                .filter(|signature| signature.disposition != CompletionDisposition::Value)
                .chain(values),
        )
    }

    pub fn transform_errors_to<E>(&self) -> Self
    where
        E: 'static,
    {
        let errors = (self.count(CompletionDisposition::Error) != 0)
            .then_some(CompletionSignature::error::<E>());
        Self::new(
            self.signatures
                .iter()
                .copied()
                .filter(|signature| signature.disposition != CompletionDisposition::Error)
                .chain(errors),
        )
    }

    pub fn apply<R>(&self, f: impl FnOnce(&[CompletionSignature]) -> R) -> R {
        f(&self.signatures)
    }
}

impl<I> From<I> for CompletionSignatures
where
    I: IntoIterator<Item = CompletionSignature>,
{
    fn from(signatures: I) -> Self {
        Self::new(signatures)
    }
}

impl PartialEq for CompletionSignatures {
    fn eq(&self, other: &Self) -> bool {
        self.size() == other.size()
            && self
                .signatures
                .iter()
                .all(|signature| other.contains(*signature))
    }
}

impl Eq for CompletionSignatures {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Completion<T, E> {
    Value(T),
    Error(E),
    Stopped,
}

impl<T, E> Completion<T, E> {
    pub fn into_result(self) -> Result<Option<T>, E> {
        match self {
            Self::Value(value) => Ok(Some(value)),
            Self::Error(error) => Err(error),
            Self::Stopped => Ok(None),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvError {
    query: &'static str,
}

impl EnvError {
    pub fn missing<Q: Query>() -> Self {
        Self {
            query: std::any::type_name::<Q>(),
        }
    }

    pub fn query(&self) -> &'static str {
        self.query
    }
}

impl std::fmt::Display for EnvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "missing environment query {}", self.query)
    }
}

impl std::error::Error for EnvError {}

impl From<Infallible> for EnvError {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

#[derive(Clone)]
struct EnvValue {
    value: Arc<dyn Any + Send + Sync>,
    forwarding: bool,
}

#[derive(Clone, Default)]
pub struct Env {
    values: Arc<HashMap<TypeId, EnvValue>>,
}

impl std::fmt::Debug for Env {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Env")
            .field("len", &self.values.len())
            .finish()
    }
}

impl Env {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with<Q>(value: Q::Value) -> Self
    where
        Q: Query,
    {
        Self::new().insert::<Q>(value)
    }

    pub fn insert<Q>(self, value: Q::Value) -> Self
    where
        Q: Query,
    {
        let mut values = (*self.values).clone();
        values.insert(
            TypeId::of::<Q>(),
            EnvValue {
                value: Arc::new(value),
                forwarding: Q::FORWARDING,
            },
        );
        Self {
            values: Arc::new(values),
        }
    }

    pub fn merge(self, overlay: Env) -> Self {
        if overlay.values.is_empty() {
            return self;
        }

        let mut values = (*self.values).clone();
        for (key, value) in overlay.values.iter() {
            values.insert(*key, value.clone());
        }
        Self {
            values: Arc::new(values),
        }
    }

    pub fn compose<I>(envs: I) -> Self
    where
        I: IntoIterator<Item = Env>,
    {
        envs.into_iter().fold(Self::new(), Self::merge)
    }

    pub fn without<Q>(self) -> Self
    where
        Q: Query,
    {
        if !self.values.contains_key(&TypeId::of::<Q>()) {
            return self;
        }

        let mut values = (*self.values).clone();
        values.remove(&TypeId::of::<Q>());
        Self {
            values: Arc::new(values),
        }
    }

    pub fn forwarding_only(&self) -> Self {
        let values = self
            .values
            .iter()
            .filter_map(|(key, value)| value.forwarding.then_some((*key, value.clone())))
            .collect();
        Self {
            values: Arc::new(values),
        }
    }

    pub fn get<Q>(&self) -> Option<Q::Value>
    where
        Q: Query,
    {
        self.values
            .get(&TypeId::of::<Q>())
            .and_then(|value| value.value.downcast_ref::<Q::Value>())
            .cloned()
    }

    pub fn query<Q>(&self) -> Option<Q::Value>
    where
        Q: Query,
    {
        Q::query(self)
    }

    pub fn require<Q>(&self) -> Result<Q::Value, EnvError>
    where
        Q: Query,
    {
        self.query::<Q>().ok_or_else(EnvError::missing::<Q>)
    }
}

pub fn make_env(base: Env, overlay: Env) -> Env {
    base.merge(overlay)
}

pub fn compose_envs<I>(envs: I) -> Env
where
    I: IntoIterator<Item = Env>,
{
    Env::compose(envs)
}

pub fn without<Q>(env: Env) -> Env
where
    Q: Query,
{
    env.without::<Q>()
}

pub fn forwarding_env(env: Env) -> Env {
    env.forwarding_only()
}

pub trait Query: 'static + Sized {
    type Value: Clone + Send + Sync + 'static;
    const FORWARDING: bool = true;

    fn query(env: &Env) -> Option<Self::Value> {
        env.get::<Self>()
    }
}

pub fn forwarding_query<Q>() -> bool
where
    Q: Query,
{
    Q::FORWARDING
}

pub trait CompletionExecutionContext: Send + Sync + 'static {
    fn enter(&self) -> Box<dyn CompletionExecutionContextGuard>;
}

pub trait CompletionExecutionContextGuard {}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetCompletionExecutionContext;

impl Query for GetCompletionExecutionContext {
    type Value = Arc<dyn CompletionExecutionContext>;
}

fn run_in_completion_context<F, T>(context: Option<Arc<dyn CompletionExecutionContext>>, f: F) -> T
where
    F: FnOnce() -> T,
{
    let _guard = context.map(|context| context.enter());
    f()
}

#[derive(Debug)]
struct NvexecGpuCompletionContext;

struct NvexecGpuContextGuard {
    previous: bool,
}

impl CompletionExecutionContext for NvexecGpuCompletionContext {
    fn enter(&self) -> Box<dyn CompletionExecutionContextGuard> {
        let previous = NVEXEC_GPU_CONTEXT.with(|flag| flag.replace(true));
        Box::new(NvexecGpuContextGuard { previous })
    }
}

impl CompletionExecutionContextGuard for NvexecGpuContextGuard {}

impl Drop for NvexecGpuContextGuard {
    fn drop(&mut self) {
        NVEXEC_GPU_CONTEXT.with(|flag| {
            flag.replace(self.previous);
        });
    }
}

pub trait StoppableToken: Clone + Send + Sync + 'static {
    const STOP_POSSIBLE: bool;

    type Callback<F>: Send + 'static
    where
        F: Fn() + Send + Sync + 'static;

    fn stop_possible(&self) -> bool;

    fn stop_requested(&self) -> bool;

    fn register_callback<F>(&self, callback: F) -> Self::Callback<F>
    where
        F: Fn() + Send + Sync + 'static;
}

pub trait UnstoppableToken: StoppableToken {}

pub type StopCallbackFor<T, F> = <T as StoppableToken>::Callback<F>;

pub fn stoppable_token<T>() -> bool
where
    T: StoppableToken,
{
    true
}

pub fn unstoppable_token<T>() -> bool
where
    T: StoppableToken,
{
    !T::STOP_POSSIBLE
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NeverStopToken;

impl NeverStopToken {
    pub fn stop_possible(&self) -> bool {
        false
    }

    pub fn stop_requested(&self) -> bool {
        false
    }

    pub fn register_callback<F>(&self, callback: F) -> NeverStopCallback<F>
    where
        F: Fn() + Send + Sync + 'static,
    {
        let _ = callback;
        NeverStopCallback {
            _marker: PhantomData,
        }
    }
}

impl From<NeverStopToken> for StopToken {
    fn from(_: NeverStopToken) -> Self {
        Self::Never
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NeverStopCallback<F>
where
    F: Fn() + Send + Sync + 'static,
{
    _marker: PhantomData<fn() -> F>,
}

impl StoppableToken for NeverStopToken {
    const STOP_POSSIBLE: bool = false;

    type Callback<F>
        = NeverStopCallback<F>
    where
        F: Fn() + Send + Sync + 'static;

    fn stop_possible(&self) -> bool {
        self.stop_possible()
    }

    fn stop_requested(&self) -> bool {
        self.stop_requested()
    }

    fn register_callback<F>(&self, callback: F) -> Self::Callback<F>
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.register_callback(callback)
    }
}

impl UnstoppableToken for NeverStopToken {}

pub struct InplaceStopState {
    requested: AtomicBool,
    next_callback_id: AtomicUsize,
    callbacks: Mutex<HashMap<usize, Arc<dyn Fn() + Send + Sync + 'static>>>,
}

impl Default for InplaceStopState {
    fn default() -> Self {
        Self {
            requested: AtomicBool::new(false),
            next_callback_id: AtomicUsize::new(1),
            callbacks: Mutex::new(HashMap::new()),
        }
    }
}

impl std::fmt::Debug for InplaceStopState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InplaceStopState")
            .field("requested", &self.requested.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub enum StopToken {
    Never,
    Inplace(Arc<InplaceStopState>),
    Joined(Arc<[StopToken]>),
}

impl Default for StopToken {
    fn default() -> Self {
        Self::Never
    }
}

impl StopToken {
    pub fn stop_possible(&self) -> bool {
        match self {
            Self::Never => false,
            Self::Inplace(_) => true,
            Self::Joined(tokens) => tokens.iter().any(Self::stop_possible),
        }
    }

    pub fn stop_requested(&self) -> bool {
        match self {
            Self::Never => false,
            Self::Inplace(state) => state.requested.load(Ordering::SeqCst),
            Self::Joined(tokens) => tokens.iter().any(Self::stop_requested),
        }
    }

    pub fn join(self, other: StopToken) -> StopToken {
        match (self, other) {
            (StopToken::Never, token) | (token, StopToken::Never) => token,
            (left, right) => StopToken::Joined(Arc::from([left, right])),
        }
    }

    pub fn register_callback<F>(&self, callback: F) -> StopCallback
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.register_callback_arc(Arc::new(callback))
    }

    fn register_callback_arc(
        &self,
        callback: Arc<dyn Fn() + Send + Sync + 'static>,
    ) -> StopCallback {
        match self {
            Self::Never => StopCallback::default(),
            Self::Inplace(state) => register_inplace_stop_callback(state, callback),
            Self::Joined(tokens) => {
                let fired = Arc::new(AtomicBool::new(false));
                let registrations = tokens
                    .iter()
                    .flat_map(|token| {
                        let callback = callback.clone();
                        let fired = fired.clone();
                        token
                            .register_callback_arc(Arc::new(move || {
                                if !fired.swap(true, Ordering::SeqCst) {
                                    callback();
                                }
                            }))
                            .into_registrations()
                    })
                    .collect();
                StopCallback { registrations }
            }
        }
    }
}

impl StoppableToken for StopToken {
    const STOP_POSSIBLE: bool = true;

    type Callback<F>
        = StopCallback
    where
        F: Fn() + Send + Sync + 'static;

    fn stop_possible(&self) -> bool {
        self.stop_possible()
    }

    fn stop_requested(&self) -> bool {
        self.stop_requested()
    }

    fn register_callback<F>(&self, callback: F) -> Self::Callback<F>
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.register_callback(callback)
    }
}

#[derive(Debug, Clone, Default)]
pub struct InplaceStopSource {
    state: Arc<InplaceStopState>,
}

impl InplaceStopSource {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn token(&self) -> StopToken {
        StopToken::Inplace(self.state.clone())
    }

    pub fn stop_possible(&self) -> bool {
        true
    }

    pub fn stop_requested(&self) -> bool {
        self.state.requested.load(Ordering::SeqCst)
    }

    pub fn request_stop(&self) -> bool {
        if self.state.requested.swap(true, Ordering::SeqCst) {
            return false;
        }

        let callbacks = {
            let mut callbacks = self
                .state
                .callbacks
                .lock()
                .expect("stop callbacks poisoned");
            callbacks
                .drain()
                .map(|(_, callback)| callback)
                .collect::<Vec<_>>()
        };
        for callback in callbacks {
            callback();
        }
        true
    }
}

struct StopRegistration {
    state: Arc<InplaceStopState>,
    id: usize,
}

#[derive(Default)]
pub struct StopCallback {
    registrations: Vec<StopRegistration>,
}

impl StopCallback {
    fn into_registrations(mut self) -> impl Iterator<Item = StopRegistration> {
        std::mem::take(&mut self.registrations).into_iter()
    }
}

impl Drop for StopCallback {
    fn drop(&mut self) {
        for registration in self.registrations.drain(..) {
            registration
                .state
                .callbacks
                .lock()
                .expect("stop callbacks poisoned")
                .remove(&registration.id);
        }
    }
}

fn register_inplace_stop_callback(
    state: &Arc<InplaceStopState>,
    callback: Arc<dyn Fn() + Send + Sync + 'static>,
) -> StopCallback {
    if state.requested.load(Ordering::SeqCst) {
        callback();
        return StopCallback::default();
    }

    let id = state.next_callback_id.fetch_add(1, Ordering::Relaxed);
    {
        let mut callbacks = state.callbacks.lock().expect("stop callbacks poisoned");
        callbacks.insert(id, callback.clone());
    }

    if state.requested.load(Ordering::SeqCst) {
        let callback = state
            .callbacks
            .lock()
            .expect("stop callbacks poisoned")
            .remove(&id);
        if let Some(callback) = callback {
            callback();
        }
        StopCallback::default()
    } else {
        StopCallback {
            registrations: vec![StopRegistration {
                state: state.clone(),
                id,
            }],
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Allocator;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryResourceAdaptorKind {
    MemoryResource,
    SimpleAllocator,
    CustomAllocator(&'static str),
}

#[derive(Debug)]
struct MemoryResourceState {
    kind: MemoryResourceAdaptorKind,
    outstanding_bytes: AtomicUsize,
    outstanding_allocations: AtomicUsize,
}

impl MemoryResourceState {
    fn new(kind: MemoryResourceAdaptorKind) -> Self {
        Self {
            kind,
            outstanding_bytes: AtomicUsize::new(0),
            outstanding_allocations: AtomicUsize::new(0),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MemoryResourceAdaptor {
    state: Arc<MemoryResourceState>,
}

impl MemoryResourceAdaptor {
    pub fn new() -> Self {
        Self::from_memory_resource()
    }

    pub fn from_allocator(_allocator: Allocator) -> Self {
        Self::with_kind(MemoryResourceAdaptorKind::SimpleAllocator)
    }

    pub fn from_custom_allocator(name: &'static str) -> Self {
        Self::with_kind(MemoryResourceAdaptorKind::CustomAllocator(name))
    }

    pub fn from_memory_resource() -> Self {
        Self::with_kind(MemoryResourceAdaptorKind::MemoryResource)
    }

    fn with_kind(kind: MemoryResourceAdaptorKind) -> Self {
        Self {
            state: Arc::new(MemoryResourceState::new(kind)),
        }
    }

    pub fn kind(&self) -> MemoryResourceAdaptorKind {
        self.state.kind
    }

    pub fn allocate(&self, bytes: usize, align: usize) -> MemoryBlock {
        let requested_size = bytes;
        let layout = Layout::from_size_align(bytes.max(1), align)
            .expect("memory resource allocation layout must be valid");
        let ptr = unsafe { alloc(layout) };
        let ptr = NonNull::new(ptr).unwrap_or_else(|| handle_alloc_error(layout));
        self.state
            .outstanding_bytes
            .fetch_add(requested_size, Ordering::SeqCst);
        self.state
            .outstanding_allocations
            .fetch_add(1, Ordering::SeqCst);
        MemoryBlock {
            ptr,
            layout,
            requested_size,
            state: self.state.clone(),
        }
    }

    pub fn outstanding_bytes(&self) -> usize {
        self.state.outstanding_bytes.load(Ordering::SeqCst)
    }

    pub fn outstanding_allocations(&self) -> usize {
        self.state.outstanding_allocations.load(Ordering::SeqCst)
    }
}

impl Default for MemoryResourceAdaptor {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
pub struct MemoryBlock {
    ptr: NonNull<u8>,
    layout: Layout,
    requested_size: usize,
    state: Arc<MemoryResourceState>,
}

// MemoryBlock owns its allocation, and deallocation only uses the stored layout and pointer.
unsafe impl Send for MemoryBlock {}
unsafe impl Sync for MemoryBlock {}

impl MemoryBlock {
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    pub fn len(&self) -> usize {
        self.requested_size
    }

    pub fn is_empty(&self) -> bool {
        self.requested_size == 0
    }

    pub fn align(&self) -> usize {
        self.layout.align()
    }

    pub fn is_aligned_to(&self, align: usize) -> bool {
        align != 0 && align.is_power_of_two() && self.as_ptr() as usize % align == 0
    }
}

impl Drop for MemoryBlock {
    fn drop(&mut self) {
        unsafe {
            dealloc(self.ptr.as_ptr(), self.layout);
        }
        self.state
            .outstanding_bytes
            .fetch_sub(self.requested_size, Ordering::SeqCst);
        self.state
            .outstanding_allocations
            .fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NvexecBufferAllocation {
    ptr: NonNull<u8>,
    len: usize,
    align: usize,
}

unsafe impl Send for NvexecBufferAllocation {}
unsafe impl Sync for NvexecBufferAllocation {}

impl NvexecBufferAllocation {
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn align(&self) -> usize {
        self.align
    }

    pub fn is_aligned_to(&self, align: usize) -> bool {
        align != 0 && align.is_power_of_two() && self.as_ptr() as usize % align == 0
    }
}

#[derive(Debug)]
struct NvexecMonotonicChunk {
    block: MemoryBlock,
    offset: usize,
}

#[derive(Debug)]
pub struct NvexecMonotonicBufferResource {
    chunk_size: usize,
    upstream: MemoryResourceAdaptor,
    chunks: Mutex<Vec<NvexecMonotonicChunk>>,
}

impl NvexecMonotonicBufferResource {
    pub fn new(chunk_size: usize, upstream: MemoryResourceAdaptor) -> Self {
        Self {
            chunk_size: chunk_size.max(1),
            upstream,
            chunks: Mutex::new(Vec::new()),
        }
    }

    pub fn with_chunk_size(chunk_size: usize) -> Self {
        Self::new(chunk_size, MemoryResourceAdaptor::new())
    }

    pub fn upstream(&self) -> MemoryResourceAdaptor {
        self.upstream.clone()
    }

    pub fn outstanding_allocations(&self) -> usize {
        self.upstream.outstanding_allocations()
    }

    pub fn allocate(&self, bytes: usize, align: usize) -> NvexecBufferAllocation {
        let requested = bytes.max(1);
        let align = align.max(1);
        assert!(
            align.is_power_of_two(),
            "nvexec memory alignment must be a power of two"
        );
        let mut chunks = self.chunks.lock().expect("nvexec monotonic poisoned");

        for chunk in chunks.iter_mut() {
            if let Some(start) = aligned_offset(
                chunk.block.as_ptr(),
                chunk.offset,
                chunk.block.len(),
                requested,
                align,
            ) {
                chunk.offset = start + requested;
                let ptr = unsafe { NonNull::new_unchecked(chunk.block.as_ptr().add(start)) };
                return NvexecBufferAllocation {
                    ptr,
                    len: bytes,
                    align,
                };
            }
        }

        let chunk_len = self.chunk_size.max(requested.saturating_add(align - 1));
        let block = self.upstream.allocate(chunk_len, align);
        let ptr = block.as_ptr();
        chunks.push(NvexecMonotonicChunk {
            block,
            offset: requested,
        });
        NvexecBufferAllocation {
            ptr: NonNull::new(ptr).expect("memory resource returned null"),
            len: bytes,
            align,
        }
    }

    pub fn deallocate(&self, _allocation: NvexecBufferAllocation) {}
}

fn aligned_offset(
    base: *mut u8,
    offset: usize,
    capacity: usize,
    requested: usize,
    align: usize,
) -> Option<usize> {
    let base = base as usize;
    let current = base.checked_add(offset)?;
    let mask = align.checked_sub(1)?;
    let aligned = current.checked_add(mask)? & !mask;
    let start = aligned.checked_sub(base)?;
    start
        .checked_add(requested)
        .filter(|end| *end <= capacity)?;
    Some(start)
}

#[derive(Debug)]
pub struct NvexecPoolBlock {
    block: Option<MemoryBlock>,
}

unsafe impl Send for NvexecPoolBlock {}
unsafe impl Sync for NvexecPoolBlock {}

impl NvexecPoolBlock {
    pub fn as_ptr(&self) -> *mut u8 {
        self.block
            .as_ref()
            .expect("nvexec pool block already deallocated")
            .as_ptr()
    }

    pub fn len(&self) -> usize {
        self.block
            .as_ref()
            .expect("nvexec pool block already deallocated")
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_aligned_to(&self, align: usize) -> bool {
        self.block
            .as_ref()
            .expect("nvexec pool block already deallocated")
            .is_aligned_to(align)
    }
}

#[derive(Debug)]
pub struct NvexecSynchronizedPoolResource {
    upstream: MemoryResourceAdaptor,
    cache: Mutex<Vec<MemoryBlock>>,
}

impl NvexecSynchronizedPoolResource {
    pub fn new(upstream: MemoryResourceAdaptor) -> Self {
        Self {
            upstream,
            cache: Mutex::new(Vec::new()),
        }
    }

    pub fn with_default_resource() -> Self {
        Self::new(MemoryResourceAdaptor::new())
    }

    pub fn upstream(&self) -> MemoryResourceAdaptor {
        self.upstream.clone()
    }

    pub fn outstanding_allocations(&self) -> usize {
        self.upstream.outstanding_allocations()
    }

    pub fn allocate(&self, bytes: usize, align: usize) -> NvexecPoolBlock {
        let mut cache = self.cache.lock().expect("nvexec pool poisoned");
        if let Some(index) = cache
            .iter()
            .enumerate()
            .filter(|(_, block)| block.len() >= bytes && block.is_aligned_to(align))
            .min_by_key(|(_, block)| block.len())
            .map(|(index, _)| index)
        {
            return NvexecPoolBlock {
                block: Some(cache.swap_remove(index)),
            };
        }
        drop(cache);

        NvexecPoolBlock {
            block: Some(self.upstream.allocate(bytes, align)),
        }
    }

    pub fn deallocate(&self, mut block: NvexecPoolBlock) {
        if let Some(block) = block.block.take() {
            self.cache.lock().expect("nvexec pool poisoned").push(block);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameAllocatorKind {
    SimpleAllocator,
    MemoryResource,
}

#[derive(Debug, Clone)]
pub struct FrameAllocator {
    resource: MemoryResourceAdaptor,
    kind: FrameAllocatorKind,
}

#[derive(Debug)]
pub struct FrameAllocation<T> {
    block: MemoryBlock,
    value: Option<T>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AllocatorConstructionProbe {
    pub used_allocator: bool,
    pub value: i32,
}

impl FrameAllocator {
    pub fn from_allocator(allocator: Allocator) -> Self {
        Self {
            resource: MemoryResourceAdaptor::from_allocator(allocator),
            kind: FrameAllocatorKind::SimpleAllocator,
        }
    }

    pub fn from_memory_resource(resource: MemoryResourceAdaptor) -> Self {
        Self {
            resource,
            kind: FrameAllocatorKind::MemoryResource,
        }
    }

    pub fn kind(&self) -> FrameAllocatorKind {
        self.kind
    }

    pub fn uses_allocator_construction(&self) -> bool {
        matches!(self.kind, FrameAllocatorKind::MemoryResource)
    }

    pub fn allocate_frame(&self, bytes: usize, align: usize) -> MemoryBlock {
        self.resource.allocate(bytes, align)
    }

    pub fn allocate_rebound<T>(&self) -> FrameAllocation<T> {
        FrameAllocation {
            block: self.allocate_frame(std::mem::size_of::<T>(), std::mem::align_of::<T>()),
            value: None,
        }
    }

    pub fn construct_rebound<T>(&self, value: T) -> FrameAllocation<T> {
        let mut allocation = self.allocate_rebound();
        allocation.construct(value);
        allocation
    }

    pub fn construct_leading_probe(&self, value: i32) -> AllocatorConstructionProbe {
        AllocatorConstructionProbe {
            used_allocator: self.uses_allocator_construction(),
            value,
        }
    }

    pub fn construct_trailing_probe(&self, value: i32) -> AllocatorConstructionProbe {
        AllocatorConstructionProbe {
            used_allocator: self.uses_allocator_construction(),
            value,
        }
    }
}

impl<T> FrameAllocation<T> {
    pub fn len(&self) -> usize {
        self.block.len()
    }

    pub fn align(&self) -> usize {
        self.block.align()
    }

    pub fn is_aligned(&self) -> bool {
        self.block.is_aligned_to(std::mem::align_of::<T>())
    }

    pub fn is_constructed(&self) -> bool {
        self.value.is_some()
    }

    pub fn construct(&mut self, value: T) -> Option<T> {
        self.value.replace(value)
    }

    pub fn get(&self) -> Option<&T> {
        self.value.as_ref()
    }

    pub fn get_mut(&mut self) -> Option<&mut T> {
        self.value.as_mut()
    }

    pub fn destroy(&mut self) -> Option<T> {
        self.value.take()
    }
}

impl Default for FrameAllocator {
    fn default() -> Self {
        Self::from_allocator(Allocator)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Domain {
    Default,
    Named(&'static str),
    DefaultDerived(&'static str),
    Indeterminate(Vec<&'static str>),
}

impl Default for Domain {
    fn default() -> Self {
        Self::Default
    }
}

impl Domain {
    pub fn named(name: &'static str) -> Self {
        Self::Named(name)
    }

    pub fn default_derived(name: &'static str) -> Self {
        Self::DefaultDerived(name)
    }

    pub fn name(&self) -> Option<&'static str> {
        match self {
            Self::Default => Some("default"),
            Self::Named(name) | Self::DefaultDerived(name) => Some(name),
            Self::Indeterminate(_) => None,
        }
    }

    pub fn derives_default(&self) -> bool {
        matches!(self, Self::Default | Self::DefaultDerived(_))
    }
}

pub fn common_domain_pair(left: Domain, right: Domain) -> Domain {
    if left == right {
        return left;
    }
    if left.derives_default() && right.derives_default() {
        return Domain::Default;
    }

    let mut domains = Vec::new();
    push_domain_names(left, &mut domains);
    push_domain_names(right, &mut domains);
    Domain::Indeterminate(domains)
}

pub fn common_domain<I>(domains: I) -> Domain
where
    I: IntoIterator<Item = Domain>,
{
    domains
        .into_iter()
        .reduce(common_domain_pair)
        .unwrap_or_default()
}

fn merge_sender_envs(envs: Vec<Env>) -> Env {
    let domains = envs
        .iter()
        .map(|env| env.query::<GetDomain>().unwrap_or_default())
        .collect::<Vec<_>>();
    let mut merged = Env::new();
    for env in envs {
        merged = merged.merge(env);
    }
    merged.merge(Env::with::<GetDomain>(common_domain(domains)))
}

fn push_domain_names(domain: Domain, output: &mut Vec<&'static str>) {
    match domain {
        Domain::Default => output.push("default"),
        Domain::Named(name) | Domain::DefaultDerived(name) => output.push(name),
        Domain::Indeterminate(names) => output.extend(names),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardProgressGuarantee {
    Concurrent,
    Parallel,
    WeaklyParallel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompletionBehavior {
    bits: u8,
}

impl CompletionBehavior {
    const ASYNC: u8 = 0b001;
    const ASYNC_AFFINE: u8 = 0b010;
    const INLINE: u8 = 0b100;

    pub const ASYNCHRONOUS: Self = Self { bits: Self::ASYNC };
    pub const ASYNCHRONOUS_AFFINE: Self = Self {
        bits: Self::ASYNC_AFFINE,
    };
    pub const INLINE_COMPLETION: Self = Self { bits: Self::INLINE };
    pub const UNKNOWN: Self = Self {
        bits: Self::ASYNC | Self::INLINE,
    };

    pub fn is_affine(self) -> bool {
        self.bits != 0 && self.bits & Self::ASYNC == 0
    }

    pub fn is_always_asynchronous(self) -> bool {
        self.bits != 0 && self.bits & Self::INLINE == 0
    }

    pub fn may_be_asynchronous(self) -> bool {
        self.bits & (Self::ASYNC | Self::ASYNC_AFFINE) != 0
    }
}

impl std::ops::BitOr for CompletionBehavior {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        let lhs_async = self == Self::ASYNCHRONOUS;
        let rhs_async = rhs == Self::ASYNCHRONOUS;
        let lhs_affine = self == Self::ASYNCHRONOUS_AFFINE;
        let rhs_affine = rhs == Self::ASYNCHRONOUS_AFFINE;
        let lhs_inline = self == Self::INLINE_COMPLETION;
        let rhs_inline = rhs == Self::INLINE_COMPLETION;

        if self == rhs {
            return self;
        }

        if (lhs_async && rhs_affine) || (lhs_affine && rhs_async) {
            return Self::ASYNCHRONOUS;
        }

        if (lhs_async && rhs_inline) || (lhs_inline && rhs_async) {
            return Self::UNKNOWN;
        }

        Self {
            bits: self.bits | rhs.bits,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetStopToken;

impl Query for GetStopToken {
    type Value = StopToken;

    fn query(env: &Env) -> Option<Self::Value> {
        Some(env.get::<Self>().unwrap_or_default())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetAllocator;

impl Query for GetAllocator {
    type Value = Allocator;

    fn query(env: &Env) -> Option<Self::Value> {
        Some(env.get::<Self>().unwrap_or_default())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetFrameAllocator;

impl Query for GetFrameAllocator {
    type Value = FrameAllocator;

    fn query(env: &Env) -> Option<Self::Value> {
        Some(env.get::<Self>().unwrap_or_default())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetDomain;

impl Query for GetDomain {
    type Value = Domain;

    fn query(env: &Env) -> Option<Self::Value> {
        Some(env.get::<Self>().unwrap_or_default())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetValue;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetError;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetStopped;

#[derive(Debug, Clone, Copy, Default)]
pub struct GetCompletionBehavior<C = SetValue> {
    _marker: PhantomData<fn() -> C>,
}

impl<C> Query for GetCompletionBehavior<C>
where
    C: Send + Sync + 'static,
{
    type Value = CompletionBehavior;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetCompletionDomain<C = SetValue> {
    _marker: PhantomData<fn() -> C>,
}

impl<C> Query for GetCompletionDomain<C>
where
    C: Send + Sync + 'static,
{
    type Value = Domain;

    fn query(env: &Env) -> Option<Self::Value> {
        env.get::<Self>().or_else(|| env.get::<GetDomain>())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetCompletionScheduler<E = Infallible> {
    _marker: PhantomData<fn() -> E>,
}

impl<E> Query for GetCompletionScheduler<E>
where
    E: Send + Sync + 'static,
{
    type Value = AnyScheduler<E>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetScheduler<E = Infallible> {
    _marker: PhantomData<fn() -> E>,
}

impl<E> Query for GetScheduler<E>
where
    E: Send + Sync + 'static,
{
    type Value = AnyScheduler<E>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct GetDelegationScheduler<E = Infallible> {
    _marker: PhantomData<fn() -> E>,
}

impl<E> Query for GetDelegationScheduler<E>
where
    E: Send + Sync + 'static,
{
    type Value = AnyScheduler<E>;
}

pub type GetDelegateeScheduler<E = Infallible> = GetDelegationScheduler<E>;

#[derive(Debug, Clone, Copy, Default)]
pub struct GetStartScheduler<E = Infallible> {
    _marker: PhantomData<fn() -> E>,
}

impl<E> Query for GetStartScheduler<E>
where
    E: Send + Sync + 'static,
{
    type Value = AnyScheduler<E>;
}

pub trait Sender: Sized {
    type Output;
    type Error;

    fn submit(self) -> Completion<Self::Output, Self::Error>;

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let _ = env;
        self.submit()
    }

    fn env(&self) -> Env {
        Env::new()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::for_sender::<Self>()
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let _ = env;
        self.completion_signatures()
    }

    fn connect<R>(self, receiver: R) -> ConnectOp<Self, R>
    where
        R: Receiver<Self::Output, Self::Error>,
    {
        ConnectOp {
            sender: self,
            receiver,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DefaultDomain;

pub trait SenderDomain<S>: Send + Sync + 'static
where
    S: Sender,
{
    type Sender: Sender<Output = S::Output, Error = S::Error>;

    fn apply_sender(self, sender: S) -> Self::Sender;
}

impl<S> SenderDomain<S> for DefaultDomain
where
    S: Sender,
{
    type Sender = S;

    fn apply_sender(self, sender: S) -> Self::Sender {
        sender
    }
}

pub fn apply_sender<D, S>(domain: D, sender: S) -> D::Sender
where
    D: SenderDomain<S>,
    S: Sender,
{
    domain.apply_sender(sender)
}

pub struct SyncWaitCustomization<S>
where
    S: Sender,
{
    handler: Arc<dyn Fn(S, Env) -> Result<Option<S::Output>, S::Error> + Send + Sync>,
}

impl<S> Clone for SyncWaitCustomization<S>
where
    S: Sender,
{
    fn clone(&self) -> Self {
        Self {
            handler: self.handler.clone(),
        }
    }
}

impl<S> SyncWaitCustomization<S>
where
    S: Sender,
{
    pub fn new<F>(handler: F) -> Self
    where
        F: Fn(S, Env) -> Result<Option<S::Output>, S::Error> + Send + Sync + 'static,
    {
        Self {
            handler: Arc::new(handler),
        }
    }

    pub fn run(&self, sender: S, env: Env) -> Result<Option<S::Output>, S::Error> {
        (self.handler)(sender, env)
    }
}

pub struct GetSyncWaitCustomization<S>(PhantomData<fn() -> S>);

impl<S> Query for GetSyncWaitCustomization<S>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
{
    type Value = SyncWaitCustomization<S>;
}

pub struct SyncWaitWithVariantCustomization<S>
where
    S: Sender,
{
    handler: Arc<dyn Fn(S, Env) -> Result<Option<Variant<S::Output>>, S::Error> + Send + Sync>,
}

impl<S> Clone for SyncWaitWithVariantCustomization<S>
where
    S: Sender,
{
    fn clone(&self) -> Self {
        Self {
            handler: self.handler.clone(),
        }
    }
}

impl<S> SyncWaitWithVariantCustomization<S>
where
    S: Sender,
{
    pub fn new<F>(handler: F) -> Self
    where
        F: Fn(S, Env) -> Result<Option<Variant<S::Output>>, S::Error> + Send + Sync + 'static,
    {
        Self {
            handler: Arc::new(handler),
        }
    }

    pub fn run(&self, sender: S, env: Env) -> Result<Option<Variant<S::Output>>, S::Error> {
        (self.handler)(sender, env)
    }
}

pub struct GetSyncWaitWithVariantCustomization<S>(PhantomData<fn() -> S>);

impl<S> Query for GetSyncWaitWithVariantCustomization<S>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
{
    type Value = SyncWaitWithVariantCustomization<S>;
}

pub struct StartDetachedCustomization<S>
where
    S: Sender,
{
    handler: Arc<dyn Fn(S, Env) + Send + Sync>,
}

impl<S> Clone for StartDetachedCustomization<S>
where
    S: Sender,
{
    fn clone(&self) -> Self {
        Self {
            handler: self.handler.clone(),
        }
    }
}

impl<S> StartDetachedCustomization<S>
where
    S: Sender,
{
    pub fn new<F>(handler: F) -> Self
    where
        F: Fn(S, Env) + Send + Sync + 'static,
    {
        Self {
            handler: Arc::new(handler),
        }
    }

    pub fn run(&self, sender: S, env: Env) {
        (self.handler)(sender, env);
    }
}

pub struct GetStartDetachedCustomization<S>(PhantomData<fn() -> S>);

impl<S> Query for GetStartDetachedCustomization<S>
where
    S: Sender + 'static,
{
    type Value = StartDetachedCustomization<S>;
}

pub trait SyncWaitDomain<S>: Send + Sync + 'static
where
    S: Sender,
{
    type Output;
    type Error;

    fn sync_wait(self, sender: S, env: Env) -> Result<Option<Self::Output>, Self::Error>;
}

impl<S> SyncWaitDomain<S> for DefaultDomain
where
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn sync_wait(self, sender: S, env: Env) -> Result<Option<Self::Output>, Self::Error> {
        sender.submit_with_env(env).into_result()
    }
}

pub trait SyncWaitWithVariantDomain<S>: Send + Sync + 'static
where
    S: Sender,
{
    type Output;
    type Error;

    fn sync_wait_with_variant(
        self,
        sender: S,
        env: Env,
    ) -> Result<Option<Self::Output>, Self::Error>;
}

impl<S> SyncWaitWithVariantDomain<S> for DefaultDomain
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
{
    type Output = Variant<S::Output>;
    type Error = S::Error;

    fn sync_wait_with_variant(
        self,
        sender: S,
        env: Env,
    ) -> Result<Option<Self::Output>, Self::Error> {
        sync_wait_with_env(sender.into_variant(), env)
    }
}

pub trait StartDetachedDomain<S>: Send + Sync + 'static
where
    S: Sender,
{
    fn start_detached(self, sender: S, env: Env);
}

impl<S> StartDetachedDomain<S> for DefaultDomain
where
    S: Sender + Send + 'static,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
{
    fn start_detached(self, sender: S, env: Env) {
        start_detached_with_env(sender, env);
    }
}

pub struct SyncWaitCustomized<S, F> {
    sender: S,
    handler: Arc<F>,
}

pub fn customize_sync_wait<S, F>(sender: S, handler: F) -> SyncWaitCustomized<S, F>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
    F: Fn(S, Env) -> Result<Option<S::Output>, S::Error> + Send + Sync + 'static,
{
    SyncWaitCustomized {
        sender,
        handler: Arc::new(handler),
    }
}

impl<S, F> Sender for SyncWaitCustomized<S, F>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
    F: Fn(S, Env) -> Result<Option<S::Output>, S::Error> + Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.sender.submit()
    }

    fn env(&self) -> Env {
        let handler = self.handler.clone();
        let customization =
            SyncWaitCustomization::<Self>::new(move |sender, env| (handler)(sender.sender, env));
        self.sender
            .env()
            .merge(Env::with::<GetSyncWaitCustomization<Self>>(customization))
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.sender.submit_with_env(env)
    }
}

pub struct SyncWaitWithVariantCustomized<S, F> {
    sender: S,
    handler: Arc<F>,
}

pub fn customize_sync_wait_with_variant<S, F>(
    sender: S,
    handler: F,
) -> SyncWaitWithVariantCustomized<S, F>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
    F: Fn(S, Env) -> Result<Option<Variant<S::Output>>, S::Error> + Send + Sync + 'static,
{
    SyncWaitWithVariantCustomized {
        sender,
        handler: Arc::new(handler),
    }
}

impl<S, F> Sender for SyncWaitWithVariantCustomized<S, F>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
    F: Fn(S, Env) -> Result<Option<Variant<S::Output>>, S::Error> + Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.sender.submit()
    }

    fn env(&self) -> Env {
        let handler = self.handler.clone();
        let customization = SyncWaitWithVariantCustomization::<Self>::new(move |sender, env| {
            (handler)(sender.sender, env)
        });
        self.sender
            .env()
            .merge(Env::with::<GetSyncWaitWithVariantCustomization<Self>>(
                customization,
            ))
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.sender.submit_with_env(env)
    }
}

pub struct StartDetachedCustomized<S, F> {
    sender: S,
    handler: Arc<F>,
}

pub fn customize_start_detached<S, F>(sender: S, handler: F) -> StartDetachedCustomized<S, F>
where
    S: Sender + 'static,
    F: Fn(S, Env) + Send + Sync + 'static,
{
    StartDetachedCustomized {
        sender,
        handler: Arc::new(handler),
    }
}

impl<S, F> Sender for StartDetachedCustomized<S, F>
where
    S: Sender + 'static,
    F: Fn(S, Env) + Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.sender.submit()
    }

    fn env(&self) -> Env {
        let handler = self.handler.clone();
        let customization = StartDetachedCustomization::<Self>::new(move |sender, env| {
            (handler)(sender.sender, env)
        });
        self.sender
            .env()
            .merge(Env::with::<GetStartDetachedCustomization<Self>>(
                customization,
            ))
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.sender.submit_with_env(env)
    }
}

pub trait Receiver<T, E> {
    fn env(&self) -> Env {
        Env::new()
    }

    fn set_value(self, value: T);
    fn set_error(self, error: E);
    fn set_stopped(self);
}

pub fn set_value<R, T, E>(receiver: R, value: T)
where
    R: Receiver<T, E>,
{
    receiver.set_value(value);
}

pub fn set_error<R, T, E>(receiver: R, error: E)
where
    R: Receiver<T, E>,
{
    receiver.set_error(error);
}

pub fn set_stopped<R, T, E>(receiver: R)
where
    R: Receiver<T, E>,
{
    receiver.set_stopped();
}

pub trait OperationState {
    fn start(self);
}

pub fn start<O>(operation: O)
where
    O: OperationState,
{
    operation.start();
}

pub struct ConnectOp<S, R> {
    sender: S,
    receiver: R,
}

impl<S, R> OperationState for ConnectOp<S, R>
where
    S: Sender,
    R: Receiver<S::Output, S::Error>,
{
    fn start(self) {
        let env = self.receiver.env();
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => self.receiver.set_value(value),
            Completion::Error(error) => self.receiver.set_error(error),
            Completion::Stopped => self.receiver.set_stopped(),
        }
    }
}

pub fn connect<S, R>(sender: S, receiver: R) -> ConnectOp<S, R>
where
    S: Sender,
    R: Receiver<S::Output, S::Error>,
{
    sender.connect(receiver)
}

pub struct ConnectAwaitableOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_awaitable<Fut, R>(future: Fut, receiver: R) -> ConnectAwaitableOp<Fut, R> {
    ConnectAwaitableOp { future, receiver }
}

pub struct ConnectAwaitableInlineOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_awaitable_inline<Fut, R>(
    future: Fut,
    receiver: R,
) -> ConnectAwaitableInlineOp<Fut, R> {
    ConnectAwaitableInlineOp { future, receiver }
}

pub struct ConnectAwaitableCatchUnwindOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_awaitable_catch_unwind<Fut, R>(
    future: Fut,
    receiver: R,
) -> ConnectAwaitableCatchUnwindOp<Fut, R> {
    ConnectAwaitableCatchUnwindOp { future, receiver }
}

pub struct ConnectAwaitableCatchUnwindInlineOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_awaitable_catch_unwind_inline<Fut, R>(
    future: Fut,
    receiver: R,
) -> ConnectAwaitableCatchUnwindInlineOp<Fut, R> {
    ConnectAwaitableCatchUnwindInlineOp { future, receiver }
}

pub struct ConnectCompletionAwaitableOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_completion_awaitable<Fut, R>(
    future: Fut,
    receiver: R,
) -> ConnectCompletionAwaitableOp<Fut, R> {
    ConnectCompletionAwaitableOp { future, receiver }
}

pub struct ConnectCompletionAwaitableInlineOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_completion_awaitable_inline<Fut, R>(
    future: Fut,
    receiver: R,
) -> ConnectCompletionAwaitableInlineOp<Fut, R> {
    ConnectCompletionAwaitableInlineOp { future, receiver }
}

impl<Fut, R, T> OperationState for ConnectAwaitableOp<Fut, R>
where
    Fut: Future<Output = T> + Send + 'static,
    R: Receiver<T, Infallible> + Send + 'static,
    T: Send + 'static,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        thread::spawn(move || {
            let value = block_on_future(self.future);
            self.receiver.set_value(value);
        });
    }
}

impl<Fut, R, T> OperationState for ConnectAwaitableInlineOp<Fut, R>
where
    Fut: Future<Output = T>,
    R: Receiver<T, Infallible>,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        let value = block_on_future(self.future);
        self.receiver.set_value(value);
    }
}

impl<Fut, R, T> OperationState for ConnectAwaitableCatchUnwindOp<Fut, R>
where
    Fut: Future<Output = T> + Send + 'static,
    R: Receiver<T, PanicError> + Send + 'static,
    T: Send + 'static,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        thread::spawn(move || match catch_unwind_future(self.future) {
            Ok(value) => self.receiver.set_value(value),
            Err(error) => self.receiver.set_error(error),
        });
    }
}

impl<Fut, R, T> OperationState for ConnectAwaitableCatchUnwindInlineOp<Fut, R>
where
    Fut: Future<Output = T>,
    R: Receiver<T, PanicError>,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        match catch_unwind_future(self.future) {
            Ok(value) => self.receiver.set_value(value),
            Err(error) => self.receiver.set_error(error),
        }
    }
}

impl<Fut, R, T, E> OperationState for ConnectCompletionAwaitableOp<Fut, R>
where
    Fut: Future<Output = Completion<T, E>> + Send + 'static,
    R: Receiver<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        thread::spawn(move || match block_on_future(self.future) {
            Completion::Value(value) => self.receiver.set_value(value),
            Completion::Error(error) => self.receiver.set_error(error),
            Completion::Stopped => self.receiver.set_stopped(),
        });
    }
}

impl<Fut, R, T, E> OperationState for ConnectCompletionAwaitableInlineOp<Fut, R>
where
    Fut: Future<Output = Completion<T, E>>,
    R: Receiver<T, E>,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        match block_on_future(self.future) {
            Completion::Value(value) => self.receiver.set_value(value),
            Completion::Error(error) => self.receiver.set_error(error),
            Completion::Stopped => self.receiver.set_stopped(),
        }
    }
}

pub struct ConnectTryAwaitableOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_try_awaitable<Fut, R>(future: Fut, receiver: R) -> ConnectTryAwaitableOp<Fut, R> {
    ConnectTryAwaitableOp { future, receiver }
}

pub struct ConnectTryAwaitableInlineOp<Fut, R> {
    future: Fut,
    receiver: R,
}

pub fn connect_try_awaitable_inline<Fut, R>(
    future: Fut,
    receiver: R,
) -> ConnectTryAwaitableInlineOp<Fut, R> {
    ConnectTryAwaitableInlineOp { future, receiver }
}

impl<Fut, R, T, E> OperationState for ConnectTryAwaitableOp<Fut, R>
where
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    R: Receiver<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        thread::spawn(move || match block_on_future(self.future) {
            Ok(value) => self.receiver.set_value(value),
            Err(error) => self.receiver.set_error(error),
        });
    }
}

impl<Fut, R, T, E> OperationState for ConnectTryAwaitableInlineOp<Fut, R>
where
    Fut: Future<Output = Result<T, E>>,
    R: Receiver<T, E>,
{
    fn start(self) {
        if self
            .receiver
            .env()
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            self.receiver.set_stopped();
            return;
        }

        match block_on_future(self.future) {
            Ok(value) => self.receiver.set_value(value),
            Err(error) => self.receiver.set_error(error),
        }
    }
}

pub fn submit<S, R>(sender: S, receiver: R)
where
    S: Sender,
    R: Receiver<S::Output, S::Error>,
{
    sender.connect(receiver).start();
}

pub fn sync_wait<S>(sender: S) -> Result<Option<S::Output>, S::Error>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
{
    sync_wait_with_env(sender, Env::new())
}

fn sync_wait_default_env() -> Env {
    let scheduler = any_scheduler(InlineScheduler);
    Env::with::<GetScheduler>(scheduler.clone())
        .merge(Env::with::<GetDelegationScheduler>(scheduler))
}

pub fn sync_wait_with_env<S>(sender: S, env: Env) -> Result<Option<S::Output>, S::Error>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
{
    let env = sync_wait_default_env().merge(env);
    let sender_env = sender.env();
    if let Some(customization) = sender_env
        .get::<GetSyncWaitCustomization<S>>()
        .or_else(|| env.get::<GetSyncWaitCustomization<S>>())
    {
        return customization.run(sender, env);
    }

    sender.submit_with_env(env).into_result()
}

pub fn sync_wait_with_domain<D, S>(domain: D, sender: S) -> Result<Option<D::Output>, D::Error>
where
    D: SyncWaitDomain<S>,
    S: Sender,
{
    domain.sync_wait(sender, Env::new())
}

pub fn sync_wait_with_domain_and_env<D, S>(
    domain: D,
    sender: S,
    env: Env,
) -> Result<Option<D::Output>, D::Error>
where
    D: SyncWaitDomain<S>,
    S: Sender,
{
    domain.sync_wait(sender, env)
}

pub fn sync_wait_with_variant<S>(sender: S) -> Result<Option<Variant<S::Output>>, S::Error>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
{
    sync_wait_with_variant_with_env(sender, Env::new())
}

pub fn sync_wait_with_variant_with_env<S>(
    sender: S,
    env: Env,
) -> Result<Option<Variant<S::Output>>, S::Error>
where
    S: Sender + 'static,
    S::Output: 'static,
    S::Error: 'static,
{
    let sender_env = sender.env();
    if let Some(customization) = sender_env
        .get::<GetSyncWaitWithVariantCustomization<S>>()
        .or_else(|| env.get::<GetSyncWaitWithVariantCustomization<S>>())
    {
        return customization.run(sender, env);
    }

    sync_wait_with_env(sender.into_variant(), env)
}

pub fn sync_wait_with_variant_with_domain<D, S>(
    domain: D,
    sender: S,
) -> Result<Option<D::Output>, D::Error>
where
    D: SyncWaitWithVariantDomain<S>,
    S: Sender,
{
    domain.sync_wait_with_variant(sender, Env::new())
}

pub fn sync_wait_with_variant_with_domain_and_env<D, S>(
    domain: D,
    sender: S,
    env: Env,
) -> Result<Option<D::Output>, D::Error>
where
    D: SyncWaitWithVariantDomain<S>,
    S: Sender,
{
    domain.sync_wait_with_variant(sender, env)
}

pub fn run<S>(sender: S) -> Completion<S::Output, S::Error>
where
    S: Sender,
{
    sender.submit_with_env(Env::new())
}

pub fn run_with_env<S>(sender: S, env: Env) -> Completion<S::Output, S::Error>
where
    S: Sender,
{
    sender.submit_with_env(env)
}

pub fn get_env<S>(sender: &S) -> Env
where
    S: Sender,
{
    sender.env()
}

pub fn completion_signatures_of_sender<S>(sender: &S) -> CompletionSignatures
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    sender.completion_signatures()
}

pub fn completion_signatures_of_sender_with_env<S>(sender: &S, env: &Env) -> CompletionSignatures
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    sender.completion_signatures_with_env(env)
}

pub fn get_completion_scheduler<E, S>(sender: &S) -> Option<AnyScheduler<E>>
where
    E: Send + Sync + 'static,
    S: Sender,
{
    sender.env().query::<GetCompletionScheduler<E>>()
}

pub fn get_completion_scheduler_with_env<E, S>(sender: &S, env: Env) -> Option<AnyScheduler<E>>
where
    E: Send + Sync + 'static,
    S: Sender,
{
    sender
        .env()
        .get::<GetCompletionScheduler<E>>()
        .or_else(|| env.get::<GetCompletionScheduler<E>>())
}

pub fn get_completion_behavior<C, S>(sender: &S) -> Option<CompletionBehavior>
where
    C: Send + Sync + 'static,
    S: Sender,
{
    sender.env().query::<GetCompletionBehavior<C>>()
}

pub fn get_completion_behavior_with_env<C, S>(sender: &S, env: Env) -> Option<CompletionBehavior>
where
    C: Send + Sync + 'static,
    S: Sender,
{
    sender
        .env()
        .get::<GetCompletionBehavior<C>>()
        .or_else(|| env.get::<GetCompletionBehavior<C>>())
}

pub fn get_completion_domain<C, S>(sender: &S) -> Option<Domain>
where
    C: Send + Sync + 'static,
    S: Sender,
{
    sender.env().query::<GetCompletionDomain<C>>()
}

pub fn get_completion_domain_with_env<C, S>(sender: &S, env: Env) -> Option<Domain>
where
    C: Send + Sync + 'static,
    S: Sender,
{
    let sender_env = sender.env();
    sender_env
        .get::<GetCompletionDomain<C>>()
        .or_else(|| sender_env.get::<GetDomain>())
        .or_else(|| env.get::<GetCompletionDomain<C>>())
        .or_else(|| env.get::<GetDomain>())
}

#[derive(Debug, Clone, Copy, Default)]
pub struct IgnoreReceiver;

impl<T, E> Receiver<T, E> for IgnoreReceiver {
    fn set_value(self, _value: T) {}

    fn set_error(self, _error: E) {}

    fn set_stopped(self) {}
}

#[derive(Debug)]
pub struct RecordingReceiver<T, E> {
    completion: Arc<Mutex<Option<Completion<T, E>>>>,
}

impl<T, E> Clone for RecordingReceiver<T, E> {
    fn clone(&self) -> Self {
        Self {
            completion: self.completion.clone(),
        }
    }
}

impl<T, E> Default for RecordingReceiver<T, E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, E> RecordingReceiver<T, E> {
    pub fn new() -> Self {
        Self {
            completion: Arc::new(Mutex::new(None)),
        }
    }

    pub fn completion(&self) -> Option<Completion<T, E>>
    where
        T: Clone,
        E: Clone,
    {
        self.completion.lock().expect("receiver poisoned").clone()
    }

    pub fn take_completion(&self) -> Option<Completion<T, E>> {
        self.completion.lock().expect("receiver poisoned").take()
    }
}

impl<T, E> Receiver<T, E> for RecordingReceiver<T, E> {
    fn set_value(self, value: T) {
        *self.completion.lock().expect("receiver poisoned") = Some(Completion::Value(value));
    }

    fn set_error(self, error: E) {
        *self.completion.lock().expect("receiver poisoned") = Some(Completion::Error(error));
    }

    fn set_stopped(self) {
        *self.completion.lock().expect("receiver poisoned") = Some(Completion::Stopped);
    }
}

struct AnyReceiverRefInner<T, E> {
    env: Box<dyn Fn() -> Env + Send + Sync + 'static>,
    set_value: Box<dyn Fn(T) + Send + Sync + 'static>,
    set_error: Box<dyn Fn(E) + Send + Sync + 'static>,
    set_stopped: Box<dyn Fn() + Send + Sync + 'static>,
}

pub struct AnyReceiverRef<T, E> {
    inner: Arc<AnyReceiverRefInner<T, E>>,
}

impl<T, E> Clone for AnyReceiverRef<T, E> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T, E> AnyReceiverRef<T, E>
where
    T: 'static,
    E: 'static,
{
    pub fn new<R>(receiver: R) -> Self
    where
        R: Receiver<T, E> + Clone + Send + Sync + 'static,
    {
        let env_receiver = receiver.clone();
        let value_receiver = receiver.clone();
        let error_receiver = receiver.clone();

        Self {
            inner: Arc::new(AnyReceiverRefInner {
                env: Box::new(move || env_receiver.env()),
                set_value: Box::new(move |value| value_receiver.clone().set_value(value)),
                set_error: Box::new(move |error| error_receiver.clone().set_error(error)),
                set_stopped: Box::new(move || receiver.clone().set_stopped()),
            }),
        }
    }
}

impl<T, E> Receiver<T, E> for AnyReceiverRef<T, E>
where
    T: 'static,
    E: 'static,
{
    fn env(&self) -> Env {
        (self.inner.env)()
    }

    fn set_value(self, value: T) {
        (self.inner.set_value)(value);
    }

    fn set_error(self, error: E) {
        (self.inner.set_error)(error);
    }

    fn set_stopped(self) {
        (self.inner.set_stopped)();
    }
}

#[derive(Debug, Clone)]
pub struct Just<T> {
    value: T,
}

pub fn just<T>(value: T) -> Just<T> {
    Just { value }
}

impl<T> Sender for Just<T> {
    type Output = T;
    type Error = Infallible;

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::INLINE_COMPLETION)
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::value::<T>()
    }

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        Completion::Value(self.value)
    }
}

pub struct JustFrom<F> {
    f: F,
}

pub fn just_from<F, T>(f: F) -> JustFrom<F>
where
    F: FnOnce() -> T,
{
    JustFrom { f }
}

impl<F, T> Sender for JustFrom<F>
where
    F: FnOnce() -> T,
{
    type Output = T;
    type Error = Infallible;

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::INLINE_COMPLETION)
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::value::<T>()
    }

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        Completion::Value((self.f)())
    }
}

#[derive(Clone)]
pub struct FunctionSender<F, S> {
    factory: F,
    _marker: PhantomData<fn() -> S>,
}

pub fn function<F, S>(factory: F) -> FunctionSender<F, S>
where
    F: FnOnce() -> S,
    S: Sender,
{
    FunctionSender {
        factory,
        _marker: PhantomData,
    }
}

impl<F, S> Sender for FunctionSender<F, S>
where
    F: FnOnce() -> S,
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        (self.factory)().submit_with_env(env)
    }
}

struct ThreadWaker {
    thread: thread::Thread,
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.thread.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.thread.unpark();
    }
}

fn blocking_waker() -> Waker {
    Waker::from(Arc::new(ThreadWaker {
        thread: thread::current(),
    }))
}

fn block_on_future<F>(future: F) -> F::Output
where
    F: Future,
{
    let waker = blocking_waker();
    let mut context = Context::from_waker(&waker);
    let mut future = Box::pin(future);

    loop {
        match Future::poll(Pin::as_mut(&mut future), &mut context) {
            Poll::Ready(value) => return value,
            Poll::Pending => thread::park_timeout(std::time::Duration::from_millis(1)),
        }
    }
}

fn catch_unwind_future<F>(future: F) -> Result<F::Output, PanicError>
where
    F: Future,
{
    panic::catch_unwind(AssertUnwindSafe(|| block_on_future(future)))
        .map_err(PanicError::from_panic)
}

pub struct Task<F, Fut, T, E> {
    factory: F,
    _marker: PhantomData<fn() -> (Fut, T, E)>,
}

pub fn task<T, E, Fut>(future: Fut) -> Task<impl FnOnce(Env) -> Fut, Fut, T, E>
where
    Fut: Future<Output = Completion<T, E>>,
{
    task_with_env(move |_env| future)
}

pub fn task_with_env<F, Fut, T, E>(factory: F) -> Task<F, Fut, T, E>
where
    F: FnOnce(Env) -> Fut,
    Fut: Future<Output = Completion<T, E>>,
{
    Task {
        factory,
        _marker: PhantomData,
    }
}

pub fn task_on<Sched, T, E, Fut>(
    scheduler: Sched,
    future: Fut,
) -> On<Sched, Task<impl FnOnce(Env) -> Fut, Fut, T, E>>
where
    Sched: Scheduler,
    Fut: Future<Output = Completion<T, E>>,
{
    on(scheduler, task(future))
}

pub fn task_on_with_env<Sched, F, Fut, T, E>(
    scheduler: Sched,
    factory: F,
) -> On<Sched, Task<F, Fut, T, E>>
where
    Sched: Scheduler,
    F: FnOnce(Env) -> Fut,
    Fut: Future<Output = Completion<T, E>>,
{
    on(scheduler, task_with_env(factory))
}

pub fn task_ref<T, E, Fut>(future: Fut) -> Task<impl FnOnce(Env) -> Fut, Fut, Arc<T>, E>
where
    Fut: Future<Output = Completion<Arc<T>, E>>,
{
    task_ref_with_env(move |_env| future)
}

pub fn task_ref_with_env<F, Fut, T, E>(factory: F) -> Task<F, Fut, Arc<T>, E>
where
    F: FnOnce(Env) -> Fut,
    Fut: Future<Output = Completion<Arc<T>, E>>,
{
    task_with_env(factory)
}

pub fn task_from_sender<S>(sender: S) -> TaskFromSender<S>
where
    S: Sender,
{
    TaskFromSender { sender }
}

pub struct TaskFromSender<S> {
    sender: S,
}

pub struct FutureSender<Fut, E = Infallible> {
    future: Fut,
    _marker: PhantomData<fn() -> E>,
}

pub fn future_sender<Fut>(future: Fut) -> FutureSender<Fut, Infallible>
where
    Fut: Future,
{
    FutureSender {
        future,
        _marker: PhantomData,
    }
}

impl<Fut, T, E> Sender for FutureSender<Fut, E>
where
    Fut: Future<Output = T>,
{
    type Output = T;
    type Error = E;

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::INLINE_COMPLETION)
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::value::<Self::Output>()
    }

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        Completion::Value(block_on_future(self.future))
    }
}

pub struct FutureSenderCatchUnwind<Fut> {
    future: Fut,
}

pub fn future_sender_catch_unwind<Fut>(future: Fut) -> FutureSenderCatchUnwind<Fut>
where
    Fut: Future,
{
    FutureSenderCatchUnwind { future }
}

impl<Fut, T> Sender for FutureSenderCatchUnwind<Fut>
where
    Fut: Future<Output = T>,
{
    type Output = T;
    type Error = PanicError;

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::INLINE_COMPLETION).merge(
            Env::with::<GetCompletionBehavior<SetError>>(CompletionBehavior::INLINE_COMPLETION),
        )
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::new([
            CompletionSignature::value::<Self::Output>(),
            CompletionSignature::error::<Self::Error>(),
        ])
    }

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        match catch_unwind_future(self.future) {
            Ok(value) => Completion::Value(value),
            Err(error) => Completion::Error(error),
        }
    }
}

pub struct TryFutureSender<Fut> {
    future: Fut,
}

pub fn try_future_sender<Fut, T, E>(future: Fut) -> TryFutureSender<Fut>
where
    Fut: Future<Output = Result<T, E>>,
{
    TryFutureSender { future }
}

impl<Fut, T, E> Sender for TryFutureSender<Fut>
where
    Fut: Future<Output = Result<T, E>>,
{
    type Output = T;
    type Error = E;

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::INLINE_COMPLETION).merge(
            Env::with::<GetCompletionBehavior<SetError>>(CompletionBehavior::INLINE_COMPLETION),
        )
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let error_signature = (TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
            .then_some(CompletionSignature::error::<Self::Error>());
        CompletionSignatures::new(
            std::iter::once(CompletionSignature::value::<Self::Output>()).chain(error_signature),
        )
    }

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        match block_on_future(self.future) {
            Ok(value) => Completion::Value(value),
            Err(error) => Completion::Error(error),
        }
    }
}

pub async fn await_sender<S>(sender: S) -> Completion<S::Output, S::Error>
where
    S: Sender,
{
    sender.submit_with_env(Env::new())
}

pub async fn await_sender_with_env<S>(sender: S, env: Env) -> Completion<S::Output, S::Error>
where
    S: Sender,
{
    sender.submit_with_env(env)
}

impl<F, Fut, T, E> Sender for Task<F, Fut, T, E>
where
    F: FnOnce(Env) -> Fut,
    Fut: Future<Output = Completion<T, E>>,
{
    type Output = T;
    type Error = E;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::for_sender::<Self>()
    }

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        block_on_future((self.factory)(env))
    }
}

impl<S> Sender for TaskFromSender<S>
where
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.sender.submit_with_env(env)
    }
}

pub struct Create<T, E, F> {
    start: F,
    _marker: PhantomData<fn() -> (T, E)>,
}

#[derive(Debug)]
pub struct CreateContext<T, E> {
    tx: Arc<Mutex<Option<mpsc::Sender<Completion<T, E>>>>>,
}

impl<T, E> Clone for CreateContext<T, E> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<T, E> CreateContext<T, E> {
    pub fn complete(&self, completion: Completion<T, E>) {
        if let Some(tx) = self.tx.lock().expect("create context poisoned").take() {
            let _ = tx.send(completion);
        }
    }

    pub fn set_value(&self, value: T) {
        self.complete(Completion::Value(value));
    }

    pub fn set_error(&self, error: E) {
        self.complete(Completion::Error(error));
    }

    pub fn set_stopped(&self) {
        self.complete(Completion::Stopped);
    }
}

pub fn create<T, E, F>(start: F) -> Create<T, E, F>
where
    F: FnOnce(CreateContext<T, E>),
{
    Create {
        start,
        _marker: PhantomData,
    }
}

impl<T, E, F> Sender for Create<T, E, F>
where
    F: FnOnce(CreateContext<T, E>),
{
    type Output = T;
    type Error = E;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        let (tx, rx) = mpsc::channel();
        let ctx = CreateContext {
            tx: Arc::new(Mutex::new(Some(tx))),
        };
        (self.start)(ctx.clone());
        drop(ctx);
        rx.recv().unwrap_or(Completion::Stopped)
    }
}

#[derive(Debug, Clone)]
pub struct JustError<E, T = ()> {
    error: E,
    _marker: PhantomData<fn() -> T>,
}

pub fn just_error<E>(error: E) -> JustError<E, ()> {
    JustError {
        error,
        _marker: PhantomData,
    }
}

pub fn just_error_as<T, E>(error: E) -> JustError<E, T> {
    JustError {
        error,
        _marker: PhantomData,
    }
}

impl<E, T> Sender for JustError<E, T> {
    type Output = T;
    type Error = E;

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetError>>(CompletionBehavior::INLINE_COMPLETION)
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::error::<E>()
    }

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        Completion::Error(self.error)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct JustStopped<T = (), E = Infallible> {
    _marker: PhantomData<fn() -> (T, E)>,
}

pub fn just_stopped<T, E>() -> JustStopped<T, E> {
    JustStopped {
        _marker: PhantomData,
    }
}

impl<T, E> Sender for JustStopped<T, E> {
    type Output = T;
    type Error = E;

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetStopped>>(CompletionBehavior::INLINE_COMPLETION)
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::stopped()
    }

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        Completion::Stopped
    }
}

pub struct AnySender<T, E> {
    env: Env,
    completion_signatures: CompletionSignatures,
    type_id: TypeId,
    type_name: &'static str,
    completion_signatures_with_env:
        Box<dyn Fn(&Env) -> CompletionSignatures + Send + Sync + 'static>,
    run: Box<dyn FnOnce(Env) -> Completion<T, E> + Send + 'static>,
}

impl<T, E> AnySender<T, E> {
    pub fn new<S>(sender: S) -> Self
    where
        S: Sender<Output = T, Error = E> + Send + 'static,
        T: 'static,
        E: 'static,
    {
        let env = sender.env();
        let completion_signatures = sender.completion_signatures();
        let sender = Arc::new(Mutex::new(Some(sender)));
        let signatures_sender = sender.clone();
        Self {
            env,
            completion_signatures,
            type_id: TypeId::of::<S>(),
            type_name: std::any::type_name::<S>(),
            completion_signatures_with_env: Box::new(move |env| {
                signatures_sender
                    .lock()
                    .expect("any sender erased sender poisoned")
                    .as_ref()
                    .map(|sender| sender.completion_signatures_with_env(env))
                    .unwrap_or_else(CompletionSignatures::stopped)
            }),
            run: Box::new(move |env| {
                sender
                    .lock()
                    .expect("any sender erased sender poisoned")
                    .take()
                    .expect("any sender submitted more than once")
                    .submit_with_env(env)
            }),
        }
    }

    pub fn type_id(&self) -> TypeId {
        self.type_id
    }

    pub fn type_name(&self) -> &'static str {
        self.type_name
    }

    pub fn is<S>(&self) -> bool
    where
        S: Sender<Output = T, Error = E> + 'static,
    {
        self.type_id == TypeId::of::<S>()
    }
}

impl<T, E> Sender for AnySender<T, E> {
    type Output = T;
    type Error = E;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.env.clone()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures.clone()
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        (self.completion_signatures_with_env)(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        (self.run)(env)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoroutineDisposition {
    Succeeded,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoroutineCleanupWhen {
    Always,
    Succeeded,
    Stopped,
    Failed,
}

struct CoroutineCleanup<'a, E> {
    when: CoroutineCleanupWhen,
    action: Box<dyn FnOnce() -> Completion<(), E> + 'a>,
}

pub struct CoroutineExitState<T> {
    value: Rc<RefCell<T>>,
}

impl<T> Clone for CoroutineExitState<T> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
        }
    }
}

impl<T> CoroutineExitState<T> {
    pub fn with_mut<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
        f(&mut *self.value.borrow_mut())
    }

    pub fn set(&self, value: T) {
        *self.value.borrow_mut() = value;
    }

    pub fn get(&self) -> T
    where
        T: Clone,
    {
        self.value.borrow().clone()
    }
}

pub struct CoroutineExitScope<'a, E> {
    cleanups: Vec<CoroutineCleanup<'a, E>>,
}

pub fn coroutine_exit_scope<E>() -> CoroutineExitScope<'static, E> {
    CoroutineExitScope::new()
}

impl<'a, E> Default for CoroutineExitScope<'a, E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a, E> CoroutineExitScope<'a, E> {
    pub fn new() -> Self {
        Self {
            cleanups: Vec::new(),
        }
    }

    pub fn at_exit<F>(&mut self, action: F)
    where
        F: FnOnce() -> Completion<(), E> + 'a,
    {
        self.push(CoroutineCleanupWhen::Always, action);
    }

    pub fn at_exit_sender<F, S>(&mut self, action: F)
    where
        F: FnOnce() -> S + 'a,
        S: Sender<Output = (), Error = E> + 'a,
    {
        self.push_sender(CoroutineCleanupWhen::Always, action);
    }

    pub fn at_exit_state<T, F>(&mut self, value: T, action: F) -> CoroutineExitState<T>
    where
        T: 'a,
        F: FnOnce(&mut T) -> Completion<(), E> + 'a,
    {
        self.push_state(CoroutineCleanupWhen::Always, value, action)
    }

    pub fn on_succeeded<F>(&mut self, action: F)
    where
        F: FnOnce() -> Completion<(), E> + 'a,
    {
        self.push(CoroutineCleanupWhen::Succeeded, action);
    }

    pub fn on_succeeded_sender<F, S>(&mut self, action: F)
    where
        F: FnOnce() -> S + 'a,
        S: Sender<Output = (), Error = E> + 'a,
    {
        self.push_sender(CoroutineCleanupWhen::Succeeded, action);
    }

    pub fn on_succeeded_state<T, F>(&mut self, value: T, action: F) -> CoroutineExitState<T>
    where
        T: 'a,
        F: FnOnce(&mut T) -> Completion<(), E> + 'a,
    {
        self.push_state(CoroutineCleanupWhen::Succeeded, value, action)
    }

    pub fn on_stopped<F>(&mut self, action: F)
    where
        F: FnOnce() -> Completion<(), E> + 'a,
    {
        self.push(CoroutineCleanupWhen::Stopped, action);
    }

    pub fn on_stopped_sender<F, S>(&mut self, action: F)
    where
        F: FnOnce() -> S + 'a,
        S: Sender<Output = (), Error = E> + 'a,
    {
        self.push_sender(CoroutineCleanupWhen::Stopped, action);
    }

    pub fn on_stopped_state<T, F>(&mut self, value: T, action: F) -> CoroutineExitState<T>
    where
        T: 'a,
        F: FnOnce(&mut T) -> Completion<(), E> + 'a,
    {
        self.push_state(CoroutineCleanupWhen::Stopped, value, action)
    }

    pub fn on_failed<F>(&mut self, action: F)
    where
        F: FnOnce() -> Completion<(), E> + 'a,
    {
        self.push(CoroutineCleanupWhen::Failed, action);
    }

    pub fn on_failed_sender<F, S>(&mut self, action: F)
    where
        F: FnOnce() -> S + 'a,
        S: Sender<Output = (), Error = E> + 'a,
    {
        self.push_sender(CoroutineCleanupWhen::Failed, action);
    }

    pub fn on_failed_state<T, F>(&mut self, value: T, action: F) -> CoroutineExitState<T>
    where
        T: 'a,
        F: FnOnce(&mut T) -> Completion<(), E> + 'a,
    {
        self.push_state(CoroutineCleanupWhen::Failed, value, action)
    }

    pub fn run<T, F>(mut self, body: F) -> Completion<T, E>
    where
        F: FnOnce(&mut Self) -> Completion<T, E>,
    {
        let completion = body(&mut self);
        let disposition = match &completion {
            Completion::Value(_) => CoroutineDisposition::Succeeded,
            Completion::Error(_) => CoroutineDisposition::Failed,
            Completion::Stopped => CoroutineDisposition::Stopped,
        };

        match self.run_cleanups(disposition) {
            Completion::Value(()) => completion,
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }

    pub fn run_strict<T, F>(mut self, body: F) -> Completion<T, E>
    where
        F: FnOnce(&mut Self) -> Completion<T, E>,
    {
        let completion = body(&mut self);
        let disposition = match &completion {
            Completion::Value(_) => CoroutineDisposition::Succeeded,
            Completion::Error(_) => CoroutineDisposition::Failed,
            Completion::Stopped => CoroutineDisposition::Stopped,
        };

        self.run_cleanups_strict(disposition);
        completion
    }

    pub fn run_catch_unwind<T, F>(mut self, body: F) -> Completion<T, E>
    where
        F: FnOnce(&mut Self) -> Completion<T, E>,
        E: From<PanicError>,
    {
        let completion = match panic::catch_unwind(AssertUnwindSafe(|| body(&mut self))) {
            Ok(completion) => completion,
            Err(payload) => {
                let error = E::from(PanicError::from_panic(payload));
                return match self.run_cleanups(CoroutineDisposition::Failed) {
                    Completion::Value(()) => Completion::Error(error),
                    Completion::Error(cleanup_error) => Completion::Error(cleanup_error),
                    Completion::Stopped => Completion::Stopped,
                };
            }
        };
        let disposition = match &completion {
            Completion::Value(_) => CoroutineDisposition::Succeeded,
            Completion::Error(_) => CoroutineDisposition::Failed,
            Completion::Stopped => CoroutineDisposition::Stopped,
        };

        match self.run_cleanups(disposition) {
            Completion::Value(()) => completion,
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }

    fn push<F>(&mut self, when: CoroutineCleanupWhen, action: F)
    where
        F: FnOnce() -> Completion<(), E> + 'a,
    {
        self.cleanups.push(CoroutineCleanup {
            when,
            action: Box::new(action),
        });
    }

    fn push_sender<F, S>(&mut self, when: CoroutineCleanupWhen, action: F)
    where
        F: FnOnce() -> S + 'a,
        S: Sender<Output = (), Error = E> + 'a,
    {
        self.push(when, move || action().submit());
    }

    fn push_state<T, F>(
        &mut self,
        when: CoroutineCleanupWhen,
        value: T,
        action: F,
    ) -> CoroutineExitState<T>
    where
        T: 'a,
        F: FnOnce(&mut T) -> Completion<(), E> + 'a,
    {
        let state = CoroutineExitState {
            value: Rc::new(RefCell::new(value)),
        };
        let cleanup_state = state.clone();
        self.push(when, move || action(&mut *cleanup_state.value.borrow_mut()));
        state
    }

    fn run_cleanups(&mut self, disposition: CoroutineDisposition) -> Completion<(), E> {
        let cleanups = std::mem::take(&mut self.cleanups);
        for cleanup in cleanups.into_iter().rev() {
            let should_run = match cleanup.when {
                CoroutineCleanupWhen::Always => true,
                CoroutineCleanupWhen::Succeeded => disposition == CoroutineDisposition::Succeeded,
                CoroutineCleanupWhen::Stopped => disposition == CoroutineDisposition::Stopped,
                CoroutineCleanupWhen::Failed => disposition == CoroutineDisposition::Failed,
            };

            if should_run {
                match (cleanup.action)() {
                    Completion::Value(()) => {}
                    Completion::Error(error) => return Completion::Error(error),
                    Completion::Stopped => return Completion::Stopped,
                }
            }
        }

        Completion::Value(())
    }

    fn run_cleanups_strict(&mut self, disposition: CoroutineDisposition) {
        let cleanups = std::mem::take(&mut self.cleanups);
        for cleanup in cleanups.into_iter().rev() {
            let should_run = match cleanup.when {
                CoroutineCleanupWhen::Always => true,
                CoroutineCleanupWhen::Succeeded => disposition == CoroutineDisposition::Succeeded,
                CoroutineCleanupWhen::Stopped => disposition == CoroutineDisposition::Stopped,
                CoroutineCleanupWhen::Failed => disposition == CoroutineDisposition::Failed,
            };

            if should_run {
                match (cleanup.action)() {
                    Completion::Value(()) => {}
                    Completion::Error(_) => {
                        panic!("coroutine exit cleanup completed with error in strict mode")
                    }
                    Completion::Stopped => {
                        panic!("coroutine exit cleanup completed stopped in strict mode")
                    }
                }
            }
        }
    }
}

pub trait SenderExt: Sender + Sized {
    fn apply_domain<D>(self, domain: D) -> D::Sender
    where
        D: SenderDomain<Self>,
    {
        apply_sender(domain, self)
    }

    fn then<F, U>(self, f: F) -> Then<Self, F>
    where
        F: FnOnce(Self::Output) -> U,
    {
        then(self, f)
    }

    fn then_on_completion<F, U>(self, f: F) -> ThenOnCompletion<Self, F>
    where
        F: FnOnce(Self::Output) -> U,
    {
        then_on_completion(self, f)
    }

    fn then_result<F, U, E2>(self, f: F) -> ThenResult<Self, F>
    where
        F: FnOnce(Self::Output) -> Result<U, E2>,
        Self::Error: Into<E2>,
    {
        then_result(self, f)
    }

    fn map_error<F, E2>(self, f: F) -> MapError<Self, F>
    where
        F: FnOnce(Self::Error) -> E2,
    {
        map_error(self, f)
    }

    fn upon_error<F>(self, f: F) -> UponError<Self, F>
    where
        F: FnOnce(Self::Error) -> Self::Output,
    {
        upon_error(self, f)
    }

    fn upon_stopped<F>(self, f: F) -> UponStopped<Self, F>
    where
        F: FnOnce() -> Self::Output,
    {
        upon_stopped(self, f)
    }

    fn let_value<F, Inner>(self, f: F) -> LetValue<Self, F>
    where
        F: FnOnce(Self::Output) -> Inner,
        Inner: Sender,
        Self::Error: Into<Inner::Error>,
    {
        let_value(self, f)
    }

    fn let_error<F, Inner>(self, f: F) -> LetError<Self, F>
    where
        F: FnOnce(Self::Error) -> Inner,
        Inner: Sender<Output = Self::Output>,
    {
        let_error(self, f)
    }

    fn let_stopped<F, Inner>(self, f: F) -> LetStopped<Self, F>
    where
        F: FnOnce() -> Inner,
        Inner: Sender<Output = Self::Output>,
        Self::Error: Into<Inner::Error>,
    {
        let_stopped(self, f)
    }

    fn bulk<F, R>(self, shape: usize, f: F) -> Bulk<Self, F, R>
    where
        F: FnMut(usize, &mut Self::Output) -> R + Send + 'static,
    {
        bulk(self, shape, f)
    }

    fn bulk_unchunked<F, R>(self, shape: usize, f: F) -> Bulk<Self, F, R>
    where
        F: FnMut(usize, &mut Self::Output) -> R + Send + 'static,
    {
        bulk_unchunked(self, shape, f)
    }

    fn bulk_with_policy<F, R>(
        self,
        policy: ExecutionPolicy,
        shape: usize,
        f: F,
    ) -> BulkWithPolicy<Self, F, R>
    where
        F: FnMut(usize, &mut Self::Output) -> R + Send + 'static,
    {
        bulk_with_policy(self, policy, shape, f)
    }

    fn bulk_unchunked_with_policy<F, R>(
        self,
        policy: ExecutionPolicy,
        shape: usize,
        f: F,
    ) -> BulkWithPolicy<Self, F, R>
    where
        F: FnMut(usize, &mut Self::Output) -> R + Send + 'static,
    {
        bulk_unchunked_with_policy(self, policy, shape, f)
    }

    fn bulk_chunked<F, R>(self, shape: usize, f: F) -> BulkChunked<Self, F, R>
    where
        F: FnMut(usize, usize, &mut Self::Output) -> R + Send + 'static,
    {
        bulk_chunked(self, shape, f)
    }

    fn bulk_chunked_with_policy<F, R>(
        self,
        policy: ExecutionPolicy,
        shape: usize,
        f: F,
    ) -> BulkChunkedWithPolicy<Self, F, R>
    where
        F: FnMut(usize, usize, &mut Self::Output) -> R + Send + 'static,
    {
        bulk_chunked_with_policy(self, policy, shape, f)
    }

    fn bulk_on<Sched, F, R>(self, scheduler: Sched, shape: usize, f: F) -> BulkOn<Sched, Self, F, R>
    where
        Sched: Scheduler,
        F: Fn(usize, &mut Self::Output) -> R + Send + Sync + 'static,
    {
        bulk_on(scheduler, self, shape, f)
    }

    fn bulk_unchunked_on<Sched, F, R>(
        self,
        scheduler: Sched,
        shape: usize,
        f: F,
    ) -> BulkOn<Sched, Self, F, R>
    where
        Sched: Scheduler,
        F: Fn(usize, &mut Self::Output) -> R + Send + Sync + 'static,
    {
        bulk_unchunked_on(scheduler, self, shape, f)
    }

    fn bulk_chunked_on<Sched, F, R>(
        self,
        scheduler: Sched,
        shape: usize,
        f: F,
    ) -> BulkChunkedOn<Sched, Self, F, R>
    where
        Sched: Scheduler,
        F: Fn(usize, usize, &mut Self::Output) -> R + Send + Sync + 'static,
    {
        bulk_chunked_on(scheduler, self, shape, f)
    }

    fn repeat_n(self, count: usize) -> RepeatNSender<Self>
    where
        Self: Clone + Sender<Output = ()>,
    {
        repeat_n_sender(self, count)
    }

    fn ignore_all_values(self) -> IgnoreAllValues<Self> {
        ignore_all_values(self)
    }

    fn materialize(self) -> Materialize<Self> {
        materialize(self)
    }

    fn finally<F>(self, cleanup: F) -> Finally<Self, F>
    where
        F: Sender<Output = (), Error = Self::Error>,
    {
        finally(self, cleanup)
    }

    fn fork_join<B>(self, branches: B) -> ForkJoin<Self, B>
    where
        B: ForkJoinBranches<Self::Output, Self::Error>,
        Self::Error: Into<B::Error>,
    {
        fork_join(self, branches)
    }

    fn write_env(self, env: Env) -> WriteEnv<Self> {
        write_env(self, env)
    }

    fn unless_stop_requested(self) -> UnlessStopRequested<Self> {
        unless_stop_requested(self)
    }

    fn stop_when(self, token: StopToken) -> StopWhen<Self> {
        stop_when(self, token)
    }

    fn continues_on<Sched>(self, scheduler: Sched) -> ContinuesOn<Sched, Self>
    where
        Sched: Scheduler,
    {
        continues_on(self, scheduler)
    }

    fn associate<T>(self, token: T) -> Associate<Self, T>
    where
        T: ScopeToken,
    {
        associate(self, token)
    }

    fn stopped_as_optional(self) -> StoppedAsOptional<Self> {
        stopped_as_optional(self)
    }

    fn stopped_as_error<E2>(self, error: E2) -> StoppedAsError<Self, E2>
    where
        Self::Error: Into<E2>,
        E2: Clone,
    {
        stopped_as_error(self, error)
    }

    fn into_tuple(self) -> IntoTuple<Self> {
        into_tuple(self)
    }

    fn into_variant(self) -> IntoVariant<Self> {
        into_variant(self)
    }

    fn split(self) -> Split<Self>
    where
        Self: Send + 'static,
        Self::Output: Clone + Send + 'static,
        Self::Error: Clone + Send + 'static,
    {
        split(self)
    }

    fn ensure_started(self) -> Split<Self>
    where
        Self: Send + 'static,
        Self::Output: Clone + Send + 'static,
        Self::Error: Clone + Send + 'static,
    {
        ensure_started(self)
    }

    fn nvtx_push<N>(self, name: N, log: NvtxLog) -> NvtxMark<Self>
    where
        N: Into<String>,
    {
        nvexec_nvtx_push(self, name, log)
    }

    fn nvtx_pop(self, log: NvtxLog) -> NvtxMark<Self> {
        nvexec_nvtx_pop(self, log)
    }

    fn nvtx_scoped<N, Inner>(self, name: N, inner: Inner, log: NvtxLog) -> NvtxScoped<Self, Inner>
    where
        N: Into<String>,
        Inner: Sender,
        Self::Error: Into<Inner::Error>,
    {
        nvexec_nvtx_scoped(self, name, inner, log)
    }

    fn boxed(self) -> AnySender<Self::Output, Self::Error>
    where
        Self: Send + 'static,
        Self::Output: 'static,
        Self::Error: 'static,
    {
        AnySender::new(self)
    }
}

impl<S> SenderExt for S where S: Sender {}

#[derive(Clone, Copy)]
pub struct ReadEnv<Q> {
    _marker: PhantomData<fn() -> Q>,
}

pub fn read_env<Q>() -> ReadEnv<Q>
where
    Q: Query,
{
    ReadEnv {
        _marker: PhantomData,
    }
}

pub fn get_stop_token() -> ReadEnv<GetStopToken> {
    read_env::<GetStopToken>()
}

pub fn get_allocator() -> ReadEnv<GetAllocator> {
    read_env::<GetAllocator>()
}

pub fn get_frame_allocator() -> ReadEnv<GetFrameAllocator> {
    read_env::<GetFrameAllocator>()
}

pub fn get_domain() -> ReadEnv<GetDomain> {
    read_env::<GetDomain>()
}

pub fn get_scheduler() -> ReadEnv<GetScheduler> {
    read_env::<GetScheduler>()
}

pub fn get_scheduler_as<E>() -> ReadEnv<GetScheduler<E>>
where
    E: Send + Sync + 'static,
{
    read_env::<GetScheduler<E>>()
}

pub fn get_delegation_scheduler() -> ReadEnv<GetDelegationScheduler> {
    read_env::<GetDelegationScheduler>()
}

pub fn get_delegation_scheduler_as<E>() -> ReadEnv<GetDelegationScheduler<E>>
where
    E: Send + Sync + 'static,
{
    read_env::<GetDelegationScheduler<E>>()
}

pub fn get_delegatee_scheduler() -> ReadEnv<GetDelegateeScheduler> {
    read_env::<GetDelegateeScheduler>()
}

pub fn get_delegatee_scheduler_as<E>() -> ReadEnv<GetDelegateeScheduler<E>>
where
    E: Send + Sync + 'static,
{
    read_env::<GetDelegateeScheduler<E>>()
}

impl<Q> Sender for ReadEnv<Q>
where
    Q: Query,
{
    type Output = Q::Value;
    type Error = EnvError;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        Env::with::<GetCompletionBehavior<SetValue>>(CompletionBehavior::INLINE_COMPLETION)
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::new([
            CompletionSignature::value::<Self::Output>(),
            CompletionSignature::error::<EnvError>(),
        ])
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match env.require::<Q>() {
            Ok(value) => Completion::Value(value),
            Err(error) => Completion::Error(error),
        }
    }
}

pub struct WriteEnv<S> {
    sender: S,
    env: Env,
}

pub struct ScopeAssociation {
    release: Option<Box<dyn FnOnce() + Send + 'static>>,
}

impl ScopeAssociation {
    pub fn new<F>(release: F) -> Self
    where
        F: FnOnce() + Send + 'static,
    {
        Self {
            release: Some(Box::new(release)),
        }
    }

    pub fn empty() -> Self {
        Self { release: None }
    }
}

impl Drop for ScopeAssociation {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

pub trait ScopeToken: Clone + Send + Sync + 'static {
    fn try_associate(&self) -> bool;

    fn association(&self) -> Option<ScopeAssociation> {
        self.try_associate().then(ScopeAssociation::empty)
    }

    fn stop_token(&self) -> Option<StopToken> {
        None
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NullToken;

impl ScopeToken for NullToken {
    fn try_associate(&self) -> bool {
        true
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ExpiredToken;

impl ScopeToken for ExpiredToken {
    fn try_associate(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Default)]
pub struct ManualScope {
    open: Arc<AtomicBool>,
}

impl ManualScope {
    pub fn new() -> Self {
        Self {
            open: Arc::new(AtomicBool::new(true)),
        }
    }

    pub fn token(&self) -> ManualScopeToken {
        ManualScopeToken {
            open: self.open.clone(),
        }
    }

    pub fn close(&self) {
        self.open.store(false, Ordering::SeqCst);
    }

    pub fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }
}

#[derive(Debug, Clone)]
pub struct ManualScopeToken {
    open: Arc<AtomicBool>,
}

impl ScopeToken for ManualScopeToken {
    fn try_associate(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }
}

struct CountingScopeInner {
    open: bool,
    in_flight: usize,
}

struct CountingScopeState {
    inner: Mutex<CountingScopeInner>,
    empty: Condvar,
    stop_source: InplaceStopSource,
}

impl Default for CountingScopeState {
    fn default() -> Self {
        Self {
            inner: Mutex::new(CountingScopeInner {
                open: true,
                in_flight: 0,
            }),
            empty: Condvar::new(),
            stop_source: InplaceStopSource::new(),
        }
    }
}

impl CountingScopeState {
    fn try_associate(self: &Arc<Self>) -> Option<ScopeAssociation> {
        let mut inner = self.inner.lock().expect("counting scope poisoned");
        if !inner.open || inner.in_flight >= CountingScope::MAX_ASSOCIATIONS {
            return None;
        }

        inner.in_flight += 1;
        let state = self.clone();
        Some(ScopeAssociation::new(move || state.disassociate()))
    }

    fn disassociate(&self) {
        let mut inner = self.inner.lock().expect("counting scope poisoned");
        inner.in_flight = inner.in_flight.saturating_sub(1);
        if inner.in_flight == 0 {
            self.empty.notify_all();
        }
    }

    fn close(&self) {
        let mut inner = self.inner.lock().expect("counting scope poisoned");
        inner.open = false;
        if inner.in_flight == 0 {
            self.empty.notify_all();
        }
    }

    fn wait_empty(&self) {
        let mut inner = self.inner.lock().expect("counting scope poisoned");
        while inner.in_flight != 0 {
            inner = self.empty.wait(inner).expect("counting scope poisoned");
        }
    }

    fn op_count(&self) -> usize {
        self.inner
            .lock()
            .expect("counting scope poisoned")
            .in_flight
    }

    fn is_open(&self) -> bool {
        self.inner.lock().expect("counting scope poisoned").open
    }
}

#[derive(Clone)]
pub struct CountingScope {
    state: Arc<CountingScopeState>,
}

pub type SimpleCountingScope = CountingScope;

impl Default for CountingScope {
    fn default() -> Self {
        Self {
            state: Arc::new(CountingScopeState::default()),
        }
    }
}

impl CountingScope {
    pub const MAX_ASSOCIATIONS: usize = usize::MAX / 2;

    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_token(&self) -> CountingScopeToken {
        CountingScopeToken {
            state: self.state.clone(),
        }
    }

    pub fn close(&self) {
        self.state.close();
    }

    pub fn request_stop(&self) {
        self.state.stop_source.request_stop();
    }

    pub fn is_open(&self) -> bool {
        self.state.is_open()
    }

    pub fn is_empty(&self) -> bool {
        self.op_count() == 0
    }

    pub fn op_count(&self) -> usize {
        self.state.op_count()
    }

    pub fn join(&self) -> CountingScopeJoin {
        CountingScopeJoin {
            state: self.state.clone(),
        }
    }
}

#[derive(Clone)]
pub struct CountingScopeToken {
    state: Arc<CountingScopeState>,
}

impl ScopeToken for CountingScopeToken {
    fn try_associate(&self) -> bool {
        self.state.is_open()
    }

    fn association(&self) -> Option<ScopeAssociation> {
        self.state.try_associate()
    }

    fn stop_token(&self) -> Option<StopToken> {
        Some(self.state.stop_source.token())
    }
}

pub struct CountingScopeJoin {
    state: Arc<CountingScopeState>,
}

impl Sender for CountingScopeJoin {
    type Output = ();
    type Error = Infallible;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, _env: Env) -> Completion<Self::Output, Self::Error> {
        self.state.wait_empty();
        Completion::Value(())
    }
}

pub struct Associate<S, T> {
    sender: Option<S>,
    token: T,
    association: Option<ScopeAssociation>,
}

pub fn associate<S, T>(sender: S, token: T) -> Associate<S, T>
where
    S: Sender,
    T: ScopeToken,
{
    let association = token.association();
    let sender = association.is_some().then_some(sender);
    Associate {
        sender,
        token,
        association,
    }
}

impl<S, T> Clone for Associate<S, T>
where
    S: Sender + Clone,
    T: ScopeToken,
{
    fn clone(&self) -> Self {
        let (sender, association) = match &self.sender {
            Some(sender) => match self.token.association() {
                Some(association) => (Some(sender.clone()), Some(association)),
                None => (None, None),
            },
            None => (None, None),
        };
        Self {
            sender,
            token: self.token.clone(),
            association,
        }
    }
}

impl<S, T> Sender for Associate<S, T>
where
    S: Sender,
    T: ScopeToken,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let Some(sender) = &self.sender else {
            return CompletionSignatures::stopped();
        };

        let env = match self.token.stop_token() {
            Some(scope_token) => {
                let parent = env.query::<GetStopToken>().unwrap_or_default();
                env.clone()
                    .merge(Env::with::<GetStopToken>(parent.join(scope_token)))
            }
            None => env.clone(),
        };

        sender
            .completion_signatures_with_env(&env)
            .union(&CompletionSignatures::stopped())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let Self {
            sender,
            token,
            association,
        } = self;
        match sender {
            Some(sender) => {
                let _association = association;
                let env = match token.stop_token() {
                    Some(scope_token) => {
                        let parent = env.query::<GetStopToken>().unwrap_or_default();
                        env.merge(Env::with::<GetStopToken>(parent.join(scope_token)))
                    }
                    None => env,
                };
                sender.submit_with_env(env)
            }
            None => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct UnlessStopRequested<S> {
    sender: S,
}

pub fn unless_stop_requested<S>(sender: S) -> UnlessStopRequested<S>
where
    S: Sender,
{
    UnlessStopRequested { sender }
}

pub struct StopWhen<S> {
    sender: S,
    token: StopToken,
}

pub fn stop_when<S>(sender: S, token: StopToken) -> StopWhen<S>
where
    S: Sender,
{
    StopWhen { sender, token }
}

impl<S> Sender for StopWhen<S>
where
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        let env = self.sender.env();
        let parent = env.query::<GetStopToken>().unwrap_or_default();
        let token = parent.join(self.token.clone());
        env.merge(Env::with::<GetStopToken>(token))
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let parent = env.query::<GetStopToken>().unwrap_or_default();
        let token = parent.join(self.token.clone());
        let child_env = env.clone().merge(Env::with::<GetStopToken>(token));
        self.sender.completion_signatures_with_env(&child_env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let parent = env.query::<GetStopToken>().unwrap_or_default();
        let token = parent.join(self.token);
        self.sender
            .submit_with_env(env.merge(Env::with::<GetStopToken>(token)))
    }
}

impl<S> Sender for UnlessStopRequested<S>
where
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_possible()
        {
            child.union(&CompletionSignatures::stopped())
        } else {
            child
        }
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            Completion::Stopped
        } else {
            self.sender.submit_with_env(env)
        }
    }
}

pub fn write_env<S>(sender: S, env: Env) -> WriteEnv<S>
where
    S: Sender,
{
    WriteEnv { sender, env }
}

impl<S> Sender for WriteEnv<S>
where
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env().merge(self.env.clone())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child_env = env.clone().merge(self.env.clone());
        self.sender.completion_signatures_with_env(&child_env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.sender.submit_with_env(env.merge(self.env))
    }
}

#[derive(Clone)]
pub struct Then<S, F> {
    sender: S,
    f: F,
}

pub fn then<S, F, U>(sender: S, f: F) -> Then<S, F>
where
    S: Sender,
    F: FnOnce(S::Output) -> U,
{
    Then { sender, f }
}

impl<S, F, U> Sender for Then<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce(S::Output) -> U,
    U: 'static,
{
    type Output = U;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => {
                run_in_completion_context(context, || Completion::Value((self.f)(value)))
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct ThenOnCompletion<S, F> {
    sender: S,
    f: F,
}

pub fn then_on_completion<S, F, U>(sender: S, f: F) -> ThenOnCompletion<S, F>
where
    S: Sender,
    F: FnOnce(S::Output) -> U,
{
    ThenOnCompletion { sender, f }
}

impl<S, F, U> Sender for ThenOnCompletion<S, F>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnOnce(S::Output) -> U + Send + 'static,
    U: Send + 'static,
{
    type Output = U;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let completion_scheduler = self
            .sender
            .env()
            .query::<GetCompletionScheduler<S::Error>>();
        let Self { sender, f } = self;

        match sender.submit_with_env(env) {
            Completion::Value(value) => match completion_scheduler {
                Some(scheduler) => match scheduler.schedule_completion() {
                    Completion::Value(()) => {
                        Completion::Value(scheduler.spawn(move || f(value)).join())
                    }
                    Completion::Error(error) => Completion::Error(error),
                    Completion::Stopped => Completion::Stopped,
                },
                None => Completion::Value(f(value)),
            },
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct Retry<S> {
    sender: S,
    attempts: usize,
}

pub fn retry<S>(sender: S) -> Retry<S>
where
    S: Sender + Clone,
{
    retry_n(sender, usize::MAX)
}

pub fn retry_n<S>(sender: S, attempts: usize) -> Retry<S>
where
    S: Sender + Clone,
{
    Retry {
        sender,
        attempts: attempts.max(1),
    }
}

impl<S> Sender for Retry<S>
where
    S: Sender + Clone,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let mut remaining = self.attempts;
        loop {
            let completion = self.sender.clone().submit_with_env(env.clone());
            match completion {
                Completion::Error(error) if remaining > 1 => {
                    remaining -= 1;
                    drop(error);
                }
                other => return other,
            }
        }
    }
}

pub struct RetryWith<F> {
    factory: F,
    attempts: usize,
}

pub fn retry_with<F, S>(factory: F) -> RetryWith<F>
where
    F: FnMut() -> S,
    S: Sender,
{
    retry_n_with(usize::MAX, factory)
}

pub fn retry_n_with<F, S>(attempts: usize, factory: F) -> RetryWith<F>
where
    F: FnMut() -> S,
    S: Sender,
{
    RetryWith {
        factory,
        attempts: attempts.max(1),
    }
}

impl<F, S> Sender for RetryWith<F>
where
    F: FnMut() -> S,
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let mut factory = self.factory;
        for attempt in 1..=self.attempts {
            match factory().submit_with_env(env.clone()) {
                Completion::Error(error) if attempt < self.attempts => drop(error),
                other => return other,
            }
        }
        unreachable!("attempts is always at least one")
    }
}

pub struct ThenResult<S, F> {
    sender: S,
    f: F,
}

pub fn then_result<S, F, U, E2>(sender: S, f: F) -> ThenResult<S, F>
where
    S: Sender,
    F: FnOnce(S::Output) -> Result<U, E2>,
    S::Error: Into<E2>,
{
    ThenResult { sender, f }
}

impl<S, F, U, E2> Sender for ThenResult<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce(S::Output) -> Result<U, E2>,
    S::Error: Into<E2>,
    U: 'static,
    E2: 'static,
{
    type Output = U;
    type Error = E2;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let has_child_value = child.count(CompletionDisposition::Value) != 0;
        let result_value = has_child_value.then_some(CompletionSignature::value::<Self::Output>());
        let result_error = (has_child_value || child.count(CompletionDisposition::Error) != 0)
            .then_some(CompletionSignature::error::<Self::Error>());

        CompletionSignatures::new(
            child
                .signatures()
                .iter()
                .copied()
                .filter(|signature| {
                    !matches!(
                        signature.disposition(),
                        CompletionDisposition::Value | CompletionDisposition::Error
                    )
                })
                .chain(result_value)
                .chain(result_error),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => {
                run_in_completion_context(context, || match (self.f)(value) {
                    Ok(value) => Completion::Value(value),
                    Err(error) => Completion::Error(error),
                })
            }
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct MapError<S, F> {
    sender: S,
    f: F,
}

pub fn map_error<S, F, E2>(sender: S, f: F) -> MapError<S, F>
where
    S: Sender,
    F: FnOnce(S::Error) -> E2,
{
    MapError { sender, f }
}

impl<S, F, E2> Sender for MapError<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce(S::Error) -> E2,
    E2: 'static,
{
    type Output = S::Output;
    type Error = E2;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_errors_to::<Self::Error>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => {
                run_in_completion_context(context, || Completion::Error((self.f)(error)))
            }
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct UponError<S, F> {
    sender: S,
    f: F,
}

pub fn upon_error<S, F>(sender: S, f: F) -> UponError<S, F>
where
    S: Sender,
    F: FnOnce(S::Error) -> S::Output,
{
    UponError { sender, f }
}

impl<S, F> Sender for UponError<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce(S::Error) -> S::Output,
{
    type Output = S::Output;
    type Error = Infallible;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let recovered_value = (child.count(CompletionDisposition::Value) != 0
            || child.count(CompletionDisposition::Error) != 0)
            .then_some(CompletionSignature::value::<Self::Output>());

        CompletionSignatures::new(
            child
                .signatures()
                .iter()
                .copied()
                .filter(|signature| {
                    !matches!(
                        signature.disposition(),
                        CompletionDisposition::Value | CompletionDisposition::Error
                    )
                })
                .chain(recovered_value),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => {
                run_in_completion_context(context, || Completion::Value((self.f)(error)))
            }
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct UponStopped<S, F> {
    sender: S,
    f: F,
}

pub fn upon_stopped<S, F>(sender: S, f: F) -> UponStopped<S, F>
where
    S: Sender,
    F: FnOnce() -> S::Output,
{
    UponStopped { sender, f }
}

impl<S, F> Sender for UponStopped<S, F>
where
    S: Sender,
    F: FnOnce() -> S::Output,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures();
        let recovery_value = child
            .sends_stopped()
            .then_some(CompletionSignature::value::<Self::Output>());

        CompletionSignatures::new(
            child
                .signatures()
                .iter()
                .copied()
                .filter(|signature| signature.disposition() != CompletionDisposition::Stopped)
                .chain(recovery_value),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => {
                run_in_completion_context(context, || Completion::Value((self.f)()))
            }
        }
    }
}

pub struct LetValue<S, F> {
    sender: S,
    f: F,
}

pub fn let_value<S, F, Inner>(sender: S, f: F) -> LetValue<S, F>
where
    S: Sender,
    F: FnOnce(S::Output) -> Inner,
    Inner: Sender,
    S::Error: Into<Inner::Error>,
{
    LetValue { sender, f }
}

impl<S, F, Inner> Sender for LetValue<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce(S::Output) -> Inner,
    Inner: Sender,
    Inner::Output: 'static,
    Inner::Error: 'static,
    S::Error: Into<Inner::Error>,
{
    type Output = Inner::Output;
    type Error = Inner::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let mut output =
            child.filter(|signature| signature.disposition() != CompletionDisposition::Value);

        if child.count(CompletionDisposition::Value) != 0 {
            output = output.union(&CompletionSignatures::for_sender::<Inner>());
        }
        output.transform_errors_to::<Self::Error>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env.clone()) {
            Completion::Value(value) => {
                run_in_completion_context(context, || (self.f)(value).submit_with_env(env))
            }
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct LetError<S, F> {
    sender: S,
    f: F,
}

pub fn let_error<S, F, Inner>(sender: S, f: F) -> LetError<S, F>
where
    S: Sender,
    F: FnOnce(S::Error) -> Inner,
    Inner: Sender<Output = S::Output>,
{
    LetError { sender, f }
}

impl<S, F, Inner> Sender for LetError<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce(S::Error) -> Inner,
    Inner: Sender<Output = S::Output>,
    Inner::Error: 'static,
{
    type Output = S::Output;
    type Error = Inner::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let mut output =
            child.filter(|signature| signature.disposition() != CompletionDisposition::Error);

        if child.count(CompletionDisposition::Error) != 0 {
            output = output.union(&CompletionSignatures::for_sender::<Inner>());
        }
        output
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env.clone()) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => {
                run_in_completion_context(context, || (self.f)(error).submit_with_env(env))
            }
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct LetStopped<S, F> {
    sender: S,
    f: F,
}

pub fn let_stopped<S, F, Inner>(sender: S, f: F) -> LetStopped<S, F>
where
    S: Sender,
    F: FnOnce() -> Inner,
    Inner: Sender<Output = S::Output>,
    S::Error: Into<Inner::Error>,
{
    LetStopped { sender, f }
}

impl<S, F, Inner> Sender for LetStopped<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce() -> Inner,
    Inner: Sender<Output = S::Output>,
    Inner::Error: 'static,
    S::Error: Into<Inner::Error>,
{
    type Output = S::Output;
    type Error = Inner::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let mut output =
            child.filter(|signature| signature.disposition() != CompletionDisposition::Stopped);

        if child.sends_stopped() {
            output = output.union(&CompletionSignatures::for_sender::<Inner>());
        }
        output.transform_errors_to::<Self::Error>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let context = self.sender.env().query::<GetCompletionExecutionContext>();
        match self.sender.submit_with_env(env.clone()) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => {
                run_in_completion_context(context, || (self.f)().submit_with_env(env))
            }
        }
    }
}

pub struct Bulk<S, F, R = ()> {
    sender: S,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

pub fn bulk<S, F, R>(sender: S, shape: usize, f: F) -> Bulk<S, F, R>
where
    S: Sender,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    Bulk {
        sender,
        shape,
        f,
        _return: PhantomData,
    }
}

pub fn bulk_unchunked<S, F, R>(sender: S, shape: usize, f: F) -> Bulk<S, F, R>
where
    S: Sender,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    bulk(sender, shape, f)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionPolicy {
    Seq,
    Unseq,
    Par,
    ParUnseq,
}

impl ExecutionPolicy {
    pub fn may_parallelize(self) -> bool {
        matches!(self, Self::Par | Self::ParUnseq)
    }

    fn chunk_count(self, shape: usize) -> usize {
        if shape == 0 {
            0
        } else if self.may_parallelize() {
            thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1)
                .min(shape)
                .max(1)
        } else {
            1
        }
    }
}

fn chunk_bounds(shape: usize, chunks: usize, chunk: usize) -> (usize, usize) {
    let base = shape / chunks;
    let remainder = shape % chunks;
    let begin = chunk * base + chunk.min(remainder);
    let len = base + usize::from(chunk < remainder);
    (begin, begin + len)
}

pub struct BulkWithPolicy<S, F, R = ()> {
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

pub fn bulk_with_policy<S, F, R>(
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
) -> BulkWithPolicy<S, F, R>
where
    S: Sender,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    BulkWithPolicy {
        sender,
        policy,
        shape,
        f,
        _return: PhantomData,
    }
}

pub fn bulk_unchunked_with_policy<S, F, R>(
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
) -> BulkWithPolicy<S, F, R>
where
    S: Sender,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    bulk_with_policy(sender, policy, shape, f)
}

impl<S, F, R> Sender for BulkWithPolicy<S, F, R>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler = env.query::<GetStartScheduler<S::Error>>();
        let scheduler_signatures = scheduler
            .as_ref()
            .and_then(|scheduler| (self.shape != 0).then(|| scheduler.completion_signatures()));
        let stop_possible_before_work = scheduler.is_some()
            && env
                .query::<GetStopToken>()
                .unwrap_or_default()
                .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if let Some(scheduler) = env.query::<GetStartScheduler<S::Error>>() {
            return submit_bulk_with_policy_scheduler(
                scheduler,
                self.sender,
                self.policy,
                self.shape,
                self.f,
                env,
            );
        }

        match self.sender.submit_with_env(env) {
            Completion::Value(mut value) => {
                let mut f = self.f;
                for index in 0..self.shape {
                    f(index, &mut value);
                }
                Completion::Value(value)
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct BulkChunkedWithPolicy<S, F, R = ()> {
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

pub fn bulk_chunked_with_policy<S, F, R>(
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
) -> BulkChunkedWithPolicy<S, F, R>
where
    S: Sender,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    BulkChunkedWithPolicy {
        sender,
        policy,
        shape,
        f,
        _return: PhantomData,
    }
}

impl<S, F, R> Sender for BulkChunkedWithPolicy<S, F, R>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler = env.query::<GetStartScheduler<S::Error>>();
        let scheduler_signatures = scheduler
            .as_ref()
            .and_then(|scheduler| (self.shape != 0).then(|| scheduler.completion_signatures()));
        let stop_possible_before_work = scheduler.is_some()
            && env
                .query::<GetStopToken>()
                .unwrap_or_default()
                .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if let Some(scheduler) = env.query::<GetStartScheduler<S::Error>>() {
            return submit_bulk_chunked_with_policy_scheduler(
                scheduler,
                self.sender,
                self.policy,
                self.shape,
                self.f,
                env,
            );
        }

        match self.sender.submit_with_env(env) {
            Completion::Value(mut value) => {
                let mut f = self.f;
                let chunks = self.policy.chunk_count(self.shape);
                if chunks != 0 {
                    for chunk in 0..chunks {
                        let (begin, end) = chunk_bounds(self.shape, chunks, chunk);
                        f(begin, end, &mut value);
                    }
                }
                Completion::Value(value)
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

fn completion_signatures_after_scheduled_value_work<T, E>(
    child: CompletionSignatures,
    scheduler: Option<CompletionSignatures>,
    stop_possible_before_work: bool,
) -> CompletionSignatures
where
    T: 'static,
    E: 'static,
{
    let child_sends_value = child.count(CompletionDisposition::Value) != 0;
    let mut output =
        child.filter(|signature| signature.disposition() != CompletionDisposition::Value);

    match scheduler {
        Some(scheduler) if child_sends_value => {
            if scheduler.count(CompletionDisposition::Value) != 0 {
                output = output.union(&CompletionSignatures::value::<T>());
            }
            if scheduler.count(CompletionDisposition::Error) != 0
                && TypeId::of::<E>() != TypeId::of::<Infallible>()
            {
                output = output.union(&CompletionSignatures::error::<E>());
            }
            if scheduler.sends_stopped() {
                output = output.union(&CompletionSignatures::stopped());
            }
        }
        None if child_sends_value => {
            output = output.union(&CompletionSignatures::value::<T>());
        }
        _ => {}
    }

    if stop_possible_before_work {
        output = output.union(&CompletionSignatures::stopped());
    }
    output
}

impl<S, F, R> Sender for Bulk<S, F, R>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler = env.query::<GetStartScheduler<S::Error>>();
        let scheduler_signatures = scheduler
            .as_ref()
            .and_then(|scheduler| (self.shape != 0).then(|| scheduler.completion_signatures()));
        let stop_possible_before_work = scheduler.is_some()
            && env
                .query::<GetStopToken>()
                .unwrap_or_default()
                .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if let Some(scheduler) = env.query::<GetStartScheduler<S::Error>>() {
            return submit_bulk_with_scheduler(scheduler, self.sender, self.shape, self.f, env);
        }

        match self.sender.submit_with_env(env) {
            Completion::Value(mut value) => {
                let mut f = self.f;
                for index in 0..self.shape {
                    f(index, &mut value);
                }
                Completion::Value(value)
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct BulkChunked<S, F, R = ()> {
    sender: S,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

pub fn bulk_chunked<S, F, R>(sender: S, shape: usize, f: F) -> BulkChunked<S, F, R>
where
    S: Sender,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    BulkChunked {
        sender,
        shape,
        f,
        _return: PhantomData,
    }
}

impl<S, F, R> Sender for BulkChunked<S, F, R>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler = env.query::<GetStartScheduler<S::Error>>();
        let scheduler_signatures = scheduler
            .as_ref()
            .and_then(|scheduler| (self.shape != 0).then(|| scheduler.completion_signatures()));
        let stop_possible_before_work = scheduler.is_some()
            && env
                .query::<GetStopToken>()
                .unwrap_or_default()
                .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if let Some(scheduler) = env.query::<GetStartScheduler<S::Error>>() {
            return submit_bulk_chunked_with_scheduler(
                scheduler,
                self.sender,
                self.shape,
                self.f,
                env,
            );
        }

        match self.sender.submit_with_env(env) {
            Completion::Value(mut value) => {
                let mut f = self.f;
                if self.shape != 0 {
                    let chunks = thread::available_parallelism()
                        .map(usize::from)
                        .unwrap_or(1)
                        .min(self.shape)
                        .max(1);
                    let chunk_size = self.shape.div_ceil(chunks);
                    let mut begin = 0;
                    while begin < self.shape {
                        let end = (begin + chunk_size).min(self.shape);
                        f(begin, end, &mut value);
                        begin = end;
                    }
                }
                Completion::Value(value)
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

fn submit_bulk_with_scheduler<S, F, R>(
    scheduler: AnyScheduler<S::Error>,
    sender: S,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };
    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let mut handles = Vec::with_capacity(shape);

    for index in 0..shape {
        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let value = value.clone();
                let f = f.clone();
                handles.push(scheduler.spawn(move || {
                    let mut value = value.lock().expect("bulk value poisoned");
                    let mut f = f.lock().expect("bulk function poisoned");
                    f(index, &mut value);
                }));
            }
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => Completion::Value(value.into_inner().expect("bulk value poisoned")),
        Err(_) => panic!("bulk value still shared after all tasks completed"),
    }
}

fn submit_bulk_chunked_with_scheduler<S, F, R>(
    scheduler: AnyScheduler<S::Error>,
    sender: S,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };
    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let mut handles = Vec::new();

    if shape != 0 {
        let chunks = thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .min(shape)
            .max(1);
        let chunk_size = shape.div_ceil(chunks);
        let mut begin = 0;
        while begin < shape {
            let end = (begin + chunk_size).min(shape);
            match scheduler.schedule_completion() {
                Completion::Value(()) => {
                    let value = value.clone();
                    let f = f.clone();
                    handles.push(scheduler.spawn(move || {
                        let mut value = value.lock().expect("bulk_chunked value poisoned");
                        let mut f = f.lock().expect("bulk_chunked function poisoned");
                        f(begin, end, &mut value);
                    }));
                }
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
            begin = end;
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => Completion::Value(value.into_inner().expect("bulk_chunked value poisoned")),
        Err(_) => panic!("bulk_chunked value still shared after all tasks completed"),
    }
}

fn submit_bulk_with_policy_scheduler<S, F, R>(
    scheduler: AnyScheduler<S::Error>,
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };

    if shape == 0 {
        return Completion::Value(value);
    }

    if !policy.may_parallelize() {
        return match scheduler.schedule_completion() {
            Completion::Value(()) => Completion::Value(
                scheduler
                    .spawn(move || {
                        let mut value = value;
                        let mut f = f;
                        for index in 0..shape {
                            f(index, &mut value);
                        }
                        value
                    })
                    .join(),
            ),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        };
    }

    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let mut handles = Vec::with_capacity(shape);

    for index in 0..shape {
        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let value = value.clone();
                let f = f.clone();
                handles.push(scheduler.spawn(move || {
                    let mut value = value.lock().expect("policy bulk value poisoned");
                    let mut f = f.lock().expect("policy bulk function poisoned");
                    f(index, &mut value);
                }));
            }
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => Completion::Value(value.into_inner().expect("policy bulk value poisoned")),
        Err(_) => panic!("policy bulk value still shared after all tasks completed"),
    }
}

fn submit_bulk_chunked_with_policy_scheduler<S, F, R>(
    scheduler: AnyScheduler<S::Error>,
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };

    if shape == 0 {
        return Completion::Value(value);
    }

    if !policy.may_parallelize() {
        return match scheduler.schedule_completion() {
            Completion::Value(()) => Completion::Value(
                scheduler
                    .spawn(move || {
                        let mut value = value;
                        let mut f = f;
                        f(0, shape, &mut value);
                        value
                    })
                    .join(),
            ),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        };
    }

    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let chunks = policy.chunk_count(shape);
    let mut handles = Vec::with_capacity(chunks);

    for chunk in 0..chunks {
        let (begin, end) = chunk_bounds(shape, chunks, chunk);
        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let value = value.clone();
                let f = f.clone();
                handles.push(scheduler.spawn(move || {
                    let mut value = value.lock().expect("policy bulk_chunked value poisoned");
                    let mut f = f.lock().expect("policy bulk_chunked function poisoned");
                    f(begin, end, &mut value);
                }));
            }
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => Completion::Value(
            value
                .into_inner()
                .expect("policy bulk_chunked value poisoned"),
        ),
        Err(_) => panic!("policy bulk_chunked value still shared after all tasks completed"),
    }
}

fn submit_bulk_with_typed_scheduler<Sched, S, F, R>(
    scheduler: Sched,
    sender: S,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error>,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };
    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let mut handles = Vec::with_capacity(shape);

    for index in 0..shape {
        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let value = value.clone();
                let f = f.clone();
                handles.push(scheduler.spawn(move || {
                    let mut value = value.lock().expect("task bulk value poisoned");
                    let mut f = f.lock().expect("task bulk function poisoned");
                    f(index, &mut value);
                }));
            }
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => Completion::Value(value.into_inner().expect("task bulk value poisoned")),
        Err(_) => panic!("task bulk value still shared after all tasks completed"),
    }
}

fn submit_bulk_chunked_with_typed_scheduler<Sched, S, F, R>(
    scheduler: Sched,
    sender: S,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error>,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };
    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let mut handles = Vec::new();

    if shape != 0 {
        let chunks = thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .min(shape)
            .max(1);
        let chunk_size = shape.div_ceil(chunks);
        let mut begin = 0;
        while begin < shape {
            let end = (begin + chunk_size).min(shape);
            match scheduler.schedule_completion() {
                Completion::Value(()) => {
                    let value = value.clone();
                    let f = f.clone();
                    handles.push(scheduler.spawn(move || {
                        let mut value = value.lock().expect("task bulk_chunked value poisoned");
                        let mut f = f.lock().expect("task bulk_chunked function poisoned");
                        f(begin, end, &mut value);
                    }));
                }
                Completion::Error(error) => return Completion::Error(error.into()),
                Completion::Stopped => return Completion::Stopped,
            }
            begin = end;
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => Completion::Value(
            value
                .into_inner()
                .expect("task bulk_chunked value poisoned"),
        ),
        Err(_) => panic!("task bulk_chunked value still shared after all tasks completed"),
    }
}

fn submit_bulk_with_policy_typed_scheduler<Sched, S, F, R>(
    scheduler: Sched,
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error>,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };

    if shape == 0 {
        return Completion::Value(value);
    }

    if !policy.may_parallelize() {
        return match scheduler.schedule_completion() {
            Completion::Value(()) => Completion::Value(
                scheduler
                    .spawn(move || {
                        let mut value = value;
                        let mut f = f;
                        for index in 0..shape {
                            f(index, &mut value);
                        }
                        value
                    })
                    .join(),
            ),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        };
    }

    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let mut handles = Vec::with_capacity(shape);

    for index in 0..shape {
        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let value = value.clone();
                let f = f.clone();
                handles.push(scheduler.spawn(move || {
                    let mut value = value.lock().expect("task policy bulk value poisoned");
                    let mut f = f.lock().expect("task policy bulk function poisoned");
                    f(index, &mut value);
                }));
            }
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => {
            Completion::Value(value.into_inner().expect("task policy bulk value poisoned"))
        }
        Err(_) => panic!("task policy bulk value still shared after all tasks completed"),
    }
}

fn submit_bulk_chunked_with_policy_typed_scheduler<Sched, S, F, R>(
    scheduler: Sched,
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    env: Env,
) -> Completion<S::Output, S::Error>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error>,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    if env
        .query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
    {
        return Completion::Stopped;
    }

    let value = match sender.submit_with_env(env) {
        Completion::Value(value) => value,
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    };

    if shape == 0 {
        return Completion::Value(value);
    }

    if !policy.may_parallelize() {
        return match scheduler.schedule_completion() {
            Completion::Value(()) => Completion::Value(
                scheduler
                    .spawn(move || {
                        let mut value = value;
                        let mut f = f;
                        f(0, shape, &mut value);
                        value
                    })
                    .join(),
            ),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        };
    }

    let value = Arc::new(Mutex::new(value));
    let f = Arc::new(Mutex::new(f));
    let chunks = policy.chunk_count(shape);
    let mut handles = Vec::with_capacity(chunks);

    for chunk in 0..chunks {
        let (begin, end) = chunk_bounds(shape, chunks, chunk);
        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let value = value.clone();
                let f = f.clone();
                handles.push(scheduler.spawn(move || {
                    let mut value = value
                        .lock()
                        .expect("task policy bulk_chunked value poisoned");
                    let mut f = f
                        .lock()
                        .expect("task policy bulk_chunked function poisoned");
                    f(begin, end, &mut value);
                }));
            }
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    for handle in handles {
        handle.join();
    }

    match Arc::try_unwrap(value) {
        Ok(value) => Completion::Value(
            value
                .into_inner()
                .expect("task policy bulk_chunked value poisoned"),
        ),
        Err(_) => panic!("task policy bulk_chunked value still shared after all tasks completed"),
    }
}

pub struct TaskSchedulerBulk<Sched, S, F, R = ()> {
    scheduler: TaskScheduler<Sched>,
    sender: S,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

impl<Sched, S, F, R> SenderDomain<Bulk<S, F, R>> for TaskScheduler<Sched>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    type Sender = TaskSchedulerBulk<Sched, S, F, R>;

    fn apply_sender(self, sender: Bulk<S, F, R>) -> Self::Sender {
        TaskSchedulerBulk {
            scheduler: self,
            sender: sender.sender,
            shape: sender.shape,
            f: sender.f,
            _return: PhantomData,
        }
    }
}

impl<Sched, S, F, R> Sender for TaskSchedulerBulk<Sched, S, F, R>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender
            .env()
            .merge(self.scheduler.completion_env())
            .merge(Env::with::<GetStartScheduler<Sched::Error>>(
                self.scheduler.erase(),
            ))
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler_signatures =
            (self.shape != 0).then(|| self.scheduler.completion_signatures());
        let stop_possible_before_work = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        submit_bulk_with_typed_scheduler(self.scheduler, self.sender, self.shape, self.f, env)
    }
}

pub struct TaskSchedulerBulkChunked<Sched, S, F, R = ()> {
    scheduler: TaskScheduler<Sched>,
    sender: S,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

impl<Sched, S, F, R> SenderDomain<BulkChunked<S, F, R>> for TaskScheduler<Sched>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    type Sender = TaskSchedulerBulkChunked<Sched, S, F, R>;

    fn apply_sender(self, sender: BulkChunked<S, F, R>) -> Self::Sender {
        TaskSchedulerBulkChunked {
            scheduler: self,
            sender: sender.sender,
            shape: sender.shape,
            f: sender.f,
            _return: PhantomData,
        }
    }
}

impl<Sched, S, F, R> Sender for TaskSchedulerBulkChunked<Sched, S, F, R>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender
            .env()
            .merge(self.scheduler.completion_env())
            .merge(Env::with::<GetStartScheduler<Sched::Error>>(
                self.scheduler.erase(),
            ))
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler_signatures =
            (self.shape != 0).then(|| self.scheduler.completion_signatures());
        let stop_possible_before_work = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        submit_bulk_chunked_with_typed_scheduler(
            self.scheduler,
            self.sender,
            self.shape,
            self.f,
            env,
        )
    }
}

pub struct TaskSchedulerBulkWithPolicy<Sched, S, F, R = ()> {
    scheduler: TaskScheduler<Sched>,
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

impl<Sched, S, F, R> SenderDomain<BulkWithPolicy<S, F, R>> for TaskScheduler<Sched>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    type Sender = TaskSchedulerBulkWithPolicy<Sched, S, F, R>;

    fn apply_sender(self, sender: BulkWithPolicy<S, F, R>) -> Self::Sender {
        TaskSchedulerBulkWithPolicy {
            scheduler: self,
            sender: sender.sender,
            policy: sender.policy,
            shape: sender.shape,
            f: sender.f,
            _return: PhantomData,
        }
    }
}

impl<Sched, S, F, R> Sender for TaskSchedulerBulkWithPolicy<Sched, S, F, R>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender
            .env()
            .merge(self.scheduler.completion_env())
            .merge(Env::with::<GetStartScheduler<Sched::Error>>(
                self.scheduler.erase(),
            ))
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler_signatures =
            (self.shape != 0).then(|| self.scheduler.completion_signatures());
        let stop_possible_before_work = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        submit_bulk_with_policy_typed_scheduler(
            self.scheduler,
            self.sender,
            self.policy,
            self.shape,
            self.f,
            env,
        )
    }
}

pub struct TaskSchedulerBulkChunkedWithPolicy<Sched, S, F, R = ()> {
    scheduler: TaskScheduler<Sched>,
    sender: S,
    policy: ExecutionPolicy,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

impl<Sched, S, F, R> SenderDomain<BulkChunkedWithPolicy<S, F, R>> for TaskScheduler<Sched>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    type Sender = TaskSchedulerBulkChunkedWithPolicy<Sched, S, F, R>;

    fn apply_sender(self, sender: BulkChunkedWithPolicy<S, F, R>) -> Self::Sender {
        TaskSchedulerBulkChunkedWithPolicy {
            scheduler: self,
            sender: sender.sender,
            policy: sender.policy,
            shape: sender.shape,
            f: sender.f,
            _return: PhantomData,
        }
    }
}

impl<Sched, S, F, R> Sender for TaskSchedulerBulkChunkedWithPolicy<Sched, S, F, R>
where
    Sched: Scheduler,
    Sched::Error: Into<S::Error> + Sync,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: FnMut(usize, usize, &mut S::Output) -> R + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender
            .env()
            .merge(self.scheduler.completion_env())
            .merge(Env::with::<GetStartScheduler<Sched::Error>>(
                self.scheduler.erase(),
            ))
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler_signatures =
            (self.shape != 0).then(|| self.scheduler.completion_signatures());
        let stop_possible_before_work = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        submit_bulk_chunked_with_policy_typed_scheduler(
            self.scheduler,
            self.sender,
            self.policy,
            self.shape,
            self.f,
            env,
        )
    }
}

pub struct BulkOn<Sched, S, F, R = ()> {
    scheduler: Sched,
    sender: S,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

pub fn bulk_on<Sched, S, F, R>(
    scheduler: Sched,
    sender: S,
    shape: usize,
    f: F,
) -> BulkOn<Sched, S, F, R>
where
    Sched: Scheduler,
    S: Sender,
    F: Fn(usize, &mut S::Output) -> R + Send + Sync + 'static,
{
    BulkOn {
        scheduler,
        sender,
        shape,
        f,
        _return: PhantomData,
    }
}

pub fn bulk_unchunked_on<Sched, S, F, R>(
    scheduler: Sched,
    sender: S,
    shape: usize,
    f: F,
) -> BulkOn<Sched, S, F, R>
where
    Sched: Scheduler,
    S: Sender,
    F: Fn(usize, &mut S::Output) -> R + Send + Sync + 'static,
{
    bulk_on(scheduler, sender, shape, f)
}

impl<Sched, S, F, R> Sender for BulkOn<Sched, S, F, R>
where
    Sched: Scheduler,
    S: Sender,
    Sched::Error: Into<S::Error> + Sync,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: Fn(usize, &mut S::Output) -> R + Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler_signatures =
            (self.shape != 0).then(|| self.scheduler.completion_signatures());
        let stop_possible_before_work = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        let value = match self.sender.submit_with_env(env) {
            Completion::Value(value) => value,
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };
        let value = Arc::new(Mutex::new(value));
        let f = Arc::new(self.f);
        let mut handles = Vec::with_capacity(self.shape);

        for index in 0..self.shape {
            match self.scheduler.schedule_completion() {
                Completion::Value(()) => {
                    let value = value.clone();
                    let f = f.clone();
                    handles.push(self.scheduler.spawn(move || {
                        let mut value = value.lock().expect("bulk_on value poisoned");
                        f(index, &mut value);
                    }));
                }
                Completion::Error(error) => return Completion::Error(error.into()),
                Completion::Stopped => return Completion::Stopped,
            }
        }

        for handle in handles {
            handle.join();
        }

        match Arc::try_unwrap(value) {
            Ok(value) => Completion::Value(value.into_inner().expect("bulk_on value poisoned")),
            Err(_) => panic!("bulk_on value still shared after all tasks completed"),
        }
    }
}

pub struct BulkChunkedOn<Sched, S, F, R = ()> {
    scheduler: Sched,
    sender: S,
    shape: usize,
    f: F,
    _return: PhantomData<fn() -> R>,
}

pub fn bulk_chunked_on<Sched, S, F, R>(
    scheduler: Sched,
    sender: S,
    shape: usize,
    f: F,
) -> BulkChunkedOn<Sched, S, F, R>
where
    Sched: Scheduler,
    S: Sender,
    F: Fn(usize, usize, &mut S::Output) -> R + Send + Sync + 'static,
{
    BulkChunkedOn {
        scheduler,
        sender,
        shape,
        f,
        _return: PhantomData,
    }
}

impl<Sched, S, F, R> Sender for BulkChunkedOn<Sched, S, F, R>
where
    Sched: Scheduler,
    S: Sender,
    Sched::Error: Into<S::Error> + Sync,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
    F: Fn(usize, usize, &mut S::Output) -> R + Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let scheduler_signatures =
            (self.shape != 0).then(|| self.scheduler.completion_signatures());
        let stop_possible_before_work = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_possible();

        completion_signatures_after_scheduled_value_work::<Self::Output, Self::Error>(
            child,
            scheduler_signatures,
            stop_possible_before_work,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        let value = match self.sender.submit_with_env(env) {
            Completion::Value(value) => value,
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        };
        let value = Arc::new(Mutex::new(value));
        let f = Arc::new(self.f);
        let mut handles = Vec::new();

        if self.shape != 0 {
            let chunks = thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1)
                .min(self.shape)
                .max(1);
            let chunk_size = self.shape.div_ceil(chunks);
            let mut begin = 0;
            while begin < self.shape {
                let end = (begin + chunk_size).min(self.shape);
                match self.scheduler.schedule_completion() {
                    Completion::Value(()) => {
                        let value = value.clone();
                        let f = f.clone();
                        handles.push(self.scheduler.spawn(move || {
                            let mut value = value.lock().expect("bulk_chunked_on value poisoned");
                            f(begin, end, &mut value);
                        }));
                    }
                    Completion::Error(error) => return Completion::Error(error.into()),
                    Completion::Stopped => return Completion::Stopped,
                }
                begin = end;
            }
        }

        for handle in handles {
            handle.join();
        }

        match Arc::try_unwrap(value) {
            Ok(value) => {
                Completion::Value(value.into_inner().expect("bulk_chunked_on value poisoned"))
            }
            Err(_) => panic!("bulk_chunked_on value still shared after all tasks completed"),
        }
    }
}

pub struct IgnoreAllValues<S> {
    sender: S,
}

pub fn ignore_all_values<S>(sender: S) -> IgnoreAllValues<S>
where
    S: Sender,
{
    IgnoreAllValues { sender }
}

impl<S> Sender for IgnoreAllValues<S>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    type Output = ();
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(_) => Completion::Value(()),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct Materialize<S> {
    sender: S,
}

pub fn materialize<S>(sender: S) -> Materialize<S>
where
    S: Sender,
{
    Materialize { sender }
}

impl<S> Sender for Materialize<S>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    type Output = Completion<S::Output, S::Error>;
    type Error = Infallible;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::value::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        Completion::Value(self.sender.submit_with_env(env))
    }
}

pub struct Dematerialize<S, T, E> {
    sender: S,
    _marker: PhantomData<fn() -> (T, E)>,
}

pub fn dematerialize<S, T, E>(sender: S) -> Dematerialize<S, T, E>
where
    S: Sender<Output = Completion<T, E>, Error = Infallible>,
{
    Dematerialize {
        sender,
        _marker: PhantomData,
    }
}

impl<S, T, E> Sender for Dematerialize<S, T, E>
where
    S: Sender<Output = Completion<T, E>, Error = Infallible>,
    T: 'static,
    E: 'static,
{
    type Output = T;
    type Error = E;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let mut output = CompletionSignatures::empty();

        if child.count(CompletionDisposition::Value) != 0 {
            output = output.union(&CompletionSignatures::value::<Self::Output>());
            if TypeId::of::<Self::Error>() != TypeId::of::<Infallible>() {
                output = output.union(&CompletionSignatures::error::<Self::Error>());
            }
            output = output.union(&CompletionSignatures::stopped());
        }
        if child.sends_stopped() {
            output = output.union(&CompletionSignatures::stopped());
        }
        output
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(completion) => completion,
            Completion::Error(never) => match never {},
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct Finally<S, F> {
    sender: S,
    cleanup: F,
}

pub fn finally<S, F>(sender: S, cleanup: F) -> Finally<S, F>
where
    S: Sender,
    F: Sender<Output = (), Error = S::Error>,
{
    Finally { sender, cleanup }
}

impl<S, F> Sender for Finally<S, F>
where
    S: Sender,
    F: Sender<Output = (), Error = S::Error>,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.sender.env(), self.cleanup.env()])
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let source = self.sender.completion_signatures_with_env(env);
        let cleanup = self.cleanup.completion_signatures_with_env(env);
        let cleanup_sends_value = cleanup.contains_value::<()>();
        let sends_value = source.count(CompletionDisposition::Value) != 0 && cleanup_sends_value;
        let sends_error = cleanup.count(CompletionDisposition::Error) != 0
            || (source.count(CompletionDisposition::Error) != 0 && cleanup_sends_value);
        let sends_stopped =
            cleanup.sends_stopped() || (source.sends_stopped() && cleanup_sends_value);

        let value_signature = sends_value.then_some(CompletionSignature::value::<Self::Output>());
        let error_signature = (sends_error
            && TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
        .then_some(CompletionSignature::error::<Self::Error>());
        let stopped_signature = sends_stopped.then_some(CompletionSignature::stopped());

        CompletionSignatures::new(
            value_signature
                .into_iter()
                .chain(error_signature)
                .chain(stopped_signature),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let original = self.sender.submit_with_env(env.clone());
        match self.cleanup.submit_with_env(env) {
            Completion::Value(()) => original,
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct ForkJoin<S, B> {
    sender: S,
    branches: B,
}

pub trait ForkJoinBranches<T, SourceError> {
    type Output;
    type Error;

    fn completion_signatures_from_source(source: CompletionSignatures) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static;

    fn run_branches(self, value: T, env: Env) -> Completion<Self::Output, Self::Error>;
}

fn fork_join_completion_signatures<T, E>(
    source: CompletionSignatures,
    branch_if_source_value: CompletionSignatures,
) -> CompletionSignatures
where
    T: 'static,
    E: 'static,
{
    let mut output = CompletionSignatures::empty();
    if source.count(CompletionDisposition::Error) != 0
        && TypeId::of::<E>() != TypeId::of::<Infallible>()
    {
        output = output.union(&CompletionSignatures::error::<E>());
    }
    if source.sends_stopped() {
        output = output.union(&CompletionSignatures::stopped());
    }
    if source.count(CompletionDisposition::Value) != 0 {
        output = output.union(&branch_if_source_value);
    }
    output
}

pub fn fork_join<S, B>(sender: S, branches: B) -> ForkJoin<S, B>
where
    S: Sender,
    B: ForkJoinBranches<S::Output, S::Error>,
    S::Error: Into<B::Error>,
{
    ForkJoin { sender, branches }
}

impl<S, B> Sender for ForkJoin<S, B>
where
    S: Sender,
    B: ForkJoinBranches<S::Output, S::Error>,
    S::Output: 'static,
    S::Error: 'static,
    B::Output: 'static,
    B::Error: 'static,
    S::Error: Into<B::Error>,
{
    type Output = B::Output;
    type Error = B::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        B::completion_signatures_from_source(self.sender.completion_signatures_with_env(env))
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env.clone()) {
            Completion::Value(value) => self.branches.run_branches(value, env),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

impl<T, SourceError> ForkJoinBranches<T, SourceError> for () {
    type Output = ();
    type Error = SourceError;

    fn completion_signatures_from_source(source: CompletionSignatures) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        fork_join_completion_signatures::<Self::Output, Self::Error>(
            source,
            CompletionSignatures::value::<()>(),
        )
    }

    fn run_branches(self, _value: T, _env: Env) -> Completion<Self::Output, Self::Error> {
        Completion::Value(())
    }
}

impl<T, SourceError, B1, S1> ForkJoinBranches<T, SourceError> for (B1,)
where
    B1: FnOnce(T) -> S1,
    S1: Sender,
    S1::Output: 'static,
    S1::Error: 'static,
    SourceError: Into<S1::Error>,
{
    type Output = (S1::Output,);
    type Error = S1::Error;

    fn completion_signatures_from_source(source: CompletionSignatures) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        fork_join_completion_signatures::<Self::Output, Self::Error>(
            source,
            CompletionSignatures::for_sender::<WhenAll<(S1,)>>(),
        )
    }

    fn run_branches(self, value: T, env: Env) -> Completion<Self::Output, Self::Error> {
        match (self.0)(value).submit_with_env(env) {
            Completion::Value(value) => Completion::Value((value,)),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

impl<T, SourceError, B1, B2, S1, S2, E> ForkJoinBranches<T, SourceError> for (B1, B2)
where
    T: Clone,
    B1: FnOnce(T) -> S1,
    B2: FnOnce(T) -> S2,
    S1: Sender<Error = E> + Send,
    S2: Sender<Error = E> + Send,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    E: Send + 'static,
    SourceError: Into<E>,
{
    type Output = (S1::Output, S2::Output);
    type Error = E;

    fn completion_signatures_from_source(source: CompletionSignatures) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        fork_join_completion_signatures::<Self::Output, Self::Error>(
            source,
            CompletionSignatures::for_sender::<WhenAll<(S1, S2)>>(),
        )
    }

    fn run_branches(self, value: T, env: Env) -> Completion<Self::Output, Self::Error> {
        let s1 = (self.0)(value.clone());
        let s2 = (self.1)(value);
        when_all((s1, s2)).submit_with_env(env)
    }
}

impl<T, SourceError, B1, B2, B3, S1, S2, S3, E> ForkJoinBranches<T, SourceError> for (B1, B2, B3)
where
    T: Clone,
    B1: FnOnce(T) -> S1,
    B2: FnOnce(T) -> S2,
    B3: FnOnce(T) -> S3,
    S1: Sender<Error = E> + Send,
    S2: Sender<Error = E> + Send,
    S3: Sender<Error = E> + Send,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    E: Send + 'static,
    SourceError: Into<E>,
{
    type Output = (S1::Output, S2::Output, S3::Output);
    type Error = E;

    fn completion_signatures_from_source(source: CompletionSignatures) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        fork_join_completion_signatures::<Self::Output, Self::Error>(
            source,
            CompletionSignatures::for_sender::<WhenAll<(S1, S2, S3)>>(),
        )
    }

    fn run_branches(self, value: T, env: Env) -> Completion<Self::Output, Self::Error> {
        let s1 = (self.0)(value.clone());
        let s2 = (self.1)(value.clone());
        let s3 = (self.2)(value);
        when_all((s1, s2, s3)).submit_with_env(env)
    }
}

impl<T, SourceError, B1, B2, B3, B4, S1, S2, S3, S4, E> ForkJoinBranches<T, SourceError>
    for (B1, B2, B3, B4)
where
    T: Clone,
    B1: FnOnce(T) -> S1,
    B2: FnOnce(T) -> S2,
    B3: FnOnce(T) -> S3,
    B4: FnOnce(T) -> S4,
    S1: Sender<Error = E> + Send,
    S2: Sender<Error = E> + Send,
    S3: Sender<Error = E> + Send,
    S4: Sender<Error = E> + Send,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    S4::Output: Send + 'static,
    E: Send + 'static,
    SourceError: Into<E>,
{
    type Output = (S1::Output, S2::Output, S3::Output, S4::Output);
    type Error = E;

    fn completion_signatures_from_source(source: CompletionSignatures) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        fork_join_completion_signatures::<Self::Output, Self::Error>(
            source,
            CompletionSignatures::for_sender::<WhenAll<(S1, S2, S3, S4)>>(),
        )
    }

    fn run_branches(self, value: T, env: Env) -> Completion<Self::Output, Self::Error> {
        let s1 = (self.0)(value.clone());
        let s2 = (self.1)(value.clone());
        let s3 = (self.2)(value.clone());
        let s4 = (self.3)(value);
        when_all((s1, s2, s3, s4)).submit_with_env(env)
    }
}

macro_rules! impl_fork_join_branches {
    ($($branch:ident $sender:ident $sender_value:ident $index:tt),+) => {
        impl<T, SourceError, $($branch,)+ $($sender,)+ E> ForkJoinBranches<T, SourceError>
            for ($($branch,)+)
        where
            T: Clone,
            $($branch: FnOnce(T) -> $sender,)+
            $($sender: Sender<Error = E> + Send,)+
            $($sender::Output: Send + 'static,)+
            E: Send + 'static,
            SourceError: Into<E>,
        {
            type Output = ($($sender::Output,)+);
            type Error = E;

            fn completion_signatures_from_source(source: CompletionSignatures) -> CompletionSignatures
            where
                Self::Output: 'static,
                Self::Error: 'static,
            {
                fork_join_completion_signatures::<Self::Output, Self::Error>(
                    source,
                    CompletionSignatures::for_sender::<WhenAll<($($sender,)+)>>(),
                )
            }

            fn run_branches(self, value: T, env: Env) -> Completion<Self::Output, Self::Error> {
                $(
                    let $sender_value = (self.$index)(value.clone());
                )+
                when_all(($($sender_value,)+)).submit_with_env(env)
            }
        }
    };
}

impl_fork_join_branches!(
    B1 S1 s1 0,
    B2 S2 s2 1,
    B3 S3 s3 2,
    B4 S4 s4 3,
    B5 S5 s5 4
);
impl_fork_join_branches!(
    B1 S1 s1 0,
    B2 S2 s2 1,
    B3 S3 s3 2,
    B4 S4 s4 3,
    B5 S5 s5 4,
    B6 S6 s6 5
);
impl_fork_join_branches!(
    B1 S1 s1 0,
    B2 S2 s2 1,
    B3 S3 s3 2,
    B4 S4 s4 3,
    B5 S5 s5 4,
    B6 S6 s6 5,
    B7 S7 s7 6
);
impl_fork_join_branches!(
    B1 S1 s1 0,
    B2 S2 s2 1,
    B3 S3 s3 2,
    B4 S4 s4 3,
    B5 S5 s5 4,
    B6 S6 s6 5,
    B7 S7 s7 6,
    B8 S8 s8 7
);

pub struct Sequence<T> {
    senders: T,
}

pub trait SenderSequenceTuple {
    type Output;
    type Error;

    fn env(&self) -> Env;

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let error_signature = (TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
            .then_some(CompletionSignature::error::<Self::Error>());
        CompletionSignatures::new(
            std::iter::once(CompletionSignature::value::<Self::Output>())
                .chain(error_signature)
                .chain(std::iter::once(CompletionSignature::stopped())),
        )
    }

    fn run_sender_sequence(self, env: Env) -> Completion<Self::Output, Self::Error>;
}

pub fn sequence<T>(senders: T) -> Sequence<T>
where
    T: SenderSequenceTuple,
{
    Sequence { senders }
}

impl<T> Sender for Sequence<T>
where
    T: SenderSequenceTuple,
{
    type Output = T::Output;
    type Error = T::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.senders.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.senders.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.senders.run_sender_sequence(env)
    }
}

impl SenderSequenceTuple for () {
    type Output = ();
    type Error = Infallible;

    fn env(&self) -> Env {
        Env::new()
    }

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::value::<()>()
    }

    fn run_sender_sequence(self, _env: Env) -> Completion<Self::Output, Self::Error> {
        Completion::Value(())
    }
}

impl<S1> SenderSequenceTuple for (S1,)
where
    S1: Sender,
    S1::Output: 'static,
    S1::Error: 'static,
{
    type Output = S1::Output;
    type Error = S1::Error;

    fn env(&self) -> Env {
        self.0.env()
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.0.completion_signatures_with_env(env)
    }

    fn run_sender_sequence(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.0.submit_with_env(env)
    }
}

fn sequence_completion_signatures<E>(
    prefix_signatures: impl IntoIterator<Item = CompletionSignatures>,
    final_signatures: CompletionSignatures,
) -> CompletionSignatures
where
    E: 'static,
{
    let mut output = CompletionSignatures::empty();
    let mut final_reachable = true;

    for signatures in prefix_signatures {
        if !final_reachable {
            break;
        }
        if signatures.count(CompletionDisposition::Error) != 0
            && TypeId::of::<E>() != TypeId::of::<Infallible>()
        {
            output = output.union(&CompletionSignatures::error::<E>());
        }
        if signatures.sends_stopped() {
            output = output.union(&CompletionSignatures::stopped());
        }
        final_reachable = signatures.count(CompletionDisposition::Value) != 0;
    }

    if final_reachable {
        output = output.union(&final_signatures);
    }
    output
}

fn run_sequence_prefix<S, E>(sender: S, env: &Env) -> Completion<(), E>
where
    S: Sender,
    S::Error: Into<E>,
{
    match sender.submit_with_env(env.clone()) {
        Completion::Value(_) => Completion::Value(()),
        Completion::Error(error) => Completion::Error(error.into()),
        Completion::Stopped => Completion::Stopped,
    }
}

impl<S1, S2> SenderSequenceTuple for (S1, S2)
where
    S1: Sender,
    S2: Sender,
    S1::Output: 'static,
    S1::Error: 'static,
    S2::Output: 'static,
    S2::Error: 'static,
    S1::Error: Into<S2::Error>,
{
    type Output = S2::Output;
    type Error = S2::Error;

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.0.env(), self.1.env()])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        sequence_completion_signatures::<Self::Error>(
            [self.0.completion_signatures_with_env(env)],
            self.1.completion_signatures_with_env(env),
        )
    }

    fn run_sender_sequence(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match run_sequence_prefix(self.0, &env) {
            Completion::Value(()) => self.1.submit_with_env(env),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

impl<S1, S2, S3> SenderSequenceTuple for (S1, S2, S3)
where
    S1: Sender,
    S2: Sender,
    S3: Sender,
    S1::Output: 'static,
    S1::Error: 'static,
    S2::Output: 'static,
    S2::Error: 'static,
    S3::Output: 'static,
    S3::Error: 'static,
    S1::Error: Into<S3::Error>,
    S2::Error: Into<S3::Error>,
{
    type Output = S3::Output;
    type Error = S3::Error;

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.0.env(), self.1.env(), self.2.env()])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        sequence_completion_signatures::<Self::Error>(
            [
                self.0.completion_signatures_with_env(env),
                self.1.completion_signatures_with_env(env),
            ],
            self.2.completion_signatures_with_env(env),
        )
    }

    fn run_sender_sequence(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match run_sequence_prefix(self.0, &env) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match run_sequence_prefix(self.1, &env) {
            Completion::Value(()) => self.2.submit_with_env(env),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

impl<S1, S2, S3, S4> SenderSequenceTuple for (S1, S2, S3, S4)
where
    S1: Sender,
    S2: Sender,
    S3: Sender,
    S4: Sender,
    S1::Output: 'static,
    S1::Error: 'static,
    S2::Output: 'static,
    S2::Error: 'static,
    S3::Output: 'static,
    S3::Error: 'static,
    S4::Output: 'static,
    S4::Error: 'static,
    S1::Error: Into<S4::Error>,
    S2::Error: Into<S4::Error>,
    S3::Error: Into<S4::Error>,
{
    type Output = S4::Output;
    type Error = S4::Error;

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.0.env(), self.1.env(), self.2.env(), self.3.env()])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        sequence_completion_signatures::<Self::Error>(
            [
                self.0.completion_signatures_with_env(env),
                self.1.completion_signatures_with_env(env),
                self.2.completion_signatures_with_env(env),
            ],
            self.3.completion_signatures_with_env(env),
        )
    }

    fn run_sender_sequence(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match run_sequence_prefix(self.0, &env) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match run_sequence_prefix(self.1, &env) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match run_sequence_prefix(self.2, &env) {
            Completion::Value(()) => self.3.submit_with_env(env),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

macro_rules! impl_sender_sequence_tuple {
    ($final:ident $final_value:ident; $($prefix:ident $prefix_value:ident),+) => {
        impl<$($prefix,)+ $final> SenderSequenceTuple for ($($prefix,)+ $final,)
        where
            $($prefix: Sender,)+
            $final: Sender,
            $($prefix::Output: 'static,)+
            $($prefix::Error: 'static,)+
            $final::Output: 'static,
            $final::Error: 'static,
            $($prefix::Error: Into<$final::Error>,)+
        {
            type Output = $final::Output;
            type Error = $final::Error;

            fn env(&self) -> Env {
                let ($($prefix_value,)+ $final_value,) = self;
                merge_sender_envs(vec![$($prefix_value.env(),)+ $final_value.env()])
            }

            fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
            where
                Self::Output: 'static,
                Self::Error: 'static,
            {
                let ($($prefix_value,)+ $final_value,) = self;
                sequence_completion_signatures::<Self::Error>(
                    [$($prefix_value.completion_signatures_with_env(env),)+],
                    $final_value.completion_signatures_with_env(env),
                )
            }

            fn run_sender_sequence(self, env: Env) -> Completion<Self::Output, Self::Error> {
                let ($($prefix_value,)+ $final_value,) = self;
                $(
                    match run_sequence_prefix($prefix_value, &env) {
                        Completion::Value(()) => {}
                        Completion::Error(error) => return Completion::Error(error),
                        Completion::Stopped => return Completion::Stopped,
                    }
                )+
                $final_value.submit_with_env(env)
            }
        }
    };
}

impl_sender_sequence_tuple!(S5 s5; S1 s1, S2 s2, S3 s3, S4 s4);
impl_sender_sequence_tuple!(S6 s6; S1 s1, S2 s2, S3 s3, S4 s4, S5 s5);
impl_sender_sequence_tuple!(S7 s7; S1 s1, S2 s2, S3 s3, S4 s4, S5 s5, S6 s6);
impl_sender_sequence_tuple!(S8 s8; S1 s1, S2 s2, S3 s3, S4 s4, S5 s5, S6 s6, S7 s7);

pub struct StoppedAsOptional<S> {
    sender: S,
}

pub fn stopped_as_optional<S>(sender: S) -> StoppedAsOptional<S>
where
    S: Sender,
{
    StoppedAsOptional { sender }
}

impl<S> Sender for StoppedAsOptional<S>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    type Output = Option<S::Output>;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let optional_value = (child.count(CompletionDisposition::Value) != 0
            || child.sends_stopped())
        .then_some(CompletionSignature::value::<Self::Output>());

        CompletionSignatures::new(
            child
                .signatures()
                .iter()
                .copied()
                .filter(|signature| {
                    !matches!(
                        signature.disposition(),
                        CompletionDisposition::Value | CompletionDisposition::Stopped
                    )
                })
                .chain(optional_value),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(Some(value)),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Value(None),
        }
    }
}

pub struct StoppedAsError<S, E> {
    sender: S,
    error: E,
}

pub fn stopped_as_error<S, E2>(sender: S, error: E2) -> StoppedAsError<S, E2>
where
    S: Sender,
    S::Error: Into<E2>,
    E2: Clone,
{
    StoppedAsError { sender, error }
}

impl<S, E2> Sender for StoppedAsError<S, E2>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    S::Error: Into<E2>,
    E2: Clone + 'static,
{
    type Output = S::Output;
    type Error = E2;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let child = self.sender.completion_signatures_with_env(env);
        let converted_error = (child.count(CompletionDisposition::Error) != 0
            || child.sends_stopped())
        .then_some(CompletionSignature::error::<Self::Error>());

        CompletionSignatures::new(
            child
                .signatures()
                .iter()
                .copied()
                .filter(|signature| {
                    !matches!(
                        signature.disposition(),
                        CompletionDisposition::Error | CompletionDisposition::Stopped
                    )
                })
                .chain(converted_error),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Error(self.error),
        }
    }
}

pub struct IntoTuple<S> {
    sender: S,
}

pub fn into_tuple<S>(sender: S) -> IntoTuple<S>
where
    S: Sender,
{
    IntoTuple { sender }
}

impl<S> Sender for IntoTuple<S>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    type Output = (S::Output,);
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value((value,)),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Variant<T> {
    Value(T),
}

impl<T> Variant<T> {
    pub fn into_inner(self) -> T {
        match self {
            Self::Value(value) => value,
        }
    }

    pub fn as_ref(&self) -> &T {
        match self {
            Self::Value(value) => value,
        }
    }
}

const fn const_max(a: usize, b: usize) -> usize {
    if a > b { a } else { b }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NvexecVariant1<T1> {
    First(T1),
}

impl<T1> Default for NvexecVariant1<T1>
where
    T1: Default,
{
    fn default() -> Self {
        Self::First(T1::default())
    }
}

impl<T1> NvexecVariant1<T1> {
    pub const SIZE: usize = 1;
    pub const MAX_SIZE: usize = std::mem::size_of::<T1>();
    pub const MAX_ALIGN: usize = std::mem::align_of::<T1>();

    pub fn index(&self) -> usize {
        0
    }

    pub fn emplace_first<V>(&mut self, value: V)
    where
        V: Into<T1>,
    {
        *self = Self::First(value.into());
    }

    pub fn as_first(&self) -> &T1 {
        match self {
            Self::First(value) => value,
        }
    }

    pub fn visit_ref<R>(&self, f: impl FnOnce(&T1) -> R) -> R {
        f(self.as_first())
    }

    pub fn visit_ref_at<R>(&self, index: usize, f: impl FnOnce(&T1) -> R) -> R {
        assert_eq!(index, 0, "nvexec variant index bypass mismatch");
        f(self.as_first())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NvexecVariant2<T1, T2> {
    First(T1),
    Second(T2),
}

impl<T1, T2> Default for NvexecVariant2<T1, T2>
where
    T1: Default,
{
    fn default() -> Self {
        Self::First(T1::default())
    }
}

impl<T1, T2> NvexecVariant2<T1, T2> {
    pub const SIZE: usize = 2;
    pub const MAX_SIZE: usize = const_max(std::mem::size_of::<T1>(), std::mem::size_of::<T2>());
    pub const MAX_ALIGN: usize = const_max(std::mem::align_of::<T1>(), std::mem::align_of::<T2>());

    pub fn index(&self) -> usize {
        match self {
            Self::First(_) => 0,
            Self::Second(_) => 1,
        }
    }

    pub fn emplace_first<V>(&mut self, value: V)
    where
        V: Into<T1>,
    {
        *self = Self::First(value.into());
    }

    pub fn emplace_second<V>(&mut self, value: V)
    where
        V: Into<T2>,
    {
        *self = Self::Second(value.into());
    }

    pub fn as_first(&self) -> Option<&T1> {
        match self {
            Self::First(value) => Some(value),
            Self::Second(_) => None,
        }
    }

    pub fn as_second(&self) -> Option<&T2> {
        match self {
            Self::First(_) => None,
            Self::Second(value) => Some(value),
        }
    }

    pub fn visit_ref<R>(&self, first: impl FnOnce(&T1) -> R, second: impl FnOnce(&T2) -> R) -> R {
        match self {
            Self::First(value) => first(value),
            Self::Second(value) => second(value),
        }
    }

    pub fn visit_ref_at<R>(
        &self,
        index: usize,
        first: impl FnOnce(&T1) -> R,
        second: impl FnOnce(&T2) -> R,
    ) -> R {
        match (index, self) {
            (0, Self::First(value)) => first(value),
            (1, Self::Second(value)) => second(value),
            _ => panic!("nvexec variant index bypass mismatch"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NvexecVariant3<T1, T2, T3> {
    First(T1),
    Second(T2),
    Third(T3),
}

impl<T1, T2, T3> Default for NvexecVariant3<T1, T2, T3>
where
    T1: Default,
{
    fn default() -> Self {
        Self::First(T1::default())
    }
}

impl<T1, T2, T3> NvexecVariant3<T1, T2, T3> {
    pub const SIZE: usize = 3;
    pub const MAX_SIZE: usize = const_max(
        const_max(std::mem::size_of::<T1>(), std::mem::size_of::<T2>()),
        std::mem::size_of::<T3>(),
    );
    pub const MAX_ALIGN: usize = const_max(
        const_max(std::mem::align_of::<T1>(), std::mem::align_of::<T2>()),
        std::mem::align_of::<T3>(),
    );

    pub fn index(&self) -> usize {
        match self {
            Self::First(_) => 0,
            Self::Second(_) => 1,
            Self::Third(_) => 2,
        }
    }

    pub fn emplace_first<V>(&mut self, value: V)
    where
        V: Into<T1>,
    {
        *self = Self::First(value.into());
    }

    pub fn emplace_second<V>(&mut self, value: V)
    where
        V: Into<T2>,
    {
        *self = Self::Second(value.into());
    }

    pub fn emplace_third<V>(&mut self, value: V)
    where
        V: Into<T3>,
    {
        *self = Self::Third(value.into());
    }

    pub fn visit_ref<R>(
        &self,
        first: impl FnOnce(&T1) -> R,
        second: impl FnOnce(&T2) -> R,
        third: impl FnOnce(&T3) -> R,
    ) -> R {
        match self {
            Self::First(value) => first(value),
            Self::Second(value) => second(value),
            Self::Third(value) => third(value),
        }
    }

    pub fn visit_ref_at<R>(
        &self,
        index: usize,
        first: impl FnOnce(&T1) -> R,
        second: impl FnOnce(&T2) -> R,
        third: impl FnOnce(&T3) -> R,
    ) -> R {
        match (index, self) {
            (0, Self::First(value)) => first(value),
            (1, Self::Second(value)) => second(value),
            (2, Self::Third(value)) => third(value),
            _ => panic!("nvexec variant index bypass mismatch"),
        }
    }
}

const MAXWELL_C0: f32 = 299_792_458.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaxwellConfig {
    pub n: usize,
    pub iterations: usize,
}

impl MaxwellConfig {
    pub fn new(n: usize, iterations: usize) -> Self {
        Self {
            n: n.max(2),
            iterations,
        }
    }
}

impl Default for MaxwellConfig {
    fn default() -> Self {
        Self::new(32, 8)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaxwellSummary {
    pub n: usize,
    pub cells: usize,
    pub iterations: usize,
    pub dt: f32,
    pub time: f32,
    pub ez_energy: f64,
    pub dz_energy: f64,
    pub h_energy: f64,
    pub observed_gpu_context: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaxwellDistributedSummary {
    pub partitions: Vec<std::ops::Range<usize>>,
    pub summary: MaxwellSummary,
}

#[derive(Debug, Clone)]
pub struct MaxwellGrid {
    width: f32,
    height: f32,
    n: usize,
    er: Vec<f32>,
    hr: Vec<f32>,
    mh: Vec<f32>,
    hx: Vec<f32>,
    hy: Vec<f32>,
    ez: Vec<f32>,
    dz: Vec<f32>,
    time: f32,
}

impl MaxwellGrid {
    pub fn new(n: usize) -> Self {
        let n = n.max(2);
        let cells = n * n;
        Self {
            width: 160.0,
            height: 160.0,
            n,
            er: vec![0.0; cells],
            hr: vec![0.0; cells],
            mh: vec![0.0; cells],
            hx: vec![0.0; cells],
            hy: vec![0.0; cells],
            ez: vec![0.0; cells],
            dz: vec![0.0; cells],
            time: 0.0,
        }
    }

    pub fn n(&self) -> usize {
        self.n
    }

    pub fn cells(&self) -> usize {
        self.n * self.n
    }

    pub fn dx(&self) -> f32 {
        self.height / self.n as f32
    }

    pub fn dy(&self) -> f32 {
        self.width / self.n as f32
    }

    pub fn dt(&self) -> f32 {
        calculate_maxwell_dt(self.dx(), self.dy())
    }

    pub fn ez_at(&self, cell: usize) -> f32 {
        self.ez[cell]
    }

    pub fn time(&self) -> f32 {
        self.time
    }

    fn initialize_range(&mut self, range: std::ops::Range<usize>) {
        let dt = self.dt();
        let dx = self.dx();
        let dy = self.dy();
        for cell_id in range {
            let row = cell_id / self.n;
            let column = cell_id % self.n;
            let mut er = 1.0;
            let mut hr = 1.0;
            let x = column as f32 * dx;
            let y = row as f32 * dy;
            let soil_y = self.width / 2.2;
            let object_y = soil_y - 22.0;
            let object_size = 3.0;
            let soil_er_hr = 1.3;

            if y < soil_y {
                let object_x = self.width / 2.0;
                if is_maxwell_circle_part(x, y, object_x, object_y, object_size) {
                    er = 200_000.0;
                    hr = 200_000.0;
                } else {
                    er = soil_er_hr;
                    hr = soil_er_hr;
                }
            }

            self.er[cell_id] = er;
            self.hr[cell_id] = hr;
            self.hx[cell_id] = 0.0;
            self.hy[cell_id] = 0.0;
            self.ez[cell_id] = 0.0;
            self.dz[cell_id] = 0.0;
            self.mh[cell_id] = MAXWELL_C0 * dt / hr;
        }
    }

    fn update_h_range(&mut self, range: std::ops::Range<usize>) {
        let dx = self.dx();
        let dy = self.dy();
        for cell_id in range {
            let column = cell_id % self.n;
            let row = cell_id / self.n;
            let cell_ez = self.ez[cell_id];
            let neighbour_ex = self.ez[maxwell_top_nid(cell_id, row, self.n)];
            let neighbour_ez = self.ez[maxwell_right_nid(cell_id, column, self.n)];
            let mh = self.mh[cell_id];
            let cex = (neighbour_ex - cell_ez) / dy;
            let cey = (cell_ez - neighbour_ez) / dx;
            self.hx[cell_id] -= mh * cex;
            self.hy[cell_id] -= mh * cey;
        }
    }

    fn update_e_range(&mut self, range: std::ops::Range<usize>) {
        let dx = self.dx();
        let dy = self.dy();
        let dt = self.dt();
        let source_position = self.n / 2 + self.n * (self.n / 2);
        for cell_id in range {
            let column = cell_id % self.n;
            let row = cell_id / self.n;
            let hy_diff = self.hy[cell_id] - self.hy[maxwell_left_nid(cell_id, column, self.n)];
            let hx_diff = self.hx[maxwell_bottom_nid(cell_id, row, self.n)] - self.hx[cell_id];
            let mut cell_dz = self.dz[cell_id];
            cell_dz += MAXWELL_C0 * dt * (hy_diff / dx + hx_diff / dy);

            if cell_id == source_position {
                cell_dz += calculate_maxwell_source(self.time, 5.0e7);
                self.time += dt;
            }

            self.ez[cell_id] = cell_dz / self.er[cell_id];
            self.dz[cell_id] = cell_dz;
        }
    }

    pub fn initialize(&mut self) {
        self.initialize_range(0..self.cells());
    }

    pub fn step(&mut self) {
        let cells = self.cells();
        self.update_h_range(0..cells);
        self.update_e_range(0..cells);
    }

    pub fn run(&mut self, iterations: usize) {
        self.initialize();
        for _ in 0..iterations {
            self.step();
        }
    }

    pub fn summary(&self, iterations: usize, observed_gpu_context: bool) -> MaxwellSummary {
        MaxwellSummary {
            n: self.n,
            cells: self.cells(),
            iterations,
            dt: self.dt(),
            time: self.time,
            ez_energy: maxwell_energy(&self.ez),
            dz_energy: maxwell_energy(&self.dz),
            h_energy: maxwell_energy(&self.hx) + maxwell_energy(&self.hy),
            observed_gpu_context,
        }
    }
}

pub fn calculate_maxwell_dt(dx: f32, dy: f32) -> f32 {
    let cfl = 0.3;
    cfl * dx.min(dy) / MAXWELL_C0
}

pub fn run_maxwell_serial(config: MaxwellConfig) -> MaxwellSummary {
    let mut grid = MaxwellGrid::new(config.n);
    grid.run(config.iterations);
    grid.summary(config.iterations, false)
}

pub fn run_maxwell_on_scheduler<Sched>(
    scheduler: Sched,
    config: MaxwellConfig,
) -> Completion<MaxwellSummary, Sched::Error>
where
    Sched: Scheduler,
{
    let grid = Arc::new(Mutex::new(MaxwellGrid::new(config.n)));
    let observed_gpu_context = Arc::new(AtomicBool::new(false));
    let cells = grid.lock().expect("maxwell grid poisoned").cells();

    match schedule_maxwell_chunks(&scheduler, cells, observed_gpu_context.clone(), {
        let grid = grid.clone();
        move |range| {
            grid.lock()
                .expect("maxwell grid poisoned")
                .initialize_range(range);
        }
    }) {
        Completion::Value(()) => {}
        Completion::Error(error) => return Completion::Error(error),
        Completion::Stopped => return Completion::Stopped,
    }

    for _ in 0..config.iterations {
        match schedule_maxwell_chunks(&scheduler, cells, observed_gpu_context.clone(), {
            let grid = grid.clone();
            move |range| {
                grid.lock()
                    .expect("maxwell grid poisoned")
                    .update_h_range(range);
            }
        }) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match schedule_maxwell_chunks(&scheduler, cells, observed_gpu_context.clone(), {
            let grid = grid.clone();
            move |range| {
                grid.lock()
                    .expect("maxwell grid poisoned")
                    .update_e_range(range);
            }
        }) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    let summary = grid.lock().expect("maxwell grid poisoned").summary(
        config.iterations,
        observed_gpu_context.load(Ordering::SeqCst),
    );
    Completion::Value(summary)
}

pub fn maxwell_even_share(total: usize, rank: usize, size: usize) -> std::ops::Range<usize> {
    let size = size.max(1);
    let avg = total / size;
    let large = avg + 1;
    let large_shares = total % size;
    let is_large = rank < large_shares;
    let start = if is_large {
        large * rank
    } else {
        large * large_shares + (rank - large_shares) * avg
    };
    let end = start + if is_large { large } else { avg };
    start..end
}

pub fn run_maxwell_distributed_on_scheduler<Sched>(
    scheduler: Sched,
    config: MaxwellConfig,
    partitions: usize,
) -> Completion<MaxwellDistributedSummary, Sched::Error>
where
    Sched: Scheduler,
{
    let partitions = partitions.max(1);
    let ranges = (0..partitions)
        .map(|rank| maxwell_even_share(config.n, rank, partitions))
        .collect::<Vec<_>>();
    match run_maxwell_on_scheduler(scheduler, config) {
        Completion::Value(summary) => Completion::Value(MaxwellDistributedSummary {
            partitions: ranges,
            summary,
        }),
        Completion::Error(error) => Completion::Error(error),
        Completion::Stopped => Completion::Stopped,
    }
}

fn schedule_maxwell_chunks<Sched, F>(
    scheduler: &Sched,
    cells: usize,
    observed_gpu_context: Arc<AtomicBool>,
    f: F,
) -> Completion<(), Sched::Error>
where
    Sched: Scheduler,
    F: Fn(std::ops::Range<usize>) + Send + Sync + 'static,
{
    let chunks = thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .min(cells)
        .max(1);
    let chunk_size = cells.div_ceil(chunks);
    let f = Arc::new(f);
    let mut handles = Vec::with_capacity(chunks);

    for chunk in 0..chunks {
        let begin = chunk * chunk_size;
        let end = (begin + chunk_size).min(cells);
        if begin >= end {
            continue;
        }

        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let f = f.clone();
                let observed_gpu_context = observed_gpu_context.clone();
                handles.push(scheduler.spawn(move || {
                    if nvexec_is_on_gpu() {
                        observed_gpu_context.store(true, Ordering::SeqCst);
                    }
                    f(begin..end);
                }));
            }
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
    }

    for handle in handles {
        handle.join();
    }
    Completion::Value(())
}

fn is_maxwell_circle_part(x: f32, y: f32, object_x: f32, object_y: f32, object_size: f32) -> bool {
    let os2 = object_size * object_size;
    (x - object_x) * (x - object_x) + (y - object_y) * (y - object_y) <= os2
}

fn maxwell_right_nid(cell_id: usize, col: usize, n: usize) -> usize {
    if col == n - 1 {
        cell_id - (n - 1)
    } else {
        cell_id + 1
    }
}

fn maxwell_left_nid(cell_id: usize, col: usize, n: usize) -> usize {
    if col == 0 {
        cell_id + n - 1
    } else {
        cell_id - 1
    }
}

fn maxwell_bottom_nid(cell_id: usize, row: usize, n: usize) -> usize {
    if row == 0 {
        cell_id + n * (n - 1)
    } else {
        cell_id - n
    }
}

fn maxwell_top_nid(cell_id: usize, row: usize, n: usize) -> usize {
    if row == n - 1 {
        cell_id - n * (n - 1)
    } else {
        cell_id + n
    }
}

fn calculate_maxwell_source(t: f32, frequency: f32) -> f32 {
    let tau = 0.5 / frequency;
    let t0 = 6.0 * tau;
    (-(((t - t0) / tau) * (t - t0) / tau)).exp()
}

fn maxwell_energy(field: &[f32]) -> f64 {
    field
        .iter()
        .map(|value| {
            let value = f64::from(*value);
            value * value
        })
        .sum()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Either<L, R> {
    Left(L),
    Right(R),
}

impl<L, R> Either<L, R> {
    pub fn left(self) -> Option<L> {
        match self {
            Self::Left(value) => Some(value),
            Self::Right(_) => None,
        }
    }

    pub fn right(self) -> Option<R> {
        match self {
            Self::Left(_) => None,
            Self::Right(value) => Some(value),
        }
    }
}

#[derive(Debug, Clone)]
pub enum VariantSender2<S1, S2> {
    First(S1),
    Second(S2),
}

pub fn variant_sender_first<S1, S2>(sender: S1) -> VariantSender2<S1, S2>
where
    S1: Sender,
    S2: Sender,
{
    VariantSender2::First(sender)
}

pub fn variant_sender_second<S1, S2>(sender: S2) -> VariantSender2<S1, S2>
where
    S1: Sender,
    S2: Sender,
{
    VariantSender2::Second(sender)
}

impl<S1, S2> VariantSender2<S1, S2>
where
    S1: Sender,
    S2: Sender,
{
    pub fn index(&self) -> usize {
        match self {
            Self::First(_) => 0,
            Self::Second(_) => 1,
        }
    }

    pub fn emplace_first(&mut self, sender: S1) {
        *self = Self::First(sender);
    }

    pub fn emplace_second(&mut self, sender: S2) {
        *self = Self::Second(sender);
    }
}

impl<S1, S2> Sender for VariantSender2<S1, S2>
where
    S1: Sender,
    S2: Sender,
    S1::Output: 'static,
    S2::Output: 'static,
    S1::Error: 'static,
    S2::Error: 'static,
{
    type Output = Either<S1::Output, S2::Output>;
    type Error = Either<S1::Error, S2::Error>;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        match self {
            Self::First(sender) => sender.env(),
            Self::Second(sender) => sender.env(),
        }
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let active = match self {
            Self::First(sender) => sender.completion_signatures_with_env(env),
            Self::Second(sender) => sender.completion_signatures_with_env(env),
        };
        active
            .transform_values_to::<Self::Output>()
            .transform_errors_to::<Self::Error>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self {
            Self::First(sender) => match sender.submit_with_env(env) {
                Completion::Value(value) => Completion::Value(Either::Left(value)),
                Completion::Error(error) => Completion::Error(Either::Left(error)),
                Completion::Stopped => Completion::Stopped,
            },
            Self::Second(sender) => match sender.submit_with_env(env) {
                Completion::Value(value) => Completion::Value(Either::Right(value)),
                Completion::Error(error) => Completion::Error(Either::Right(error)),
                Completion::Stopped => Completion::Stopped,
            },
        }
    }
}

pub struct IntoVariant<S> {
    sender: S,
}

pub fn into_variant<S>(sender: S) -> IntoVariant<S>
where
    S: Sender,
{
    IntoVariant { sender }
}

impl<S> Sender for IntoVariant<S>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    type Output = Variant<S::Output>;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(Variant::Value(value)),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub trait IntoVariantTuple {
    type Output;

    fn into_variant_tuple(self) -> Self::Output;
}

pub fn when_all_with_variant<T>(senders: T) -> WhenAll<T::Output>
where
    T: IntoVariantTuple,
    T::Output: WhenAllTuple,
{
    when_all(senders.into_variant_tuple())
}

impl IntoVariantTuple for () {
    type Output = ();

    fn into_variant_tuple(self) -> Self::Output {}
}

macro_rules! impl_into_variant_tuple {
    ($($sender:ident $index:tt),+) => {
        impl<$($sender),+> IntoVariantTuple for ($($sender,)+)
        where
            $($sender: Sender,)+
        {
            type Output = ($(IntoVariant<$sender>,)+);

            fn into_variant_tuple(self) -> Self::Output {
                ($(self.$index.into_variant(),)+)
            }
        }
    };
}

impl_into_variant_tuple!(S1 0);
impl_into_variant_tuple!(S1 0, S2 1);
impl_into_variant_tuple!(S1 0, S2 1, S3 2);
impl_into_variant_tuple!(S1 0, S2 1, S3 2, S4 3);
impl_into_variant_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4);
impl_into_variant_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4, S6 5);
impl_into_variant_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4, S6 5, S7 6);
impl_into_variant_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4, S6 5, S7 6, S8 7);

pub trait SequenceSender: Sized {
    type Item;
    type Error;

    fn run_sequence(self) -> Completion<Vec<Self::Item>, Self::Error> {
        self.run_sequence_with_env(Env::new())
    }

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error>;
}

fn sequence_stop_requested(env: &Env) -> bool {
    env.query::<GetStopToken>()
        .unwrap_or_default()
        .stop_requested()
}

impl<S> SequenceSender for S
where
    S: Sender,
{
    type Item = S::Output;
    type Error = S::Error;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        match self.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(vec![value]),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub fn collect_sequence<S>(sequence: S) -> Result<Option<Vec<S::Item>>, S::Error>
where
    S: SequenceSender,
{
    sequence.run_sequence().into_result()
}

#[derive(Debug, Clone)]
pub struct VecSequence<T, E = Infallible> {
    items: Vec<T>,
    _marker: PhantomData<fn() -> E>,
}

pub fn empty_sequence<T, E>() -> VecSequence<T, E> {
    VecSequence {
        items: Vec::new(),
        _marker: PhantomData,
    }
}

pub fn iterate<I>(items: I) -> VecSequence<I::Item, Infallible>
where
    I: IntoIterator,
{
    VecSequence {
        items: items.into_iter().collect(),
        _marker: PhantomData,
    }
}

impl<T, E> SequenceSender for VecSequence<T, E> {
    type Item = T;
    type Error = E;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        if sequence_stop_requested(&env) {
            return Completion::Stopped;
        }

        Completion::Value(self.items)
    }
}

pub struct TransformEach<Seq, F> {
    sequence: Seq,
    f: F,
}

pub fn transform_each<Seq, F, S>(sequence: Seq, f: F) -> TransformEach<Seq, F>
where
    Seq: SequenceSender,
    F: FnMut(Seq::Item) -> S,
    S: Sender,
{
    TransformEach { sequence, f }
}

impl<Seq, F, S, E> SequenceSender for TransformEach<Seq, F>
where
    Seq: SequenceSender,
    Seq::Error: Into<E>,
    F: FnMut(Seq::Item) -> S,
    S: Sender<Error = E>,
{
    type Item = S::Output;
    type Error = E;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let mut f = self.f;
        let items = match self.sequence.run_sequence_with_env(env.clone()) {
            Completion::Value(items) => items,
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        };

        let mut output = Vec::with_capacity(items.len());
        for item in items {
            if sequence_stop_requested(&env) {
                return Completion::Stopped;
            }

            match f(item).submit_with_env(env.clone()) {
                Completion::Value(value) => output.push(value),
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }

        if sequence_stop_requested(&env) {
            return Completion::Stopped;
        }

        Completion::Value(output)
    }
}

pub struct FlatMapSequence<Seq, F> {
    sequence: Seq,
    f: F,
}

pub fn flat_map_sequence<Seq, F, Inner>(sequence: Seq, f: F) -> FlatMapSequence<Seq, F>
where
    Seq: SequenceSender,
    F: FnMut(Seq::Item) -> Inner,
    Inner: SequenceSender,
{
    FlatMapSequence { sequence, f }
}

impl<Seq, F, Inner, E> SequenceSender for FlatMapSequence<Seq, F>
where
    Seq: SequenceSender,
    Seq::Error: Into<E>,
    F: FnMut(Seq::Item) -> Inner,
    Inner: SequenceSender<Error = E>,
{
    type Item = Inner::Item;
    type Error = E;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let mut f = self.f;
        let items = match self.sequence.run_sequence_with_env(env.clone()) {
            Completion::Value(items) => items,
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        };

        let mut output = Vec::new();
        for item in items {
            if sequence_stop_requested(&env) {
                return Completion::Stopped;
            }

            match f(item).run_sequence_with_env(env.clone()) {
                Completion::Value(mut values) => output.append(&mut values),
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }

        if sequence_stop_requested(&env) {
            Completion::Stopped
        } else {
            Completion::Value(output)
        }
    }
}

pub struct IgnoreSequenceValues<Seq> {
    sequence: Seq,
}

pub fn ignore_sequence_values<Seq>(sequence: Seq) -> IgnoreSequenceValues<Seq>
where
    Seq: SequenceSender,
{
    IgnoreSequenceValues { sequence }
}

impl<Seq> Sender for IgnoreSequenceValues<Seq>
where
    Seq: SequenceSender,
{
    type Output = ();
    type Error = Seq::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sequence.run_sequence_with_env(env) {
            Completion::Value(_) => Completion::Value(()),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct MergeSequences<T> {
    sequences: T,
}

pub trait MergeSequenceTuple {
    type Item;
    type Error;

    fn run_merged(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error>;
}

pub fn merge_sequences<T>(sequences: T) -> MergeSequences<T>
where
    T: MergeSequenceTuple,
{
    MergeSequences { sequences }
}

pub fn merge_empty_sequence<T, E>() -> VecSequence<T, E> {
    empty_sequence()
}

impl<T> SequenceSender for MergeSequences<T>
where
    T: MergeSequenceTuple,
{
    type Item = T::Item;
    type Error = T::Error;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        self.sequences.run_merged(env)
    }
}

impl<S1, E> MergeSequenceTuple for (S1,)
where
    S1: SequenceSender<Error = E>,
{
    type Item = S1::Item;
    type Error = E;

    fn run_merged(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        self.0.run_sequence_with_env(env)
    }
}

fn append_sequence<S, T, E>(sequence: S, env: &Env, output: &mut Vec<T>) -> Completion<(), E>
where
    S: SequenceSender<Item = T, Error = E>,
{
    if sequence_stop_requested(env) {
        return Completion::Stopped;
    }

    match sequence.run_sequence_with_env(env.clone()) {
        Completion::Value(mut values) => {
            output.append(&mut values);
            if sequence_stop_requested(env) {
                Completion::Stopped
            } else {
                Completion::Value(())
            }
        }
        Completion::Error(error) => Completion::Error(error),
        Completion::Stopped => Completion::Stopped,
    }
}

impl<S1, S2, E> MergeSequenceTuple for (S1, S2)
where
    S1: SequenceSender<Error = E>,
    S2: SequenceSender<Item = S1::Item, Error = E>,
{
    type Item = S1::Item;
    type Error = E;

    fn run_merged(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let mut output = Vec::new();
        match append_sequence(self.0, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match append_sequence(self.1, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        Completion::Value(output)
    }
}

impl<S1, S2, S3, E> MergeSequenceTuple for (S1, S2, S3)
where
    S1: SequenceSender<Error = E>,
    S2: SequenceSender<Item = S1::Item, Error = E>,
    S3: SequenceSender<Item = S1::Item, Error = E>,
{
    type Item = S1::Item;
    type Error = E;

    fn run_merged(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let mut output = Vec::new();
        match append_sequence(self.0, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match append_sequence(self.1, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match append_sequence(self.2, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        Completion::Value(output)
    }
}

impl<S1, S2, S3, S4, E> MergeSequenceTuple for (S1, S2, S3, S4)
where
    S1: SequenceSender<Error = E>,
    S2: SequenceSender<Item = S1::Item, Error = E>,
    S3: SequenceSender<Item = S1::Item, Error = E>,
    S4: SequenceSender<Item = S1::Item, Error = E>,
{
    type Item = S1::Item;
    type Error = E;

    fn run_merged(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let mut output = Vec::new();
        match append_sequence(self.0, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match append_sequence(self.1, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match append_sequence(self.2, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        match append_sequence(self.3, &env, &mut output) {
            Completion::Value(()) => {}
            Completion::Error(error) => return Completion::Error(error),
            Completion::Stopped => return Completion::Stopped,
        }
        Completion::Value(output)
    }
}

pub struct AnySequence<T, E> {
    run: Box<dyn FnOnce(Env) -> Completion<Vec<T>, E> + Send + 'static>,
}

impl<T, E> AnySequence<T, E> {
    pub fn new<S>(sequence: S) -> Self
    where
        S: SequenceSender<Item = T, Error = E> + Send + 'static,
    {
        Self {
            run: Box::new(move |env| sequence.run_sequence_with_env(env)),
        }
    }
}

impl<T, E> SequenceSender for AnySequence<T, E> {
    type Item = T;
    type Error = E;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        (self.run)(env)
    }
}

pub struct MergeSequenceVec<S> {
    sequences: Vec<S>,
}

pub fn merge_sequence_vec<S>(sequences: Vec<S>) -> MergeSequenceVec<S>
where
    S: SequenceSender,
{
    MergeSequenceVec { sequences }
}

impl<S> SequenceSender for MergeSequenceVec<S>
where
    S: SequenceSender,
{
    type Item = S::Item;
    type Error = S::Error;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let mut output = Vec::new();
        for sequence in self.sequences {
            if sequence_stop_requested(&env) {
                return Completion::Stopped;
            }

            match sequence.run_sequence_with_env(env.clone()) {
                Completion::Value(mut values) => output.append(&mut values),
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }

        if sequence_stop_requested(&env) {
            return Completion::Stopped;
        }

        Completion::Value(output)
    }
}

pub struct MergeEach<Seq> {
    sequence: Seq,
}

pub fn merge_each<Seq>(sequence: Seq) -> MergeEach<Seq>
where
    Seq: SequenceSender,
    Seq::Item: SequenceSender,
{
    MergeEach { sequence }
}

impl<Seq, Inner, E> SequenceSender for MergeEach<Seq>
where
    Seq: SequenceSender<Item = Inner>,
    Seq::Error: Into<E>,
    Inner: SequenceSender<Error = E>,
{
    type Item = Inner::Item;
    type Error = E;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let sequences = match self.sequence.run_sequence_with_env(env.clone()) {
            Completion::Value(sequences) => sequences,
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        };

        let mut output = Vec::new();
        for sequence in sequences {
            if sequence_stop_requested(&env) {
                return Completion::Stopped;
            }

            match sequence.run_sequence_with_env(env.clone()) {
                Completion::Value(mut values) => output.append(&mut values),
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }

        if sequence_stop_requested(&env) {
            return Completion::Stopped;
        }

        Completion::Value(output)
    }
}

pub struct MergeEachConcurrent<Seq> {
    sequence: Seq,
}

pub fn merge_each_concurrent<Seq>(sequence: Seq) -> MergeEachConcurrent<Seq>
where
    Seq: SequenceSender,
    Seq::Item: SequenceSender,
{
    MergeEachConcurrent { sequence }
}

impl<Seq, Inner, E> SequenceSender for MergeEachConcurrent<Seq>
where
    Seq: SequenceSender<Item = Inner>,
    Seq::Error: Into<E>,
    Inner: SequenceSender<Error = E> + Send + 'static,
    Inner::Item: Send + 'static,
    E: Send + 'static,
{
    type Item = Inner::Item;
    type Error = E;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let stop_source = InplaceStopSource::new();
        let stop_token = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .join(stop_source.token());
        let env = env.merge(Env::with::<GetStopToken>(stop_token));

        let sequences = match self.sequence.run_sequence_with_env(env.clone()) {
            Completion::Value(sequences) => sequences,
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        };

        let count = sequences.len();
        if count == 0 {
            return Completion::Value(Vec::new());
        }

        let (tx, rx) = mpsc::channel();
        let mut handles = Vec::with_capacity(count);
        for sequence in sequences {
            let tx = tx.clone();
            let env = env.clone();
            handles.push(thread::spawn(move || {
                let _ = tx.send(sequence.run_sequence_with_env(env));
            }));
        }
        drop(tx);

        let mut output = Vec::new();
        let mut failure = None;
        for completion in rx {
            match completion {
                Completion::Value(mut values) => {
                    if failure.is_none() {
                        output.append(&mut values);
                    }
                }
                Completion::Error(error) => {
                    if failure.is_none() {
                        stop_source.request_stop();
                        failure = Some(Completion::Error(error));
                    }
                }
                Completion::Stopped => {
                    if failure.is_none() {
                        stop_source.request_stop();
                        failure = Some(Completion::Stopped);
                    }
                }
            }
        }

        for handle in handles {
            unwrap_thread_result(handle.join());
        }

        if let Some(failure) = failure {
            return failure;
        }

        if sequence_stop_requested(&env) {
            Completion::Stopped
        } else {
            Completion::Value(output)
        }
    }
}

pub struct FlatMapSequenceConcurrent<Seq, F> {
    sequence: Seq,
    f: F,
}

pub fn flat_map_sequence_concurrent<Seq, F, Inner>(
    sequence: Seq,
    f: F,
) -> FlatMapSequenceConcurrent<Seq, F>
where
    Seq: SequenceSender,
    F: FnMut(Seq::Item) -> Inner,
    Inner: SequenceSender,
{
    FlatMapSequenceConcurrent { sequence, f }
}

impl<Seq, F, Inner, E> SequenceSender for FlatMapSequenceConcurrent<Seq, F>
where
    Seq: SequenceSender,
    Seq::Error: Into<E>,
    F: FnMut(Seq::Item) -> Inner,
    Inner: SequenceSender<Error = E> + Send + 'static,
    Inner::Item: Send + 'static,
    E: Send + 'static,
{
    type Item = Inner::Item;
    type Error = E;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        let mut f = self.f;
        let stop_source = InplaceStopSource::new();
        let stop_token = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .join(stop_source.token());
        let env = env.merge(Env::with::<GetStopToken>(stop_token));

        let items = match self.sequence.run_sequence_with_env(env.clone()) {
            Completion::Value(items) => items,
            Completion::Error(error) => return Completion::Error(error.into()),
            Completion::Stopped => return Completion::Stopped,
        };

        let count = items.len();
        if count == 0 {
            return Completion::Value(Vec::new());
        }

        let (tx, rx) = mpsc::channel();
        let mut handles = Vec::with_capacity(count);
        for item in items {
            if sequence_stop_requested(&env) {
                return Completion::Stopped;
            }

            let sequence = f(item);
            let tx = tx.clone();
            let env = env.clone();
            handles.push(thread::spawn(move || {
                let _ = tx.send(sequence.run_sequence_with_env(env));
            }));
        }
        drop(tx);

        let mut output = Vec::new();
        let mut failure = None;
        for completion in rx {
            match completion {
                Completion::Value(mut values) => {
                    if failure.is_none() {
                        output.append(&mut values);
                    }
                }
                Completion::Error(error) => {
                    if failure.is_none() {
                        stop_source.request_stop();
                        failure = Some(Completion::Error(error));
                    }
                }
                Completion::Stopped => {
                    if failure.is_none() {
                        stop_source.request_stop();
                        failure = Some(Completion::Stopped);
                    }
                }
            }
        }

        for handle in handles {
            unwrap_thread_result(handle.join());
        }

        if let Some(failure) = failure {
            return failure;
        }

        if sequence_stop_requested(&env) {
            Completion::Stopped
        } else {
            Completion::Value(output)
        }
    }
}

pub struct ScheduleAll<Sched, T> {
    scheduler: Sched,
    items: Vec<T>,
}

pub fn schedule_all<Sched, I>(scheduler: Sched, items: I) -> ScheduleAll<Sched, I::Item>
where
    Sched: Scheduler,
    I: IntoIterator,
{
    ScheduleAll {
        scheduler,
        items: items.into_iter().collect(),
    }
}

impl<Sched, T> SequenceSender for ScheduleAll<Sched, T>
where
    Sched: Scheduler,
    T: Send + 'static,
{
    type Item = T;
    type Error = Sched::Error;

    fn run_sequence_with_env(self, env: Env) -> Completion<Vec<Self::Item>, Self::Error> {
        if sequence_stop_requested(&env) {
            return Completion::Stopped;
        }

        let mut handles = Vec::with_capacity(self.items.len());
        for item in self.items {
            if sequence_stop_requested(&env) {
                return Completion::Stopped;
            }

            match self.scheduler.schedule_completion() {
                Completion::Value(()) => handles.push(self.scheduler.spawn(move || item)),
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }

        let mut output = Vec::with_capacity(handles.len());
        for handle in handles {
            output.push(handle.join());
        }

        if sequence_stop_requested(&env) {
            Completion::Stopped
        } else {
            Completion::Value(output)
        }
    }
}

pub enum TaskHandle<T> {
    Ready(thread::Result<T>),
    Thread(JoinHandle<T>),
    Receiver(mpsc::Receiver<thread::Result<T>>),
}

impl<T> TaskHandle<T> {
    pub fn join(self) -> T {
        match self {
            Self::Ready(result) => unwrap_thread_result(result),
            Self::Thread(handle) => unwrap_thread_result(handle.join()),
            Self::Receiver(receiver) => {
                let result = receiver.recv().expect("scheduled task was dropped");
                unwrap_thread_result(result)
            }
        }
    }
}

fn unwrap_thread_result<T>(result: thread::Result<T>) -> T {
    result.unwrap_or_else(|panic| panic::resume_unwind(panic))
}

pub trait Scheduler: Clone + Send + Sync + 'static {
    type Error: Send + 'static;

    fn schedule_completion(&self) -> Completion<(), Self::Error>;

    fn completion_signatures(&self) -> CompletionSignatures {
        let error_signature = (TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
            .then_some(CompletionSignature::error::<Self::Error>());
        CompletionSignatures::new(
            std::iter::once(CompletionSignature::value::<()>())
                .chain(error_signature)
                .chain(std::iter::once(CompletionSignature::stopped())),
        )
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::WeaklyParallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::UNKNOWN
    }

    fn completion_domain(&self) -> Domain {
        Domain::Default
    }

    fn value_completion_behavior(&self) -> Option<CompletionBehavior> {
        Some(self.completion_behavior())
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        None
    }

    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior> {
        Some(CompletionBehavior::INLINE_COMPLETION)
    }

    fn value_completion_domain(&self) -> Option<Domain> {
        Some(self.completion_domain())
    }

    fn error_completion_domain(&self) -> Option<Domain> {
        self.error_completion_behavior()
            .map(|_| self.completion_domain())
    }

    fn stopped_completion_domain(&self) -> Option<Domain> {
        self.stopped_completion_behavior()
            .map(|_| self.completion_domain())
    }

    fn completion_env(&self) -> Env
    where
        Self::Error: Sync,
    {
        let mut env = Env::with::<GetCompletionScheduler<Self::Error>>(self.erase())
            .merge(Env::with::<GetDomain>(self.completion_domain()));
        if let Some(behavior) = self.value_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetValue>>(behavior));
        }
        if let Some(behavior) = self.error_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetError>>(behavior));
        }
        if let Some(behavior) = self.stopped_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetStopped>>(behavior));
        }
        if let Some(domain) = self.value_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetValue>>(domain));
        }
        if let Some(domain) = self.error_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetError>>(domain));
        }
        if let Some(domain) = self.stopped_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetStopped>>(domain));
        }
        env
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static;

    fn erase(&self) -> AnyScheduler<Self::Error>
    where
        Self::Error: Sync,
    {
        AnyScheduler::new(self.clone())
    }

    fn schedule(&self) -> Schedule<Self> {
        Schedule {
            scheduler: self.clone(),
        }
    }
}

trait ErasedScheduler<E>: Send + Sync {
    fn schedule_completion(&self) -> Completion<(), E>;
    fn completion_signatures(&self) -> CompletionSignatures;
    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee;
    fn completion_behavior(&self) -> CompletionBehavior;
    fn completion_domain(&self) -> Domain;
    fn value_completion_behavior(&self) -> Option<CompletionBehavior>;
    fn error_completion_behavior(&self) -> Option<CompletionBehavior>;
    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior>;
    fn value_completion_domain(&self) -> Option<Domain>;
    fn error_completion_domain(&self) -> Option<Domain>;
    fn stopped_completion_domain(&self) -> Option<Domain>;
    fn spawn_erased(&self, job: Box<dyn FnOnce() + Send + 'static>);
}

struct ErasedSchedulerImpl<S> {
    scheduler: S,
}

impl<S, E> ErasedScheduler<E> for ErasedSchedulerImpl<S>
where
    S: Scheduler<Error = E>,
    E: Send + 'static,
{
    fn schedule_completion(&self) -> Completion<(), E> {
        self.scheduler.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.scheduler.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        self.scheduler.forward_progress_guarantee()
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        self.scheduler.completion_behavior()
    }

    fn completion_domain(&self) -> Domain {
        self.scheduler.completion_domain()
    }

    fn value_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.value_completion_behavior()
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.error_completion_behavior()
    }

    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.stopped_completion_behavior()
    }

    fn value_completion_domain(&self) -> Option<Domain> {
        self.scheduler.value_completion_domain()
    }

    fn error_completion_domain(&self) -> Option<Domain> {
        self.scheduler.error_completion_domain()
    }

    fn stopped_completion_domain(&self) -> Option<Domain> {
        self.scheduler.stopped_completion_domain()
    }

    fn spawn_erased(&self, job: Box<dyn FnOnce() + Send + 'static>) {
        let _ = self.scheduler.spawn(job);
    }
}

static NEXT_ANY_SCHEDULER_ID: AtomicUsize = AtomicUsize::new(1);

pub struct AnyScheduler<E = Infallible> {
    id: usize,
    inner: Arc<dyn ErasedScheduler<E>>,
}

impl<E> Clone for AnyScheduler<E> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            inner: self.inner.clone(),
        }
    }
}

impl<E> PartialEq for AnyScheduler<E> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<E> Eq for AnyScheduler<E> {}

impl<E> AnyScheduler<E>
where
    E: Send + 'static,
{
    pub fn new<S>(scheduler: S) -> Self
    where
        S: Scheduler<Error = E>,
    {
        Self {
            id: NEXT_ANY_SCHEDULER_ID.fetch_add(1, Ordering::Relaxed),
            inner: Arc::new(ErasedSchedulerImpl { scheduler }),
        }
    }
}

pub fn any_scheduler<S>(scheduler: S) -> AnyScheduler<S::Error>
where
    S: Scheduler,
{
    AnyScheduler::new(scheduler)
}

#[derive(Clone)]
pub struct DomainScheduler<Sched> {
    scheduler: Sched,
    domain: Domain,
}

pub fn domain_scheduler<Sched>(scheduler: Sched, domain: Domain) -> DomainScheduler<Sched>
where
    Sched: Scheduler,
{
    DomainScheduler { scheduler, domain }
}

#[derive(Clone)]
pub struct TaskScheduler<Sched> {
    scheduler: Sched,
}

pub fn task_scheduler<Sched>(scheduler: Sched) -> TaskScheduler<Sched>
where
    Sched: Scheduler,
{
    TaskScheduler { scheduler }
}

#[derive(Clone)]
pub struct CountingScheduler<Sched> {
    scheduler: Sched,
    count: Arc<AtomicUsize>,
}

pub fn counting_scheduler<Sched>(scheduler: Sched) -> CountingScheduler<Sched>
where
    Sched: Scheduler,
{
    CountingScheduler {
        scheduler,
        count: Arc::new(AtomicUsize::new(0)),
    }
}

impl<Sched> CountingScheduler<Sched> {
    pub fn schedule_count(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }
}

impl<Sched> Scheduler for DomainScheduler<Sched>
where
    Sched: Scheduler,
{
    type Error = Sched::Error;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        self.scheduler.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.scheduler.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        self.scheduler.forward_progress_guarantee()
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        self.scheduler.completion_behavior()
    }

    fn value_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.value_completion_behavior()
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.error_completion_behavior()
    }

    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.stopped_completion_behavior()
    }

    fn completion_domain(&self) -> Domain {
        self.domain.clone()
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.scheduler.spawn(f)
    }
}

impl<Sched> Scheduler for CountingScheduler<Sched>
where
    Sched: Scheduler,
{
    type Error = Sched::Error;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.scheduler.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.scheduler.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        self.scheduler.forward_progress_guarantee()
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        self.scheduler.completion_behavior()
    }

    fn value_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.value_completion_behavior()
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.error_completion_behavior()
    }

    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.stopped_completion_behavior()
    }

    fn completion_domain(&self) -> Domain {
        self.scheduler.completion_domain()
    }

    fn value_completion_domain(&self) -> Option<Domain> {
        self.scheduler.value_completion_domain()
    }

    fn error_completion_domain(&self) -> Option<Domain> {
        self.scheduler.error_completion_domain()
    }

    fn stopped_completion_domain(&self) -> Option<Domain> {
        self.scheduler.stopped_completion_domain()
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.scheduler.spawn(f)
    }
}

impl<Sched> Scheduler for TaskScheduler<Sched>
where
    Sched: Scheduler,
{
    type Error = Sched::Error;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        self.scheduler.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.scheduler.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        self.scheduler.forward_progress_guarantee()
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        self.scheduler.completion_behavior()
    }

    fn value_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.value_completion_behavior()
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.error_completion_behavior()
    }

    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.scheduler.stopped_completion_behavior()
    }

    fn completion_domain(&self) -> Domain {
        self.scheduler.completion_domain()
    }

    fn value_completion_domain(&self) -> Option<Domain> {
        self.scheduler.value_completion_domain()
    }

    fn error_completion_domain(&self) -> Option<Domain> {
        self.scheduler.error_completion_domain()
    }

    fn stopped_completion_domain(&self) -> Option<Domain> {
        self.scheduler.stopped_completion_domain()
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.scheduler.spawn(f)
    }
}

impl<E> Scheduler for AnyScheduler<E>
where
    E: Send + 'static,
{
    type Error = E;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        self.inner.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.inner.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        self.inner.forward_progress_guarantee()
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        self.inner.completion_behavior()
    }

    fn completion_domain(&self) -> Domain {
        self.inner.completion_domain()
    }

    fn value_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.inner.value_completion_behavior()
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.inner.error_completion_behavior()
    }

    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.inner.stopped_completion_behavior()
    }

    fn value_completion_domain(&self) -> Option<Domain> {
        self.inner.value_completion_domain()
    }

    fn error_completion_domain(&self) -> Option<Domain> {
        self.inner.error_completion_domain()
    }

    fn stopped_completion_domain(&self) -> Option<Domain> {
        self.inner.stopped_completion_domain()
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = mpsc::channel();
        self.inner.spawn_erased(Box::new(move || {
            let result = panic::catch_unwind(AssertUnwindSafe(f));
            let _ = tx.send(result);
        }));
        TaskHandle::Receiver(rx)
    }

    fn erase(&self) -> AnyScheduler<Self::Error>
    where
        Self::Error: Sync,
    {
        self.clone()
    }
}

pub fn get_forward_progress_guarantee<Sched>(scheduler: &Sched) -> ForwardProgressGuarantee
where
    Sched: Scheduler,
{
    scheduler.forward_progress_guarantee()
}

#[derive(Debug, Clone, Copy, Default)]
pub struct InlineScheduler;

impl Scheduler for InlineScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Value(())
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::WeaklyParallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::INLINE_COMPLETION
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        TaskHandle::Ready(panic::catch_unwind(AssertUnwindSafe(f)))
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TrampolineScheduler;

impl Scheduler for TrampolineScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Value(())
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::WeaklyParallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::INLINE_COMPLETION
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        TaskHandle::Ready(panic::catch_unwind(AssertUnwindSafe(f)))
    }
}

pub struct IntrusiveMpscQueue<T> {
    inner: Arc<Mutex<VecDeque<T>>>,
}

impl<T> Clone for IntrusiveMpscQueue<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Default for IntrusiveMpscQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> IntrusiveMpscQueue<T> {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(VecDeque::new())),
        }
    }

    pub fn push_back(&self, value: T) {
        self.inner
            .lock()
            .expect("intrusive mpsc queue poisoned")
            .push_back(value);
    }

    pub fn pop_front(&self) -> Option<T> {
        self.inner
            .lock()
            .expect("intrusive mpsc queue poisoned")
            .pop_front()
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .expect("intrusive mpsc queue poisoned")
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

struct BwosLifoState<T> {
    queue: VecDeque<T>,
    stealable: usize,
}

pub struct BwosLifoQueue<T> {
    inner: Arc<Mutex<BwosLifoState<T>>>,
    num_blocks: usize,
    block_size: usize,
}

impl<T> Clone for BwosLifoQueue<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            num_blocks: self.num_blocks,
            block_size: self.block_size,
        }
    }
}

impl<T> BwosLifoQueue<T> {
    pub fn new(num_blocks: usize, block_size: usize) -> Self {
        assert!(num_blocks > 0, "bwos lifo queue needs at least one block");
        assert!(block_size > 0, "bwos lifo queue needs non-empty blocks");
        Self {
            inner: Arc::new(Mutex::new(BwosLifoState {
                queue: VecDeque::with_capacity(num_blocks.saturating_mul(block_size)),
                stealable: 0,
            })),
            num_blocks,
            block_size,
        }
    }

    pub fn block_size(&self) -> usize {
        self.block_size
    }

    pub fn num_blocks(&self) -> usize {
        self.num_blocks
    }

    pub fn push_back(&self, value: T) -> bool {
        let mut state = self.inner.lock().expect("bwos lifo queue poisoned");
        if state.queue.len() == self.capacity() {
            return false;
        }
        if !state.queue.is_empty() && state.queue.len() % self.block_size == 0 {
            state.stealable = (state.stealable + self.block_size).min(state.queue.len());
        }
        state.queue.push_back(value);
        true
    }

    pub fn pop_back(&self) -> Option<T> {
        let mut state = self.inner.lock().expect("bwos lifo queue poisoned");
        let value = state.queue.pop_back();
        if value.is_some() && state.queue.len() < state.stealable {
            state.stealable = state.queue.len();
        }
        value
    }

    pub fn steal_front(&self) -> Option<T> {
        let mut state = self.inner.lock().expect("bwos lifo queue poisoned");
        if state.stealable == 0 {
            return None;
        }
        let value = state.queue.pop_front();
        if value.is_some() {
            state.stealable -= 1;
        }
        value
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .expect("bwos lifo queue poisoned")
            .queue
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn capacity(&self) -> usize {
        self.num_blocks * self.block_size
    }
}

pub trait ParallelSchedulerBackend: Send + Sync + 'static {
    fn schedule(&self) -> Completion<(), Infallible> {
        Completion::Value(())
    }

    fn spawn(&self, job: Box<dyn FnOnce() + Send + 'static>);

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Parallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS
    }
}

#[derive(Debug, Default)]
struct DefaultParallelSchedulerBackend;

impl ParallelSchedulerBackend for DefaultParallelSchedulerBackend {
    fn spawn(&self, job: Box<dyn FnOnce() + Send + 'static>) {
        let _ = thread::spawn(job);
    }
}

static PARALLEL_SCHEDULER_BACKEND: OnceLock<Mutex<Arc<dyn ParallelSchedulerBackend>>> =
    OnceLock::new();

fn parallel_scheduler_backend_cell() -> &'static Mutex<Arc<dyn ParallelSchedulerBackend>> {
    PARALLEL_SCHEDULER_BACKEND.get_or_init(|| Mutex::new(Arc::new(DefaultParallelSchedulerBackend)))
}

fn current_parallel_scheduler_backend() -> Arc<dyn ParallelSchedulerBackend> {
    parallel_scheduler_backend_cell()
        .lock()
        .expect("parallel scheduler backend poisoned")
        .clone()
}

pub struct ParallelSchedulerBackendGuard {
    previous: Option<Arc<dyn ParallelSchedulerBackend>>,
}

impl Drop for ParallelSchedulerBackendGuard {
    fn drop(&mut self) {
        if let Some(previous) = self.previous.take() {
            *parallel_scheduler_backend_cell()
                .lock()
                .expect("parallel scheduler backend poisoned") = previous;
        }
    }
}

pub fn replace_parallel_scheduler_backend<B>(backend: B) -> ParallelSchedulerBackendGuard
where
    B: ParallelSchedulerBackend,
{
    let mut current = parallel_scheduler_backend_cell()
        .lock()
        .expect("parallel scheduler backend poisoned");
    let previous = std::mem::replace(&mut *current, Arc::new(backend));
    ParallelSchedulerBackendGuard {
        previous: Some(previous),
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ThreadScheduler;

impl Scheduler for ThreadScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        current_parallel_scheduler_backend().schedule()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        current_parallel_scheduler_backend().forward_progress_guarantee()
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        current_parallel_scheduler_backend().completion_behavior()
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = mpsc::channel();
        current_parallel_scheduler_backend().spawn(Box::new(move || {
            let _ = tx.send(panic::catch_unwind(AssertUnwindSafe(f)));
        }));
        TaskHandle::Receiver(rx)
    }
}

pub fn get_parallel_scheduler() -> ThreadScheduler {
    ThreadScheduler
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TimedThreadScheduler;

pub trait TimedScheduler: Scheduler {
    fn now(&self) -> std::time::Instant {
        std::time::Instant::now()
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TimedThreadContext;

impl TimedThreadContext {
    pub fn new() -> Self {
        Self
    }

    pub fn scheduler(&self) -> TimedThreadScheduler {
        TimedThreadScheduler
    }

    pub fn get_scheduler(&self) -> TimedThreadScheduler {
        self.scheduler()
    }
}

impl Scheduler for TimedThreadScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Value(())
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Concurrent
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        ThreadScheduler.spawn(f)
    }
}

impl TimedScheduler for TimedThreadScheduler {}

pub fn now<Sched>(scheduler: Sched) -> std::time::Instant
where
    Sched: TimedScheduler,
{
    scheduler.now()
}

pub struct ScheduleAt<Sched> {
    scheduler: Sched,
    deadline: std::time::Instant,
}

pub fn schedule_at<Sched>(scheduler: Sched, deadline: std::time::Instant) -> ScheduleAt<Sched>
where
    Sched: TimedScheduler,
{
    ScheduleAt {
        scheduler,
        deadline,
    }
}

pub fn schedule_after<Sched>(scheduler: Sched, duration: std::time::Duration) -> ScheduleAt<Sched>
where
    Sched: TimedScheduler,
{
    let deadline = scheduler.now() + duration;
    schedule_at(scheduler, deadline)
}

fn wait_until_or_stop(deadline: std::time::Instant, stop_token: StopToken) -> bool {
    if stop_token.stop_requested() {
        return true;
    }

    let state = Arc::new((Mutex::new(false), Condvar::new()));
    let callback = stop_token.register_callback({
        let state = state.clone();
        move || {
            let (lock, wake) = &*state;
            let mut stopped = lock.lock().expect("timed scheduler stop wait poisoned");
            *stopped = true;
            wake.notify_all();
        }
    });

    let (lock, wake) = &*state;
    let mut stopped = lock.lock().expect("timed scheduler stop wait poisoned");
    while !*stopped {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            break;
        }

        let (next_stopped, _) = wake
            .wait_timeout(stopped, remaining)
            .expect("timed scheduler stop wait poisoned");
        stopped = next_stopped;
    }

    let observed_stop = *stopped;
    drop(stopped);
    drop(callback);
    observed_stop || stop_token.stop_requested()
}

impl<Sched> Sender for ScheduleAt<Sched>
where
    Sched: TimedScheduler,
    Sched::Error: Sync,
{
    type Output = ();
    type Error = Sched::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.scheduler.completion_env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.scheduler.completion_signatures()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let stop_token = env.query::<GetStopToken>().unwrap_or_default();
        if stop_token.stop_requested() {
            return Completion::Stopped;
        }

        match self.scheduler.schedule_completion() {
            Completion::Value(()) => {
                let deadline = self.deadline;
                let stopped = self
                    .scheduler
                    .spawn(move || wait_until_or_stop(deadline, stop_token))
                    .join();

                if stopped {
                    Completion::Stopped
                } else {
                    Completion::Value(())
                }
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

type IoUringTask = Box<dyn FnOnce() + Send + 'static>;

#[derive(Default)]
struct IoUringState {
    queue: VecDeque<IoUringTask>,
    running: bool,
    stopped: bool,
}

#[derive(Default)]
struct IoUringInner {
    state: Mutex<IoUringState>,
    ready: Condvar,
}

#[derive(Clone, Default)]
pub struct IoUringContext {
    inner: Arc<IoUringInner>,
}

impl IoUringContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn scheduler(&self) -> IoUringScheduler {
        IoUringScheduler {
            inner: self.inner.clone(),
        }
    }

    pub fn get_scheduler(&self) -> IoUringScheduler {
        self.scheduler()
    }

    pub fn is_running(&self) -> bool {
        self.inner
            .state
            .lock()
            .expect("io_uring context poisoned")
            .running
    }

    pub fn stop_requested(&self) -> bool {
        self.inner
            .state
            .lock()
            .expect("io_uring context poisoned")
            .stopped
    }

    pub fn request_stop(&self) {
        let mut state = self.inner.state.lock().expect("io_uring context poisoned");
        state.stopped = true;
        drop(state);
        self.inner.ready.notify_all();
    }

    pub fn reset(&self) {
        let mut state = self.inner.state.lock().expect("io_uring context poisoned");
        state.stopped = false;
        drop(state);
        self.inner.ready.notify_all();
    }

    pub fn run_until_empty(&self) {
        run_io_uring_loop(
            self.inner.clone(),
            IoUringRunMode::UntilEmpty,
            StopToken::Never,
            false,
        );
    }

    pub fn run_until_stopped(&self) {
        run_io_uring_loop(
            self.inner.clone(),
            IoUringRunMode::UntilStopped,
            StopToken::Never,
            false,
        );
    }

    pub fn run(&self) -> IoUringRun {
        IoUringRun {
            inner: self.inner.clone(),
        }
    }

    pub fn run_until_empty_sender(&self) -> IoUringRunUntilEmpty {
        IoUringRunUntilEmpty {
            inner: self.inner.clone(),
        }
    }
}

#[derive(Clone)]
pub struct IoUringScheduler {
    inner: Arc<IoUringInner>,
}

impl Scheduler for IoUringScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        if self
            .inner
            .state
            .lock()
            .expect("io_uring context poisoned")
            .stopped
        {
            Completion::Stopped
        } else {
            Completion::Value(())
        }
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Concurrent
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS_AFFINE
    }

    fn completion_domain(&self) -> Domain {
        Domain::named("io_uring_context")
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = mpsc::channel();
        let task = Box::new(move || {
            let result = panic::catch_unwind(AssertUnwindSafe(f));
            let _ = tx.send(result);
        });
        self.inner
            .state
            .lock()
            .expect("io_uring context poisoned")
            .queue
            .push_back(task);
        self.inner.ready.notify_one();
        TaskHandle::Receiver(rx)
    }
}

impl TimedScheduler for IoUringScheduler {}

enum IoUringRunMode {
    UntilEmpty,
    UntilStopped,
}

fn run_io_uring_loop(
    inner: Arc<IoUringInner>,
    mode: IoUringRunMode,
    stop_token: StopToken,
    request_context_stop_on_receiver_stop: bool,
) {
    let callback = stop_token.register_callback({
        let inner = inner.clone();
        move || inner.ready.notify_all()
    });

    let mut saw_work = false;
    let mut waited_for_initial_work = false;
    let mut state = inner.state.lock().expect("io_uring context poisoned");
    state.running = true;
    inner.ready.notify_all();

    loop {
        if stop_token.stop_requested() {
            if request_context_stop_on_receiver_stop {
                state.stopped = true;
            }
            break;
        }

        if let Some(task) = state.queue.pop_front() {
            saw_work = true;
            drop(state);
            task();
            state = inner.state.lock().expect("io_uring context poisoned");
            continue;
        }

        match mode {
            IoUringRunMode::UntilEmpty => {
                if saw_work || waited_for_initial_work || state.stopped {
                    break;
                }
                waited_for_initial_work = true;
                let (next_state, _) = inner
                    .ready
                    .wait_timeout(state, std::time::Duration::from_millis(20))
                    .expect("io_uring context poisoned");
                state = next_state;
            }
            IoUringRunMode::UntilStopped => {
                if state.stopped {
                    break;
                }
                let (next_state, _) = inner
                    .ready
                    .wait_timeout(state, std::time::Duration::from_millis(10))
                    .expect("io_uring context poisoned");
                state = next_state;
            }
        }
    }

    state.running = false;
    drop(state);
    drop(callback);
    inner.ready.notify_all();
}

pub struct IoUringRun {
    inner: Arc<IoUringInner>,
}

impl Sender for IoUringRun {
    type Output = ();
    type Error = Infallible;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let stop_token = env.query::<GetStopToken>().unwrap_or_default();
        run_io_uring_loop(self.inner, IoUringRunMode::UntilStopped, stop_token, true);
        Completion::Value(())
    }
}

pub struct IoUringRunUntilEmpty {
    inner: Arc<IoUringInner>,
}

impl Sender for IoUringRunUntilEmpty {
    type Output = ();
    type Error = Infallible;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let stop_token = env.query::<GetStopToken>().unwrap_or_default();
        run_io_uring_loop(self.inner, IoUringRunMode::UntilEmpty, stop_token, false);
        Completion::Value(())
    }
}

type ImpulseTask = Box<dyn FnOnce() + Send + 'static>;

#[derive(Clone, Default)]
pub struct ImpulseScheduler {
    tasks: Arc<Mutex<VecDeque<ImpulseTask>>>,
}

impl ImpulseScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn start_next(&self) -> bool {
        let task = self
            .tasks
            .lock()
            .expect("impulse scheduler poisoned")
            .pop_front();
        match task {
            Some(task) => {
                task();
                true
            }
            None => false,
        }
    }

    pub fn drain(&self) -> usize {
        let mut count = 0;
        while self.start_next() {
            count += 1;
        }
        count
    }

    pub fn pending_len(&self) -> usize {
        self.tasks.lock().expect("impulse scheduler poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.pending_len() == 0
    }
}

impl Scheduler for ImpulseScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Value(())
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = mpsc::channel();
        self.tasks
            .lock()
            .expect("impulse scheduler poisoned")
            .push_back(Box::new(move || {
                let result = panic::catch_unwind(AssertUnwindSafe(f));
                let _ = tx.send(result);
            }));
        TaskHandle::Receiver(rx)
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::WeaklyParallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS_AFFINE
    }
}

type SingleThreadJob = Box<dyn FnOnce() + Send + 'static>;

enum SingleThreadMessage {
    Job(SingleThreadJob),
    Shutdown,
}

struct SingleThreadInner {
    tx: mpsc::Sender<SingleThreadMessage>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for SingleThreadInner {
    fn drop(&mut self) {
        let _ = self.tx.send(SingleThreadMessage::Shutdown);
        if let Some(worker) = self.worker.lock().expect("single thread poisoned").take() {
            let _ = worker.join();
        }
    }
}

#[derive(Clone)]
pub struct SingleThreadScheduler {
    inner: Arc<SingleThreadInner>,
}

pub struct SingleThreadContext {
    inner: Arc<SingleThreadInner>,
}

impl SingleThreadContext {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel::<SingleThreadMessage>();
        let worker = thread::spawn(move || {
            while let Ok(message) = rx.recv() {
                match message {
                    SingleThreadMessage::Job(job) => job(),
                    SingleThreadMessage::Shutdown => break,
                }
            }
        });
        Self {
            inner: Arc::new(SingleThreadInner {
                tx,
                worker: Mutex::new(Some(worker)),
            }),
        }
    }

    pub fn scheduler(&self) -> SingleThreadScheduler {
        SingleThreadScheduler {
            inner: self.inner.clone(),
        }
    }

    pub fn get_scheduler(&self) -> SingleThreadScheduler {
        self.scheduler()
    }
}

impl Default for SingleThreadContext {
    fn default() -> Self {
        Self::new()
    }
}

impl Scheduler for SingleThreadScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Value(())
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Concurrent
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS_AFFINE
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = mpsc::channel();
        let job = Box::new(move || {
            let result = panic::catch_unwind(AssertUnwindSafe(f));
            let _ = tx.send(result);
        });
        self.inner
            .tx
            .send(SingleThreadMessage::Job(job))
            .expect("single thread context is shut down");
        TaskHandle::Receiver(rx)
    }
}

#[derive(Debug, Clone)]
pub struct ErrorScheduler<E> {
    error: E,
}

pub fn error_scheduler<E>(error: E) -> ErrorScheduler<E> {
    ErrorScheduler { error }
}

impl<E> Scheduler for ErrorScheduler<E>
where
    E: Clone + Send + Sync + 'static,
{
    type Error = E;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Error(self.error.clone())
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        CompletionSignatures::new([
            CompletionSignature::error::<E>(),
            CompletionSignature::stopped(),
        ])
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::WeaklyParallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::INLINE_COMPLETION
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        Some(CompletionBehavior::INLINE_COMPLETION)
    }

    fn spawn<F, T>(&self, _f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        panic!("error scheduler cannot spawn work")
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct StoppedScheduler;

pub fn stopped_scheduler() -> StoppedScheduler {
    StoppedScheduler
}

impl Scheduler for StoppedScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Stopped
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        CompletionSignatures::stopped()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::WeaklyParallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::INLINE_COMPLETION
    }

    fn spawn<F, T>(&self, _f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        panic!("stopped scheduler cannot spawn work")
    }
}

enum PoolMessage {
    Job(Box<dyn FnOnce() + Send + 'static>),
}

struct PoolState {
    queue: VecDeque<PoolMessage>,
    targeted: Vec<VecDeque<PoolMessage>>,
    shutdown: bool,
}

struct PoolInner {
    state: Mutex<PoolState>,
    ready: Condvar,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl Drop for PoolInner {
    fn drop(&mut self) {
        {
            let mut state = self.state.lock().expect("pool state poisoned");
            state.shutdown = true;
            state.queue.clear();
            for queue in &mut state.targeted {
                queue.clear();
            }
        }
        self.ready.notify_all();

        for worker in self
            .workers
            .lock()
            .expect("pool workers poisoned")
            .drain(..)
        {
            let _ = worker.join();
        }
    }
}

#[derive(Clone)]
pub struct StaticThreadPool {
    inner: Arc<PoolInner>,
}

impl StaticThreadPool {
    pub fn new(threads: usize) -> Self {
        let threads = threads.max(1);
        let inner = Arc::new(PoolInner {
            state: Mutex::new(PoolState {
                queue: VecDeque::new(),
                targeted: (0..threads).map(|_| VecDeque::new()).collect(),
                shutdown: false,
            }),
            ready: Condvar::new(),
            workers: Mutex::new(Vec::with_capacity(threads)),
        });

        let mut workers = inner.workers.lock().expect("pool workers poisoned");
        for index in 0..threads {
            let worker_inner = inner.clone();
            workers.push(thread::spawn(move || worker_loop(worker_inner, index)));
        }
        drop(workers);

        Self { inner }
    }

    pub fn scheduler(&self) -> Self {
        self.clone()
    }

    pub fn get_scheduler(&self) -> Self {
        self.scheduler()
    }

    pub fn get_scheduler_on_thread(&self, index: usize) -> StaticThreadPoolThreadScheduler {
        let thread_count = self.thread_count();
        assert!(index < thread_count, "thread index out of range");
        StaticThreadPoolThreadScheduler {
            inner: self.inner.clone(),
            index,
        }
    }

    pub fn thread_count(&self) -> usize {
        self.inner
            .workers
            .lock()
            .expect("pool workers poisoned")
            .len()
    }

    pub fn available_parallelism(&self) -> usize {
        self.thread_count()
    }
}

impl Default for StaticThreadPool {
    fn default() -> Self {
        let threads = thread::available_parallelism()
            .map(|count| count.get())
            .unwrap_or(1);
        Self::new(threads)
    }
}

fn worker_loop(inner: Arc<PoolInner>, index: usize) {
    loop {
        let message = {
            let mut state = inner.state.lock().expect("pool state poisoned");
            loop {
                if state.shutdown {
                    return;
                }

                if let Some(message) = state.targeted[index].pop_front() {
                    break message;
                }

                if let Some(message) = state.queue.pop_front() {
                    break message;
                }

                state = inner.ready.wait(state).expect("pool state poisoned");
            }
        };

        match message {
            PoolMessage::Job(job) => job(),
        }
    }
}

fn enqueue_pool_job<F, T>(inner: Arc<PoolInner>, target: Option<usize>, f: F) -> TaskHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    let job = Box::new(move || {
        let result = panic::catch_unwind(AssertUnwindSafe(f));
        let _ = tx.send(result);
    });

    {
        let mut state = inner.state.lock().expect("pool state poisoned");
        assert!(!state.shutdown, "cannot schedule on a stopped thread pool");
        match target {
            Some(index) => state.targeted[index].push_back(PoolMessage::Job(job)),
            None => state.queue.push_back(PoolMessage::Job(job)),
        }
    }
    if target.is_some() {
        inner.ready.notify_all();
    } else {
        inner.ready.notify_one();
    }

    TaskHandle::Receiver(rx)
}

impl Scheduler for StaticThreadPool {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Value(())
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Parallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS
    }

    fn completion_domain(&self) -> Domain {
        Domain::named("static_thread_pool")
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        enqueue_pool_job(self.inner.clone(), None, f)
    }
}

#[derive(Clone)]
pub struct StaticThreadPoolThreadScheduler {
    inner: Arc<PoolInner>,
    index: usize,
}

impl Scheduler for StaticThreadPoolThreadScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        Completion::Value(())
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Concurrent
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS_AFFINE
    }

    fn completion_domain(&self) -> Domain {
        Domain::named("static_thread_pool")
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        enqueue_pool_job(self.inner.clone(), Some(self.index), f)
    }
}

macro_rules! provider_thread_pool {
    ($pool:ident, $thread_scheduler:ident, $domain:literal) => {
        #[derive(Clone)]
        pub struct $pool {
            inner: StaticThreadPool,
        }

        impl $pool {
            pub fn new(threads: usize) -> Self {
                Self {
                    inner: StaticThreadPool::new(threads),
                }
            }

            pub fn scheduler(&self) -> Self {
                self.clone()
            }

            pub fn get_scheduler(&self) -> Self {
                self.scheduler()
            }

            pub fn get_scheduler_on_thread(&self, index: usize) -> $thread_scheduler {
                $thread_scheduler {
                    inner: self.inner.get_scheduler_on_thread(index),
                }
            }

            pub fn thread_count(&self) -> usize {
                self.inner.thread_count()
            }

            pub fn available_parallelism(&self) -> usize {
                self.inner.available_parallelism()
            }
        }

        impl Default for $pool {
            fn default() -> Self {
                Self {
                    inner: StaticThreadPool::default(),
                }
            }
        }

        impl Scheduler for $pool {
            type Error = Infallible;

            fn schedule_completion(&self) -> Completion<(), Self::Error> {
                self.inner.schedule_completion()
            }

            fn completion_signatures(&self) -> CompletionSignatures {
                self.inner.completion_signatures()
            }

            fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
                ForwardProgressGuarantee::Parallel
            }

            fn completion_behavior(&self) -> CompletionBehavior {
                CompletionBehavior::ASYNCHRONOUS
            }

            fn completion_domain(&self) -> Domain {
                Domain::named($domain)
            }

            fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
            where
                F: FnOnce() -> T + Send + 'static,
                T: Send + 'static,
            {
                self.inner.spawn(f)
            }
        }

        #[derive(Clone)]
        pub struct $thread_scheduler {
            inner: StaticThreadPoolThreadScheduler,
        }

        impl Scheduler for $thread_scheduler {
            type Error = Infallible;

            fn schedule_completion(&self) -> Completion<(), Self::Error> {
                self.inner.schedule_completion()
            }

            fn completion_signatures(&self) -> CompletionSignatures {
                self.inner.completion_signatures()
            }

            fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
                ForwardProgressGuarantee::Concurrent
            }

            fn completion_behavior(&self) -> CompletionBehavior {
                CompletionBehavior::ASYNCHRONOUS_AFFINE
            }

            fn completion_domain(&self) -> Domain {
                Domain::named($domain)
            }

            fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
            where
                F: FnOnce() -> T + Send + 'static,
                T: Send + 'static,
            {
                self.inner.spawn(f)
            }
        }
    };
}

provider_thread_pool!(
    AsioThreadPool,
    AsioThreadPoolThreadScheduler,
    "asio_thread_pool"
);
provider_thread_pool!(
    TaskflowThreadPool,
    TaskflowThreadPoolThreadScheduler,
    "taskflow_thread_pool"
);
provider_thread_pool!(
    TbbThreadPool,
    TbbThreadPoolThreadScheduler,
    "tbb_thread_pool"
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsioErrorCode {
    Success,
    OperationAborted,
    OperationCanceled,
    NotEnoughMemory,
    Other(&'static str),
}

impl AsioErrorCode {
    pub fn is_success(self) -> bool {
        matches!(self, Self::Success)
    }

    pub fn is_cancellation(self) -> bool {
        matches!(self, Self::OperationAborted | Self::OperationCanceled)
    }
}

impl std::fmt::Display for AsioErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Success => f.write_str("success"),
            Self::OperationAborted => f.write_str("operation aborted"),
            Self::OperationCanceled => f.write_str("operation canceled"),
            Self::NotEnoughMemory => f.write_str("not enough memory"),
            Self::Other(message) => f.write_str(message),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsioSystemError {
    code: AsioErrorCode,
}

impl AsioSystemError {
    pub fn new(code: AsioErrorCode) -> Self {
        Self { code }
    }

    pub fn code(&self) -> AsioErrorCode {
        self.code
    }
}

impl std::fmt::Display for AsioSystemError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "asio system error: {}", self.code)
    }
}

impl std::error::Error for AsioSystemError {}

impl From<AsioErrorCode> for AsioSystemError {
    fn from(code: AsioErrorCode) -> Self {
        Self::new(code)
    }
}

impl From<Infallible> for AsioSystemError {
    fn from(error: Infallible) -> Self {
        match error {}
    }
}

#[derive(Clone)]
pub struct AsioInitiate<F> {
    initiate: F,
}

pub fn asio_initiate<F, S>(initiate: F) -> AsioInitiate<F>
where
    F: FnOnce() -> S,
    S: Sender,
{
    AsioInitiate { initiate }
}

impl<F, S> Sender for AsioInitiate<F>
where
    F: FnOnce() -> S,
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Into<AsioSystemError> + 'static,
{
    type Output = S::Output;
    type Error = AsioSystemError;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::new([
            CompletionSignature::value::<Self::Output>(),
            CompletionSignature::error::<Self::Error>(),
            CompletionSignature::stopped(),
        ])
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let sender = match panic::catch_unwind(AssertUnwindSafe(self.initiate)) {
            Ok(sender) => sender,
            Err(_) => {
                return Completion::Error(AsioSystemError::new(AsioErrorCode::Other(
                    "initiation panic",
                )));
            }
        };

        match sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct AsioPost<Sched> {
    scheduler: Sched,
}

pub fn asio_post<Sched>(scheduler: Sched) -> AsioPost<Sched>
where
    Sched: Scheduler,
{
    AsioPost { scheduler }
}

impl<Sched> Sender for AsioPost<Sched>
where
    Sched: Scheduler,
    Sched::Error: Into<AsioSystemError> + Sync,
{
    type Output = ();
    type Error = AsioSystemError;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        let mut env = Env::with::<GetDomain>(self.scheduler.completion_domain());
        if let Some(behavior) = self.scheduler.value_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetValue>>(behavior));
        }
        if let Some(behavior) = self.scheduler.error_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetError>>(behavior));
        }
        if let Some(behavior) = self.scheduler.stopped_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetStopped>>(behavior));
        }
        if let Some(domain) = self.scheduler.value_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetValue>>(domain));
        }
        if let Some(domain) = self.scheduler.error_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetError>>(domain));
        }
        if let Some(domain) = self.scheduler.stopped_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetStopped>>(domain));
        }
        env
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let scheduler_signatures = self.scheduler.completion_signatures();
        let mut signatures = CompletionSignatures::empty();
        if scheduler_signatures.count(CompletionDisposition::Value) != 0 {
            signatures = signatures.union(&CompletionSignatures::value::<Self::Output>());
        }
        if scheduler_signatures.count(CompletionDisposition::Error) != 0 {
            signatures = signatures.union(&CompletionSignatures::error::<Self::Error>());
        }
        if scheduler_signatures.sends_stopped() {
            signatures = signatures.union(&CompletionSignatures::stopped());
        }
        signatures
    }

    fn submit_with_env(self, _env: Env) -> Completion<Self::Output, Self::Error> {
        match self.scheduler.schedule_completion() {
            Completion::Value(()) => Completion::Value(self.scheduler.spawn(|| ()).join()),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct AsioTimerWait<Sched> {
    scheduler: Sched,
    deadline: std::time::Instant,
}

pub fn asio_timer_wait_at<Sched>(
    scheduler: Sched,
    deadline: std::time::Instant,
) -> AsioTimerWait<Sched>
where
    Sched: TimedScheduler,
{
    AsioTimerWait {
        scheduler,
        deadline,
    }
}

pub fn asio_timer_wait_after<Sched>(
    scheduler: Sched,
    duration: std::time::Duration,
) -> AsioTimerWait<Sched>
where
    Sched: TimedScheduler,
{
    let deadline = scheduler.now() + duration;
    asio_timer_wait_at(scheduler, deadline)
}

impl<Sched> Sender for AsioTimerWait<Sched>
where
    Sched: TimedScheduler,
    Sched::Error: Into<AsioSystemError> + Sync,
{
    type Output = AsioErrorCode;
    type Error = AsioSystemError;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        let mut env = Env::with::<GetDomain>(self.scheduler.completion_domain());
        if let Some(behavior) = self.scheduler.value_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetValue>>(behavior));
        }
        if let Some(behavior) = self.scheduler.error_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetError>>(behavior));
        }
        if let Some(behavior) = self.scheduler.stopped_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetStopped>>(behavior));
        }
        if let Some(domain) = self.scheduler.value_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetValue>>(domain));
        }
        if let Some(domain) = self.scheduler.error_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetError>>(domain));
        }
        if let Some(domain) = self.scheduler.stopped_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetStopped>>(domain));
        }
        env
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::new([
            CompletionSignature::value::<Self::Output>(),
            CompletionSignature::error::<Self::Error>(),
            CompletionSignature::stopped(),
        ])
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let stop_token = env.query::<GetStopToken>().unwrap_or_default();
        match self.scheduler.schedule_completion() {
            Completion::Value(()) => {
                let deadline = self.deadline;
                let stopped = self
                    .scheduler
                    .spawn(move || wait_until_or_stop(deadline, stop_token))
                    .join();
                if stopped {
                    Completion::Value(AsioErrorCode::OperationAborted)
                } else {
                    Completion::Value(AsioErrorCode::Success)
                }
            }
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct AsioCompletionToken<S> {
    sender: S,
}

pub fn asio_completion_token<S>(sender: S) -> AsioCompletionToken<S>
where
    S: Sender,
{
    AsioCompletionToken { sender }
}

impl<S> Sender for AsioCompletionToken<S>
where
    S: Sender,
    S::Output: Send + 'static,
    S::Error: Into<AsioSystemError> + 'static,
{
    type Output = S::Output;
    type Error = AsioSystemError;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let source = self.sender.completion_signatures_with_env(env);
        let mut signatures = CompletionSignatures::empty();
        if source.count(CompletionDisposition::Value) != 0 {
            signatures = signatures
                .union(&CompletionSignatures::value::<Self::Output>())
                .union(&CompletionSignatures::stopped());
        }
        if source.count(CompletionDisposition::Error) != 0 {
            signatures = signatures.union(&CompletionSignatures::error::<Self::Error>());
        }
        if source.sends_stopped() {
            signatures = signatures.union(&CompletionSignatures::stopped());
        }
        signatures
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(value),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct AsioCatchUnwind<S> {
    sender: S,
}

pub fn asio_catch_unwind<S>(sender: S) -> AsioCatchUnwind<S>
where
    S: Sender,
{
    AsioCatchUnwind { sender }
}

impl<S> Sender for AsioCatchUnwind<S>
where
    S: Sender,
    S::Output: 'static,
    S::Error: Into<AsioSystemError> + 'static,
{
    type Output = S::Output;
    type Error = AsioSystemError;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let source = self.sender.completion_signatures_with_env(env);
        let mut signatures = CompletionSignatures::error::<Self::Error>();
        if source.count(CompletionDisposition::Value) != 0 {
            signatures = signatures.union(&CompletionSignatures::value::<Self::Output>());
        }
        if source.sends_stopped() {
            signatures = signatures.union(&CompletionSignatures::stopped());
        }
        signatures
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let sender = self.sender;
        match panic::catch_unwind(AssertUnwindSafe(move || sender.submit_with_env(env))) {
            Ok(Completion::Value(value)) => Completion::Value(value),
            Ok(Completion::Error(error)) => Completion::Error(error.into()),
            Ok(Completion::Stopped) => Completion::Stopped,
            Err(_) => Completion::Error(AsioSystemError::new(AsioErrorCode::Other(
                "completion panic",
            ))),
        }
    }
}

#[derive(Clone)]
pub struct AsioStopCallback<S, F> {
    sender: S,
    callback: F,
}

pub fn asio_stop_callback<S, F>(sender: S, callback: F) -> AsioStopCallback<S, F>
where
    S: Sender,
    F: Fn() + Send + Sync + 'static,
{
    AsioStopCallback { sender, callback }
}

impl<S, F> Sender for AsioStopCallback<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: Fn() + Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let stop_callback = env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .register_callback(self.callback);
        let completion = self.sender.submit_with_env(env);
        drop(stop_callback);
        completion
    }
}

pub trait AsioUseSenderOutput: Send + 'static {
    type Output: Send + 'static;

    fn into_use_sender_completion(self) -> Completion<Self::Output, AsioSystemError>;
}

fn asio_use_sender_completion<T>(code: AsioErrorCode, value: T) -> Completion<T, AsioSystemError> {
    if code.is_success() {
        Completion::Value(value)
    } else if code.is_cancellation() {
        Completion::Stopped
    } else {
        Completion::Error(AsioSystemError::new(code))
    }
}

impl AsioUseSenderOutput for () {
    type Output = ();

    fn into_use_sender_completion(self) -> Completion<Self::Output, AsioSystemError> {
        Completion::Value(())
    }
}

impl AsioUseSenderOutput for AsioErrorCode {
    type Output = ();

    fn into_use_sender_completion(self) -> Completion<Self::Output, AsioSystemError> {
        asio_use_sender_completion(self, ())
    }
}

impl<T> AsioUseSenderOutput for (AsioErrorCode, T)
where
    T: Send + 'static,
{
    type Output = T;

    fn into_use_sender_completion(self) -> Completion<Self::Output, AsioSystemError> {
        let (code, value) = self;
        asio_use_sender_completion(code, value)
    }
}

impl<T> AsioUseSenderOutput for Result<T, AsioErrorCode>
where
    T: Send + 'static,
{
    type Output = T;

    fn into_use_sender_completion(self) -> Completion<Self::Output, AsioSystemError> {
        match self {
            Ok(value) => Completion::Value(value),
            Err(code) if code.is_cancellation() => Completion::Stopped,
            Err(code) => Completion::Error(AsioSystemError::new(code)),
        }
    }
}

#[derive(Clone)]
pub struct AsioUseSender<S> {
    sender: S,
}

pub fn asio_use_sender<S>(sender: S) -> AsioUseSender<S>
where
    S: Sender,
    S::Output: AsioUseSenderOutput,
{
    AsioUseSender { sender }
}

impl<S> Sender for AsioUseSender<S>
where
    S: Sender,
    S::Output: AsioUseSenderOutput,
    S::Error: Into<AsioSystemError> + 'static,
{
    type Output = <S::Output as AsioUseSenderOutput>::Output;
    type Error = AsioSystemError;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let source = self.sender.completion_signatures_with_env(env);
        let mut signatures = CompletionSignatures::empty();
        if source.count(CompletionDisposition::Value) != 0 {
            signatures = signatures
                .union(&CompletionSignatures::value::<Self::Output>())
                .union(&CompletionSignatures::error::<Self::Error>())
                .union(&CompletionSignatures::stopped());
        }
        if source.count(CompletionDisposition::Error) != 0 {
            signatures = signatures.union(&CompletionSignatures::error::<Self::Error>());
        }
        if source.sends_stopped() {
            signatures = signatures.union(&CompletionSignatures::stopped());
        }
        signatures
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => value.into_use_sender_completion(),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct WindowsThreadPool {
    inner: StaticThreadPool,
    min_threads: usize,
    max_threads: usize,
}

impl WindowsThreadPool {
    pub fn new() -> Self {
        let max_threads = thread::available_parallelism()
            .map(|count| count.get())
            .unwrap_or(1);
        Self::with_limits(1, max_threads)
    }

    pub fn with_limits(min_threads: usize, max_threads: usize) -> Self {
        let min_threads = min_threads.max(1);
        let max_threads = max_threads.max(min_threads);
        Self {
            inner: StaticThreadPool::new(max_threads),
            min_threads,
            max_threads,
        }
    }

    pub fn scheduler(&self) -> WindowsThreadPoolScheduler {
        WindowsThreadPoolScheduler {
            inner: self.inner.clone(),
        }
    }

    pub fn get_scheduler(&self) -> WindowsThreadPoolScheduler {
        self.scheduler()
    }

    pub fn min_threads(&self) -> usize {
        self.min_threads
    }

    pub fn max_threads(&self) -> usize {
        self.max_threads
    }

    pub fn thread_count(&self) -> usize {
        self.inner.thread_count()
    }

    pub fn available_parallelism(&self) -> usize {
        self.inner.available_parallelism()
    }
}

impl Default for WindowsThreadPool {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct WindowsThreadPoolScheduler {
    inner: StaticThreadPool,
}

impl Scheduler for WindowsThreadPoolScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        self.inner.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.inner.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Parallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS
    }

    fn completion_domain(&self) -> Domain {
        Domain::named("windows_thread_pool")
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.inner.spawn(f)
    }
}

impl TimedScheduler for WindowsThreadPoolScheduler {}

#[derive(Clone)]
pub struct NvexecStreamContext {
    scheduler: NvexecStreamScheduler,
}

impl NvexecStreamContext {
    pub fn new() -> Self {
        let threads = thread::available_parallelism()
            .map(|count| count.get())
            .unwrap_or(1);
        Self::with_threads(threads)
    }

    pub fn with_threads(threads: usize) -> Self {
        Self {
            scheduler: NvexecStreamScheduler {
                inner: StaticThreadPool::new(threads),
            },
        }
    }

    pub fn scheduler(&self) -> NvexecStreamScheduler {
        self.scheduler.clone()
    }

    pub fn get_scheduler(&self) -> NvexecStreamScheduler {
        self.scheduler()
    }
}

impl Default for NvexecStreamContext {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct NvexecStreamScheduler {
    inner: StaticThreadPool,
}

impl Scheduler for NvexecStreamScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        self.inner.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.inner.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        ForwardProgressGuarantee::Parallel
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        CompletionBehavior::ASYNCHRONOUS_AFFINE
    }

    fn completion_domain(&self) -> Domain {
        Domain::named("nvexec_stream")
    }

    fn completion_env(&self) -> Env
    where
        Self::Error: Sync,
    {
        let context: Arc<dyn CompletionExecutionContext> = Arc::new(NvexecGpuCompletionContext);
        let mut env = Env::with::<GetCompletionScheduler<Self::Error>>(self.erase())
            .merge(Env::with::<GetDomain>(self.completion_domain()))
            .merge(Env::with::<GetCompletionExecutionContext>(context));
        if let Some(behavior) = self.value_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetValue>>(behavior));
        }
        if let Some(behavior) = self.error_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetError>>(behavior));
        }
        if let Some(behavior) = self.stopped_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetStopped>>(behavior));
        }
        if let Some(domain) = self.value_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetValue>>(domain));
        }
        if let Some(domain) = self.error_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetError>>(domain));
        }
        if let Some(domain) = self.stopped_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetStopped>>(domain));
        }
        env
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.inner.spawn(move || with_nvexec_gpu_context(f))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NvexecLaunchConfig {
    pub grid_size: usize,
    pub block_size: usize,
}

pub struct NvexecLaunch<S, F> {
    sender: S,
    config: NvexecLaunchConfig,
    f: F,
}

pub fn nvexec_launch<S, F>(sender: S, config: NvexecLaunchConfig, f: F) -> NvexecLaunch<S, F>
where
    S: Sender,
    F: FnOnce(NvexecLaunchConfig, &mut S::Output),
{
    NvexecLaunch { sender, config, f }
}

impl<S, F> Sender for NvexecLaunch<S, F>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    F: FnOnce(NvexecLaunchConfig, &mut S::Output),
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(mut value) => {
                with_nvexec_gpu_context(|| (self.f)(self.config, &mut value));
                Completion::Value(value)
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct NvexecReduceSum<S, T> {
    sender: S,
    init: T,
}

pub fn nvexec_reduce<S, T>(sender: S, init: T) -> NvexecReduceSum<S, T>
where
    S: Sender,
    S::Output: IntoIterator,
{
    NvexecReduceSum { sender, init }
}

impl<S, T> Sender for NvexecReduceSum<S, T>
where
    S: Sender,
    S::Output: IntoIterator + 'static,
    <S::Output as IntoIterator>::Item: Into<T>,
    S::Error: 'static,
    T: std::ops::Add<Output = T> + Clone + 'static,
{
    type Output = T;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(values) => Completion::Value(with_nvexec_gpu_context(|| {
                values
                    .into_iter()
                    .fold(self.init, |acc, value| acc + value.into())
            })),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct NvexecReduceWith<S, T, F> {
    sender: S,
    init: T,
    f: F,
}

pub fn nvexec_reduce_with<S, T, F>(sender: S, init: T, f: F) -> NvexecReduceWith<S, T, F>
where
    S: Sender,
    S::Output: IntoIterator,
    F: FnMut(T, <S::Output as IntoIterator>::Item) -> T,
{
    NvexecReduceWith { sender, init, f }
}

impl<S, T, F> Sender for NvexecReduceWith<S, T, F>
where
    S: Sender,
    S::Output: IntoIterator + 'static,
    S::Error: 'static,
    T: Clone + 'static,
    F: FnMut(T, <S::Output as IntoIterator>::Item) -> T,
{
    type Output = T;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(values) => {
                let mut f = self.f;
                Completion::Value(with_nvexec_gpu_context(|| {
                    values
                        .into_iter()
                        .fold(self.init, |acc, value| f(acc, value))
                }))
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NvtxEventKind {
    Push,
    Pop,
    ScopedEnter,
    ScopedExit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NvtxEvent {
    pub kind: NvtxEventKind,
    pub name: Option<String>,
}

#[derive(Clone, Default)]
pub struct NvtxLog {
    events: Arc<Mutex<Vec<NvtxEvent>>>,
}

impl NvtxLog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn events(&self) -> Vec<NvtxEvent> {
        self.events.lock().expect("nvtx log poisoned").clone()
    }

    pub fn clear(&self) {
        self.events.lock().expect("nvtx log poisoned").clear();
    }

    pub fn len(&self) -> usize {
        self.events.lock().expect("nvtx log poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn record(&self, kind: NvtxEventKind, name: Option<String>) {
        self.events
            .lock()
            .expect("nvtx log poisoned")
            .push(NvtxEvent { kind, name });
    }
}

pub struct NvtxMark<S> {
    sender: S,
    event: NvtxEvent,
    log: NvtxLog,
}

pub fn nvexec_nvtx_push<S, N>(sender: S, name: N, log: NvtxLog) -> NvtxMark<S>
where
    S: Sender,
    N: Into<String>,
{
    NvtxMark {
        sender,
        event: NvtxEvent {
            kind: NvtxEventKind::Push,
            name: Some(name.into()),
        },
        log,
    }
}

pub fn nvexec_nvtx_pop<S>(sender: S, log: NvtxLog) -> NvtxMark<S>
where
    S: Sender,
{
    NvtxMark {
        sender,
        event: NvtxEvent {
            kind: NvtxEventKind::Pop,
            name: None,
        },
        log,
    }
}

impl<S> Sender for NvtxMark<S>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env) {
            Completion::Value(value) => {
                self.log.record(self.event.kind, self.event.name.clone());
                Completion::Value(value)
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub struct NvtxScoped<S, Inner> {
    sender: S,
    inner: Inner,
    name: String,
    log: NvtxLog,
}

pub fn nvexec_nvtx_scoped<S, N, Inner>(
    sender: S,
    name: N,
    inner: Inner,
    log: NvtxLog,
) -> NvtxScoped<S, Inner>
where
    S: Sender,
    N: Into<String>,
    Inner: Sender,
    S::Error: Into<Inner::Error>,
{
    NvtxScoped {
        sender,
        inner,
        name: name.into(),
        log,
    }
}

impl<S, Inner> Sender for NvtxScoped<S, Inner>
where
    S: Sender,
    S::Output: 'static,
    S::Error: 'static,
    Inner: Sender,
    Inner::Output: 'static,
    Inner::Error: 'static,
    S::Error: Into<Inner::Error>,
{
    type Output = Inner::Output;
    type Error = Inner::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.sender.env(), self.inner.env()])
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let source = self.sender.completion_signatures_with_env(env);
        let mut output =
            source.filter(|signature| signature.disposition() != CompletionDisposition::Value);

        if source.count(CompletionDisposition::Value) != 0 {
            output = output.union(&self.inner.completion_signatures_with_env(env));
        }
        output.transform_errors_to::<Self::Error>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.sender.submit_with_env(env.clone()) {
            Completion::Value(_) => {
                self.log
                    .record(NvtxEventKind::ScopedEnter, Some(self.name.clone()));
                let completion = self.inner.submit_with_env(env);
                self.log.record(NvtxEventKind::ScopedExit, Some(self.name));
                completion
            }
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct LibdispatchQueue {
    scheduler: LibdispatchQueueScheduler,
}

impl LibdispatchQueue {
    pub fn new() -> Self {
        let threads = thread::available_parallelism()
            .map(|count| count.get())
            .unwrap_or(1);
        Self::with_threads(threads)
    }

    pub fn with_threads(threads: usize) -> Self {
        let scheduler = domain_scheduler(
            StaticThreadPool::new(threads).scheduler(),
            Domain::named("libdispatch_queue"),
        );
        Self {
            scheduler: LibdispatchQueueScheduler {
                inner: any_scheduler(scheduler),
            },
        }
    }

    pub fn scheduler(&self) -> LibdispatchQueueScheduler {
        self.scheduler.clone()
    }

    pub fn get_scheduler(&self) -> LibdispatchQueueScheduler {
        self.scheduler()
    }
}

impl Default for LibdispatchQueue {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct LibdispatchQueueScheduler {
    inner: AnyScheduler<Infallible>,
}

impl Scheduler for LibdispatchQueueScheduler {
    type Error = Infallible;

    fn schedule_completion(&self) -> Completion<(), Self::Error> {
        self.inner.schedule_completion()
    }

    fn completion_signatures(&self) -> CompletionSignatures {
        self.inner.completion_signatures()
    }

    fn forward_progress_guarantee(&self) -> ForwardProgressGuarantee {
        self.inner.forward_progress_guarantee()
    }

    fn completion_behavior(&self) -> CompletionBehavior {
        self.inner.completion_behavior()
    }

    fn completion_domain(&self) -> Domain {
        self.inner.completion_domain()
    }

    fn value_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.inner.value_completion_behavior()
    }

    fn error_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.inner.error_completion_behavior()
    }

    fn stopped_completion_behavior(&self) -> Option<CompletionBehavior> {
        self.inner.stopped_completion_behavior()
    }

    fn value_completion_domain(&self) -> Option<Domain> {
        self.inner.value_completion_domain()
    }

    fn error_completion_domain(&self) -> Option<Domain> {
        self.inner.error_completion_domain()
    }

    fn stopped_completion_domain(&self) -> Option<Domain> {
        self.inner.stopped_completion_domain()
    }

    fn completion_env(&self) -> Env
    where
        Self::Error: Sync,
    {
        let mut env = Env::with::<GetCompletionScheduler<Self::Error>>(self.inner.clone())
            .merge(Env::with::<GetDomain>(self.completion_domain()));
        if let Some(behavior) = self.value_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetValue>>(behavior));
        }
        if let Some(behavior) = self.error_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetError>>(behavior));
        }
        if let Some(behavior) = self.stopped_completion_behavior() {
            env = env.merge(Env::with::<GetCompletionBehavior<SetStopped>>(behavior));
        }
        if let Some(domain) = self.value_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetValue>>(domain));
        }
        if let Some(domain) = self.error_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetError>>(domain));
        }
        if let Some(domain) = self.stopped_completion_domain() {
            env = env.merge(Env::with::<GetCompletionDomain<SetStopped>>(domain));
        }
        env
    }

    fn spawn<F, T>(&self, f: F) -> TaskHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.inner.spawn(f)
    }

    fn erase(&self) -> AnyScheduler<Self::Error>
    where
        Self::Error: Sync,
    {
        self.inner.clone()
    }
}

pub struct Schedule<Sched> {
    scheduler: Sched,
}

pub fn schedule<Sched>(scheduler: Sched) -> Schedule<Sched>
where
    Sched: Scheduler,
{
    Schedule { scheduler }
}

fn scheduler_gated_signatures<T, E>(
    scheduler_signatures: CompletionSignatures,
    child_signatures: CompletionSignatures,
) -> CompletionSignatures
where
    T: 'static,
    E: 'static,
{
    let mut output = CompletionSignatures::empty();
    if scheduler_signatures.count(CompletionDisposition::Value) != 0 {
        output = output.union(&child_signatures);
    }
    if scheduler_signatures.count(CompletionDisposition::Error) != 0
        && TypeId::of::<E>() != TypeId::of::<Infallible>()
    {
        output = output.union(&CompletionSignatures::error::<E>());
    }
    if scheduler_signatures.sends_stopped() {
        output = output.union(&CompletionSignatures::stopped());
    }
    output
}

impl<Sched> Sender for Schedule<Sched>
where
    Sched: Scheduler,
    Sched::Error: Sync,
{
    type Output = ();
    type Error = Sched::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.scheduler.completion_env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.scheduler.completion_signatures()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        match self.scheduler.schedule_completion() {
            Completion::Value(()) => {
                self.scheduler.spawn(|| ()).join();
                Completion::Value(())
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct On<Sched, S> {
    scheduler: Sched,
    sender: S,
}

pub fn on<Sched, S>(scheduler: Sched, sender: S) -> On<Sched, S>
where
    Sched: Scheduler,
    S: Sender,
{
    On { scheduler, sender }
}

pub fn starts_on<Sched, S>(scheduler: Sched, sender: S) -> On<Sched, S>
where
    Sched: Scheduler,
    S: Sender,
{
    on(scheduler, sender)
}

pub fn transfer<Sched, S>(scheduler: Sched, sender: S) -> ContinuesOn<Sched, S>
where
    Sched: Scheduler,
    S: Sender,
{
    continues_on(sender, scheduler)
}

#[derive(Clone)]
pub struct ContinuesOn<Sched, S> {
    scheduler: Sched,
    sender: S,
}

pub fn continues_on<Sched, S>(sender: S, scheduler: Sched) -> ContinuesOn<Sched, S>
where
    Sched: Scheduler,
    S: Sender,
{
    ContinuesOn { scheduler, sender }
}

#[derive(Clone)]
pub struct TransferJust<Sched, T> {
    scheduler: Sched,
    value: T,
}

pub fn transfer_just<Sched, T>(scheduler: Sched, value: T) -> TransferJust<Sched, T>
where
    Sched: Scheduler,
{
    TransferJust { scheduler, value }
}

pub fn transfer_when_all<Sched, T>(scheduler: Sched, senders: T) -> ContinuesOn<Sched, WhenAll<T>>
where
    Sched: Scheduler,
    T: WhenAllTuple,
{
    transfer(scheduler, when_all(senders))
}

pub fn transfer_when_all_with_variant<Sched, T>(
    scheduler: Sched,
    senders: T,
) -> ContinuesOn<Sched, WhenAll<T::Output>>
where
    Sched: Scheduler,
    T: IntoVariantTuple,
    T::Output: WhenAllTuple,
{
    transfer(scheduler, when_all_with_variant(senders))
}

impl<Sched, S> Sender for On<Sched, S>
where
    Sched: Scheduler,
    S: Sender + Send + 'static,
    Sched::Error: Into<S::Error>,
    Sched::Error: Sync,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender
            .env()
            .merge(Env::with::<GetStartScheduler<Sched::Error>>(
                self.scheduler.erase(),
            ))
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let start_env = Env::with::<GetStartScheduler<Sched::Error>>(self.scheduler.erase());
        let child = self
            .sender
            .completion_signatures_with_env(&env.clone().merge(start_env));
        let child = match env.query::<GetStartScheduler<S::Error>>() {
            Some(scheduler) => scheduler_gated_signatures::<Self::Output, Self::Error>(
                scheduler.completion_signatures(),
                child,
            ),
            None => child,
        };
        scheduler_gated_signatures::<Self::Output, Self::Error>(
            self.scheduler.completion_signatures(),
            child,
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        match self.scheduler.schedule_completion() {
            Completion::Value(()) => {
                let completion_scheduler = env.query::<GetStartScheduler<S::Error>>();
                let start_env =
                    Env::with::<GetStartScheduler<Sched::Error>>(self.scheduler.erase());
                let completion = self
                    .scheduler
                    .spawn(move || {
                        if env
                            .query::<GetStopToken>()
                            .unwrap_or_default()
                            .stop_requested()
                        {
                            Completion::Stopped
                        } else {
                            self.sender.submit_with_env(env.merge(start_env))
                        }
                    })
                    .join();

                match completion_scheduler {
                    Some(scheduler) => match scheduler.schedule_completion() {
                        Completion::Value(()) => scheduler.spawn(move || completion).join(),
                        Completion::Error(error) => Completion::Error(error),
                        Completion::Stopped => Completion::Stopped,
                    },
                    None => completion,
                }
            }
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

impl<Sched, S> Sender for ContinuesOn<Sched, S>
where
    Sched: Scheduler,
    S: Sender + Send + 'static,
    Sched::Error: Into<S::Error>,
    Sched::Error: Sync,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender
            .env()
            .merge(self.scheduler.completion_env())
            .merge(Env::with::<GetStartScheduler<Sched::Error>>(
                self.scheduler.erase(),
            ))
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        scheduler_gated_signatures::<Self::Output, Self::Error>(
            self.scheduler.completion_signatures(),
            self.sender.completion_signatures_with_env(env),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        let completion = self.sender.submit_with_env(env);
        match self.scheduler.schedule_completion() {
            Completion::Value(()) => self.scheduler.spawn(move || completion).join(),
            Completion::Error(error) => Completion::Error(error.into()),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

impl<Sched, T> Sender for TransferJust<Sched, T>
where
    Sched: Scheduler,
    Sched::Error: Sync,
    T: Send + 'static,
{
    type Output = T;
    type Error = Sched::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.scheduler.completion_env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.scheduler
            .completion_signatures()
            .transform_values_to::<Self::Output>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        match self.scheduler.schedule_completion() {
            Completion::Value(()) => {
                Completion::Value(self.scheduler.spawn(move || self.value).join())
            }
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub fn execute<Sched, F>(scheduler: Sched, f: F) -> TaskHandle<()>
where
    Sched: Scheduler,
    F: FnOnce() + Send + 'static,
{
    scheduler.spawn(f)
}

pub fn start_detached<S>(sender: S)
where
    S: Sender + Send + 'static,
    S::Output: Send + 'static,
    S::Error: Send + 'static,
{
    let sender_env = sender.env();
    if let Some(customization) = sender_env.get::<GetStartDetachedCustomization<S>>() {
        customization.run(sender, Env::new());
        return;
    }

    let _ = thread::spawn(move || {
        let _ = sender.submit_with_env(Env::new());
    });
}

pub fn start_detached_with_env<S>(sender: S, env: Env)
where
    S: Sender + Send + 'static,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
{
    let sender_env = sender.env();
    if let Some(customization) = sender_env
        .get::<GetStartDetachedCustomization<S>>()
        .or_else(|| env.get::<GetStartDetachedCustomization<S>>())
    {
        customization.run(sender, env);
        return;
    }

    let frame = operation_frame_from_env(&env);
    if let Some(scheduler) = env.query::<GetStartScheduler<S::Error>>() {
        match scheduler.schedule_completion() {
            Completion::Value(()) => {
                let _ = scheduler.spawn(move || {
                    let _frame = frame;
                    let _ = sender.submit_with_env(env);
                });
            }
            Completion::Error(_) | Completion::Stopped => {}
        }
    } else {
        let _ = thread::spawn(move || {
            let _frame = frame;
            let _ = sender.submit_with_env(env);
        });
    }
}

pub fn start_detached_with_domain<D, S>(domain: D, sender: S)
where
    D: StartDetachedDomain<S>,
    S: Sender,
{
    domain.start_detached(sender, Env::new());
}

pub fn start_detached_with_domain_and_env<D, S>(domain: D, sender: S, env: Env)
where
    D: StartDetachedDomain<S>,
    S: Sender,
{
    domain.start_detached(sender, env);
}

pub fn spawn<S, T>(sender: S, token: T)
where
    S: Sender + Send + 'static,
    T: ScopeToken,
    S::Output: Send + 'static,
    S::Error: Send + 'static,
{
    start_detached(associate(sender, token));
}

pub fn spawn_with_env<S, T>(sender: S, token: T, env: Env)
where
    S: Sender + Send + 'static,
    T: ScopeToken,
    S::Output: Send + 'static,
    S::Error: Send + Sync + 'static,
{
    start_detached_with_env(associate(sender, token), env);
}

pub struct WhenAll<T> {
    senders: T,
}

pub trait WhenAllTuple {
    type Output;
    type Error;

    fn env(&self) -> Env;

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let error_signature = (TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
            .then_some(CompletionSignature::error::<Self::Error>());
        CompletionSignatures::new(
            std::iter::once(CompletionSignature::value::<Self::Output>())
                .chain(error_signature)
                .chain(std::iter::once(CompletionSignature::stopped())),
        )
    }

    fn run(self) -> Completion<Self::Output, Self::Error>
    where
        Self: Sized,
    {
        self.run_with_env(Env::new())
    }

    fn run_with_env(self, env: Env) -> Completion<Self::Output, Self::Error>;
}

pub fn when_all<T>(senders: T) -> WhenAll<T>
where
    T: WhenAllTuple,
{
    WhenAll { senders }
}

impl<T> Sender for WhenAll<T>
where
    T: WhenAllTuple,
{
    type Output = T::Output;
    type Error = T::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.senders.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.senders.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.senders.run_with_env(env)
    }
}

impl WhenAllTuple for () {
    type Output = ();
    type Error = Infallible;

    fn env(&self) -> Env {
        Env::new()
    }

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::value::<()>()
    }

    fn run_with_env(self, _env: Env) -> Completion<Self::Output, Self::Error> {
        Completion::Value(())
    }
}

impl<S1, E> WhenAllTuple for (S1,)
where
    S1: Sender<Error = E>,
    S1::Output: 'static,
    E: 'static,
{
    type Output = (S1::Output,);
    type Error = E;

    fn env(&self) -> Env {
        self.0.env()
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        self.0
            .completion_signatures_with_env(&env)
            .transform_values_to::<Self::Output>()
    }

    fn run_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        match self.0.submit_with_env(env) {
            Completion::Value(v1) => Completion::Value((v1,)),
            Completion::Error(error) => Completion::Error(error),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

fn joined_stop_env(env: Env, stop_source: &InplaceStopSource) -> Env {
    let parent = env.query::<GetStopToken>().unwrap_or_default();
    env.merge(Env::with::<GetStopToken>(parent.join(stop_source.token())))
}

fn request_stop_on_non_value<T, E>(
    completion: Completion<T, E>,
    stop_source: InplaceStopSource,
) -> Completion<T, E> {
    if !matches!(completion, Completion::Value(_)) {
        stop_source.request_stop();
    }
    completion
}

macro_rules! impl_when_all_tuple {
    ($($sender:ident $sender_value:ident $index:tt $completion:ident $handle:ident $value:ident),+) => {
        impl<$($sender,)+ E> WhenAllTuple for ($($sender,)+)
        where
            $($sender: Sender<Error = E> + Send,)+
            $($sender::Output: Send + 'static,)+
            E: Send + 'static,
        {
            type Output = ($($sender::Output,)+);
            type Error = E;

            fn env(&self) -> Env {
                merge_sender_envs(vec![$(self.$index.env(),)+])
            }

            fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
            where
                Self::Output: 'static,
                Self::Error: 'static,
            {
                let stop_source = InplaceStopSource::new();
                let env = joined_stop_env(env.clone(), &stop_source);
                $(let $completion = self.$index.completion_signatures_with_env(&env);)+

                let sends_value = true $(&& $completion.count(CompletionDisposition::Value) != 0)+;
                let sends_error = false $(|| $completion.count(CompletionDisposition::Error) != 0)+;
                let sends_stopped = false $(|| $completion.sends_stopped())+;

                let value_signature = sends_value.then_some(CompletionSignature::value::<Self::Output>());
                let error_signature = (sends_error && TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
                    .then_some(CompletionSignature::error::<Self::Error>());
                let stopped_signature = sends_stopped.then_some(CompletionSignature::stopped());

                CompletionSignatures::new(
                    value_signature
                        .into_iter()
                        .chain(error_signature)
                        .chain(stopped_signature),
                )
            }

            fn run_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
                let ($($sender_value,)+) = self;
                let stop_source = InplaceStopSource::new();
                let env = joined_stop_env(env, &stop_source);
                let ($($completion,)+) = thread::scope(|scope| {
                    $(
                        let $handle = {
                            let env = env.clone();
                            let stop_source = stop_source.clone();
                            scope.spawn(move || {
                                request_stop_on_non_value(
                                    $sender_value.submit_with_env(env),
                                    stop_source,
                                )
                            })
                        };
                    )+

                    ($(unwrap_thread_result($handle.join()),)+)
                });

                $(
                    let $completion = match $completion {
                        Completion::Error(error) => return Completion::Error(error),
                        completion => completion,
                    };
                )+

                let mut stopped = false;
                $(
                    let $value = match $completion {
                        Completion::Value(value) => Some(value),
                        Completion::Stopped => {
                            stopped = true;
                            None
                        }
                        Completion::Error(_) => unreachable!("errors are handled before stopped"),
                    };
                )+

                if stopped {
                    Completion::Stopped
                } else {
                    Completion::Value((
                        $($value.expect("when_all values are present when no child stopped"),)+
                    ))
                }
            }
        }
    };
}

impl_when_all_tuple!(S1 s1 0 c1 h1 v1, S2 s2 1 c2 h2 v2);
impl_when_all_tuple!(S1 s1 0 c1 h1 v1, S2 s2 1 c2 h2 v2, S3 s3 2 c3 h3 v3);
impl_when_all_tuple!(
    S1 s1 0 c1 h1 v1,
    S2 s2 1 c2 h2 v2,
    S3 s3 2 c3 h3 v3,
    S4 s4 3 c4 h4 v4
);
impl_when_all_tuple!(
    S1 s1 0 c1 h1 v1,
    S2 s2 1 c2 h2 v2,
    S3 s3 2 c3 h3 v3,
    S4 s4 3 c4 h4 v4,
    S5 s5 4 c5 h5 v5
);
impl_when_all_tuple!(
    S1 s1 0 c1 h1 v1,
    S2 s2 1 c2 h2 v2,
    S3 s3 2 c3 h3 v3,
    S4 s4 3 c4 h4 v4,
    S5 s5 4 c5 h5 v5,
    S6 s6 5 c6 h6 v6
);
impl_when_all_tuple!(
    S1 s1 0 c1 h1 v1,
    S2 s2 1 c2 h2 v2,
    S3 s3 2 c3 h3 v3,
    S4 s4 3 c4 h4 v4,
    S5 s5 4 c5 h5 v5,
    S6 s6 5 c6 h6 v6,
    S7 s7 6 c7 h7 v7
);
impl_when_all_tuple!(
    S1 s1 0 c1 h1 v1,
    S2 s2 1 c2 h2 v2,
    S3 s3 2 c3 h3 v3,
    S4 s4 3 c4 h4 v4,
    S5 s5 4 c5 h5 v5,
    S6 s6 5 c6 h6 v6,
    S7 s7 6 c7 h7 v7,
    S8 s8 7 c8 h8 v8
);

pub struct WhenAllVec<S> {
    senders: Vec<S>,
}

pub fn when_all_vec<S>(senders: Vec<S>) -> WhenAllVec<S>
where
    S: Sender,
{
    WhenAllVec { senders }
}

impl<S> Sender for WhenAllVec<S>
where
    S: Sender + Send,
    S::Output: Send + 'static,
    S::Error: Send + 'static,
{
    type Output = Vec<S::Output>;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        merge_sender_envs(self.senders.iter().map(Sender::env).collect())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        let mut sends_value = self.senders.is_empty();
        let mut all_senders_send_value = true;
        let mut sends_error = false;
        let mut sends_stopped = false;

        for sender in &self.senders {
            let signatures = sender.completion_signatures_with_env(&env);
            all_senders_send_value &= signatures.count(CompletionDisposition::Value) != 0;
            sends_error |= signatures.count(CompletionDisposition::Error) != 0;
            sends_stopped |= signatures.sends_stopped();
        }

        sends_value |= all_senders_send_value;
        let value_signature = sends_value.then_some(CompletionSignature::value::<Self::Output>());
        let error_signature = (sends_error
            && TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
        .then_some(CompletionSignature::error::<Self::Error>());
        let stopped_signature = sends_stopped.then_some(CompletionSignature::stopped());

        CompletionSignatures::new(
            value_signature
                .into_iter()
                .chain(error_signature)
                .chain(stopped_signature),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let completions = thread::scope(|scope| {
            let handles = self
                .senders
                .into_iter()
                .map(|sender| {
                    let env = env.clone();
                    let stop_source = stop_source.clone();
                    scope.spawn(move || {
                        request_stop_on_non_value(sender.submit_with_env(env), stop_source)
                    })
                })
                .collect::<Vec<_>>();

            handles
                .into_iter()
                .map(|handle| unwrap_thread_result(handle.join()))
                .collect::<Vec<_>>()
        });

        let mut values = Vec::with_capacity(completions.len());
        let mut stopped = false;
        for completion in completions {
            match completion {
                Completion::Value(value) => values.push(value),
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => stopped = true,
            }
        }

        if stopped {
            Completion::Stopped
        } else {
            Completion::Value(values)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Indexed<T> {
    pub index: usize,
    pub value: T,
}

pub struct WhenAny<T> {
    senders: T,
}

pub trait WhenAnyTuple {
    type Output;
    type Error;

    fn env(&self) -> Env;

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let error_signature = (TypeId::of::<Self::Error>() != TypeId::of::<Infallible>())
            .then_some(CompletionSignature::error::<Self::Error>());
        CompletionSignatures::new(
            std::iter::once(CompletionSignature::value::<Self::Output>())
                .chain(error_signature)
                .chain(std::iter::once(CompletionSignature::stopped())),
        )
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error>;
}

fn when_any_completion_signatures<T, E>(
    child_signatures: impl IntoIterator<Item = CompletionSignatures>,
) -> CompletionSignatures
where
    T: 'static,
    E: 'static,
{
    let mut sends_value = false;
    let mut sends_error = false;
    for signatures in child_signatures {
        sends_value |= signatures.count(CompletionDisposition::Value) != 0;
        sends_error |= signatures.count(CompletionDisposition::Error) != 0;
    }

    let value_signature = sends_value.then_some(CompletionSignature::value::<T>());
    let error_signature = sends_error.then_some(CompletionSignature::error::<E>());

    CompletionSignatures::new(
        value_signature
            .into_iter()
            .chain(error_signature)
            .chain(std::iter::once(CompletionSignature::stopped())),
    )
}

pub fn when_any<T>(senders: T) -> WhenAny<T>
where
    T: WhenAnyTuple,
{
    WhenAny { senders }
}

impl<T> Sender for WhenAny<T>
where
    T: WhenAnyTuple,
{
    type Output = T::Output;
    type Error = T::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.senders.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.senders.completion_signatures_with_env(env)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        self.senders.run_when_any(env)
    }
}

impl WhenAnyTuple for () {
    type Output = ();
    type Error = Infallible;

    fn env(&self) -> Env {
        Env::new()
    }

    fn completion_signatures_with_env(&self, _env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        CompletionSignatures::stopped()
    }

    fn run_when_any(self, _env: Env) -> Completion<Self::Output, Self::Error> {
        Completion::Stopped
    }
}

impl<S1> WhenAnyTuple for (S1,)
where
    S1: Sender,
    S1::Output: 'static,
    S1::Error: 'static,
{
    type Output = S1::Output;
    type Error = S1::Error;

    fn env(&self) -> Env {
        self.0.env()
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        when_any_completion_signatures::<Self::Output, Self::Error>([self
            .0
            .completion_signatures_with_env(env)])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.0.submit_with_env(env)
    }
}

fn spawn_when_any_branch<S, T, E, FV, FE>(
    sender: S,
    env: Env,
    tx: mpsc::Sender<Completion<T, E>>,
    map_value: FV,
    map_error: FE,
) where
    S: Sender + Send + 'static,
    S::Output: Send + 'static,
    S::Error: Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    FV: FnOnce(S::Output) -> T + Send + 'static,
    FE: FnOnce(S::Error) -> E + Send + 'static,
{
    thread::spawn(move || {
        let completion = match sender.submit_with_env(env) {
            Completion::Value(value) => Completion::Value(map_value(value)),
            Completion::Error(error) => Completion::Error(map_error(error)),
            Completion::Stopped => Completion::Stopped,
        };
        let _ = tx.send(completion);
    });
}

impl<S1, S2> WhenAnyTuple for (S1, S2)
where
    S1: Sender + Send + 'static,
    S2: Sender + Send + 'static,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S1::Error: Send + 'static,
    S2::Error: Send + 'static,
{
    type Output = Either<S1::Output, S2::Output>;
    type Error = Either<S1::Error, S2::Error>;

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.0.env(), self.1.env()])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>([
            self.0.completion_signatures_with_env(&env),
            self.1.completion_signatures_with_env(&env),
        ])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let (s1, s2) = self;
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        spawn_when_any_branch(s1, env.clone(), tx.clone(), Either::Left, Either::Left);
        spawn_when_any_branch(s2, env, tx.clone(), Either::Right, Either::Right);
        drop(tx);
        let completion = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        completion
    }
}

impl<S1, S2, S3> WhenAnyTuple for (S1, S2, S3)
where
    S1: Sender + Send + 'static,
    S2: Sender + Send + 'static,
    S3: Sender + Send + 'static,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    S1::Error: Send + 'static,
    S2::Error: Send + 'static,
    S3::Error: Send + 'static,
{
    type Output = Either<S1::Output, Either<S2::Output, S3::Output>>;
    type Error = Either<S1::Error, Either<S2::Error, S3::Error>>;

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.0.env(), self.1.env(), self.2.env()])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>([
            self.0.completion_signatures_with_env(&env),
            self.1.completion_signatures_with_env(&env),
            self.2.completion_signatures_with_env(&env),
        ])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let (s1, s2, s3) = self;
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        spawn_when_any_branch(s1, env.clone(), tx.clone(), Either::Left, Either::Left);
        spawn_when_any_branch(
            s2,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Left(value)),
            |error| Either::Right(Either::Left(error)),
        );
        spawn_when_any_branch(
            s3,
            env,
            tx.clone(),
            |value| Either::Right(Either::Right(value)),
            |error| Either::Right(Either::Right(error)),
        );
        drop(tx);
        let completion = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        completion
    }
}

impl<S1, S2, S3, S4> WhenAnyTuple for (S1, S2, S3, S4)
where
    S1: Sender + Send + 'static,
    S2: Sender + Send + 'static,
    S3: Sender + Send + 'static,
    S4: Sender + Send + 'static,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    S4::Output: Send + 'static,
    S1::Error: Send + 'static,
    S2::Error: Send + 'static,
    S3::Error: Send + 'static,
    S4::Error: Send + 'static,
{
    type Output = Either<S1::Output, Either<S2::Output, Either<S3::Output, S4::Output>>>;
    type Error = Either<S1::Error, Either<S2::Error, Either<S3::Error, S4::Error>>>;

    fn env(&self) -> Env {
        merge_sender_envs(vec![self.0.env(), self.1.env(), self.2.env(), self.3.env()])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>([
            self.0.completion_signatures_with_env(&env),
            self.1.completion_signatures_with_env(&env),
            self.2.completion_signatures_with_env(&env),
            self.3.completion_signatures_with_env(&env),
        ])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let (s1, s2, s3, s4) = self;
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        spawn_when_any_branch(s1, env.clone(), tx.clone(), Either::Left, Either::Left);
        spawn_when_any_branch(
            s2,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Left(value)),
            |error| Either::Right(Either::Left(error)),
        );
        spawn_when_any_branch(
            s3,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Left(value))),
            |error| Either::Right(Either::Right(Either::Left(error))),
        );
        spawn_when_any_branch(
            s4,
            env,
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Right(value))),
            |error| Either::Right(Either::Right(Either::Right(error))),
        );
        drop(tx);
        let completion = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        completion
    }
}

impl<S1, S2, S3, S4, S5> WhenAnyTuple for (S1, S2, S3, S4, S5)
where
    S1: Sender + Send + 'static,
    S2: Sender + Send + 'static,
    S3: Sender + Send + 'static,
    S4: Sender + Send + 'static,
    S5: Sender + Send + 'static,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    S4::Output: Send + 'static,
    S5::Output: Send + 'static,
    S1::Error: Send + 'static,
    S2::Error: Send + 'static,
    S3::Error: Send + 'static,
    S4::Error: Send + 'static,
    S5::Error: Send + 'static,
{
    type Output =
        Either<S1::Output, Either<S2::Output, Either<S3::Output, Either<S4::Output, S5::Output>>>>;
    type Error =
        Either<S1::Error, Either<S2::Error, Either<S3::Error, Either<S4::Error, S5::Error>>>>;

    fn env(&self) -> Env {
        merge_sender_envs(vec![
            self.0.env(),
            self.1.env(),
            self.2.env(),
            self.3.env(),
            self.4.env(),
        ])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>([
            self.0.completion_signatures_with_env(&env),
            self.1.completion_signatures_with_env(&env),
            self.2.completion_signatures_with_env(&env),
            self.3.completion_signatures_with_env(&env),
            self.4.completion_signatures_with_env(&env),
        ])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let (s1, s2, s3, s4, s5) = self;
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        spawn_when_any_branch(s1, env.clone(), tx.clone(), Either::Left, Either::Left);
        spawn_when_any_branch(
            s2,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Left(value)),
            |error| Either::Right(Either::Left(error)),
        );
        spawn_when_any_branch(
            s3,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Left(value))),
            |error| Either::Right(Either::Right(Either::Left(error))),
        );
        spawn_when_any_branch(
            s4,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Right(Either::Left(value)))),
            |error| Either::Right(Either::Right(Either::Right(Either::Left(error)))),
        );
        spawn_when_any_branch(
            s5,
            env,
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Right(Either::Right(value)))),
            |error| Either::Right(Either::Right(Either::Right(Either::Right(error)))),
        );
        drop(tx);
        let completion = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        completion
    }
}

impl<S1, S2, S3, S4, S5, S6> WhenAnyTuple for (S1, S2, S3, S4, S5, S6)
where
    S1: Sender + Send + 'static,
    S2: Sender + Send + 'static,
    S3: Sender + Send + 'static,
    S4: Sender + Send + 'static,
    S5: Sender + Send + 'static,
    S6: Sender + Send + 'static,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    S4::Output: Send + 'static,
    S5::Output: Send + 'static,
    S6::Output: Send + 'static,
    S1::Error: Send + 'static,
    S2::Error: Send + 'static,
    S3::Error: Send + 'static,
    S4::Error: Send + 'static,
    S5::Error: Send + 'static,
    S6::Error: Send + 'static,
{
    type Output = Either<
        S1::Output,
        Either<S2::Output, Either<S3::Output, Either<S4::Output, Either<S5::Output, S6::Output>>>>,
    >;
    type Error = Either<
        S1::Error,
        Either<S2::Error, Either<S3::Error, Either<S4::Error, Either<S5::Error, S6::Error>>>>,
    >;

    fn env(&self) -> Env {
        merge_sender_envs(vec![
            self.0.env(),
            self.1.env(),
            self.2.env(),
            self.3.env(),
            self.4.env(),
            self.5.env(),
        ])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>([
            self.0.completion_signatures_with_env(&env),
            self.1.completion_signatures_with_env(&env),
            self.2.completion_signatures_with_env(&env),
            self.3.completion_signatures_with_env(&env),
            self.4.completion_signatures_with_env(&env),
            self.5.completion_signatures_with_env(&env),
        ])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let (s1, s2, s3, s4, s5, s6) = self;
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        spawn_when_any_branch(s1, env.clone(), tx.clone(), Either::Left, Either::Left);
        spawn_when_any_branch(
            s2,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Left(value)),
            |error| Either::Right(Either::Left(error)),
        );
        spawn_when_any_branch(
            s3,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Left(value))),
            |error| Either::Right(Either::Right(Either::Left(error))),
        );
        spawn_when_any_branch(
            s4,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Right(Either::Left(value)))),
            |error| Either::Right(Either::Right(Either::Right(Either::Left(error)))),
        );
        spawn_when_any_branch(
            s5,
            env.clone(),
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Left(
                    value,
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Left(
                    error,
                )))))
            },
        );
        spawn_when_any_branch(
            s6,
            env,
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    value,
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    error,
                )))))
            },
        );
        drop(tx);
        let completion = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        completion
    }
}

impl<S1, S2, S3, S4, S5, S6, S7> WhenAnyTuple for (S1, S2, S3, S4, S5, S6, S7)
where
    S1: Sender + Send + 'static,
    S2: Sender + Send + 'static,
    S3: Sender + Send + 'static,
    S4: Sender + Send + 'static,
    S5: Sender + Send + 'static,
    S6: Sender + Send + 'static,
    S7: Sender + Send + 'static,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    S4::Output: Send + 'static,
    S5::Output: Send + 'static,
    S6::Output: Send + 'static,
    S7::Output: Send + 'static,
    S1::Error: Send + 'static,
    S2::Error: Send + 'static,
    S3::Error: Send + 'static,
    S4::Error: Send + 'static,
    S5::Error: Send + 'static,
    S6::Error: Send + 'static,
    S7::Error: Send + 'static,
{
    type Output = Either<
        S1::Output,
        Either<
            S2::Output,
            Either<
                S3::Output,
                Either<S4::Output, Either<S5::Output, Either<S6::Output, S7::Output>>>,
            >,
        >,
    >;
    type Error = Either<
        S1::Error,
        Either<
            S2::Error,
            Either<S3::Error, Either<S4::Error, Either<S5::Error, Either<S6::Error, S7::Error>>>>,
        >,
    >;

    fn env(&self) -> Env {
        merge_sender_envs(vec![
            self.0.env(),
            self.1.env(),
            self.2.env(),
            self.3.env(),
            self.4.env(),
            self.5.env(),
            self.6.env(),
        ])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>([
            self.0.completion_signatures_with_env(&env),
            self.1.completion_signatures_with_env(&env),
            self.2.completion_signatures_with_env(&env),
            self.3.completion_signatures_with_env(&env),
            self.4.completion_signatures_with_env(&env),
            self.5.completion_signatures_with_env(&env),
            self.6.completion_signatures_with_env(&env),
        ])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let (s1, s2, s3, s4, s5, s6, s7) = self;
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        spawn_when_any_branch(s1, env.clone(), tx.clone(), Either::Left, Either::Left);
        spawn_when_any_branch(
            s2,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Left(value)),
            |error| Either::Right(Either::Left(error)),
        );
        spawn_when_any_branch(
            s3,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Left(value))),
            |error| Either::Right(Either::Right(Either::Left(error))),
        );
        spawn_when_any_branch(
            s4,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Right(Either::Left(value)))),
            |error| Either::Right(Either::Right(Either::Right(Either::Left(error)))),
        );
        spawn_when_any_branch(
            s5,
            env.clone(),
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Left(
                    value,
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Left(
                    error,
                )))))
            },
        );
        spawn_when_any_branch(
            s6,
            env.clone(),
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Left(value),
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Left(error),
                )))))
            },
        );
        spawn_when_any_branch(
            s7,
            env,
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Right(value),
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Right(error),
                )))))
            },
        );
        drop(tx);
        let completion = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        completion
    }
}

impl<S1, S2, S3, S4, S5, S6, S7, S8> WhenAnyTuple for (S1, S2, S3, S4, S5, S6, S7, S8)
where
    S1: Sender + Send + 'static,
    S2: Sender + Send + 'static,
    S3: Sender + Send + 'static,
    S4: Sender + Send + 'static,
    S5: Sender + Send + 'static,
    S6: Sender + Send + 'static,
    S7: Sender + Send + 'static,
    S8: Sender + Send + 'static,
    S1::Output: Send + 'static,
    S2::Output: Send + 'static,
    S3::Output: Send + 'static,
    S4::Output: Send + 'static,
    S5::Output: Send + 'static,
    S6::Output: Send + 'static,
    S7::Output: Send + 'static,
    S8::Output: Send + 'static,
    S1::Error: Send + 'static,
    S2::Error: Send + 'static,
    S3::Error: Send + 'static,
    S4::Error: Send + 'static,
    S5::Error: Send + 'static,
    S6::Error: Send + 'static,
    S7::Error: Send + 'static,
    S8::Error: Send + 'static,
{
    type Output = Either<
        S1::Output,
        Either<
            S2::Output,
            Either<
                S3::Output,
                Either<
                    S4::Output,
                    Either<S5::Output, Either<S6::Output, Either<S7::Output, S8::Output>>>,
                >,
            >,
        >,
    >;
    type Error = Either<
        S1::Error,
        Either<
            S2::Error,
            Either<
                S3::Error,
                Either<
                    S4::Error,
                    Either<S5::Error, Either<S6::Error, Either<S7::Error, S8::Error>>>,
                >,
            >,
        >,
    >;

    fn env(&self) -> Env {
        merge_sender_envs(vec![
            self.0.env(),
            self.1.env(),
            self.2.env(),
            self.3.env(),
            self.4.env(),
            self.5.env(),
            self.6.env(),
            self.7.env(),
        ])
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>([
            self.0.completion_signatures_with_env(&env),
            self.1.completion_signatures_with_env(&env),
            self.2.completion_signatures_with_env(&env),
            self.3.completion_signatures_with_env(&env),
            self.4.completion_signatures_with_env(&env),
            self.5.completion_signatures_with_env(&env),
            self.6.completion_signatures_with_env(&env),
            self.7.completion_signatures_with_env(&env),
        ])
    }

    fn run_when_any(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let (s1, s2, s3, s4, s5, s6, s7, s8) = self;
        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        spawn_when_any_branch(s1, env.clone(), tx.clone(), Either::Left, Either::Left);
        spawn_when_any_branch(
            s2,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Left(value)),
            |error| Either::Right(Either::Left(error)),
        );
        spawn_when_any_branch(
            s3,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Left(value))),
            |error| Either::Right(Either::Right(Either::Left(error))),
        );
        spawn_when_any_branch(
            s4,
            env.clone(),
            tx.clone(),
            |value| Either::Right(Either::Right(Either::Right(Either::Left(value)))),
            |error| Either::Right(Either::Right(Either::Right(Either::Left(error)))),
        );
        spawn_when_any_branch(
            s5,
            env.clone(),
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Left(
                    value,
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Left(
                    error,
                )))))
            },
        );
        spawn_when_any_branch(
            s6,
            env.clone(),
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Left(value),
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Left(error),
                )))))
            },
        );
        spawn_when_any_branch(
            s7,
            env.clone(),
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Right(Either::Left(value)),
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Right(Either::Left(error)),
                )))))
            },
        );
        spawn_when_any_branch(
            s8,
            env,
            tx.clone(),
            |value| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Right(Either::Right(value)),
                )))))
            },
            |error| {
                Either::Right(Either::Right(Either::Right(Either::Right(Either::Right(
                    Either::Right(Either::Right(error)),
                )))))
            },
        );
        drop(tx);
        let completion = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        completion
    }
}

pub struct WhenAnyVec<S> {
    senders: Vec<S>,
}

pub fn when_any_vec<S>(senders: Vec<S>) -> WhenAnyVec<S>
where
    S: Sender,
{
    WhenAnyVec { senders }
}

impl<S> Sender for WhenAnyVec<S>
where
    S: Sender + Send + 'static,
    S::Output: Send + 'static,
    S::Error: Send + 'static,
{
    type Output = Indexed<S::Output>;
    type Error = Indexed<S::Error>;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        merge_sender_envs(self.senders.iter().map(Sender::env).collect())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        if self.senders.is_empty() {
            return CompletionSignatures::stopped();
        }

        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env.clone(), &stop_source);
        when_any_completion_signatures::<Self::Output, Self::Error>(
            self.senders
                .iter()
                .map(|sender| sender.completion_signatures_with_env(&env)),
        )
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        if self.senders.is_empty() {
            return Completion::Stopped;
        }
        if env
            .query::<GetStopToken>()
            .unwrap_or_default()
            .stop_requested()
        {
            return Completion::Stopped;
        }

        let stop_source = InplaceStopSource::new();
        let env = joined_stop_env(env, &stop_source);
        let (tx, rx) = mpsc::channel();
        for (index, sender) in self.senders.into_iter().enumerate() {
            let tx = tx.clone();
            let env = env.clone();
            thread::spawn(move || {
                let completion = sender.submit_with_env(env);
                let _ = tx.send((index, completion));
            });
        }
        drop(tx);

        let (index, completion) = rx.recv().expect("when_any sender set was non-empty");
        stop_source.request_stop();
        match completion {
            Completion::Value(value) => Completion::Value(Indexed { index, value }),
            Completion::Error(error) => Completion::Error(Indexed {
                index,
                value: error,
            }),
            Completion::Stopped => Completion::Stopped,
        }
    }
}

pub fn spawn_future<S, T>(sender: S, token: T) -> Split<Associate<S, T>>
where
    S: Sender + Send + 'static,
    T: ScopeToken,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    let frame = operation_frame_from_env(&sender.env());
    spawn_future_started_with_frame(associate(sender, token), frame)
}

pub fn spawn_future_with_env<S, T>(
    sender: S,
    token: T,
    env: Env,
) -> Split<WriteEnv<Associate<S, T>>>
where
    S: Sender + Send + 'static,
    T: ScopeToken,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    let frame_env = sender.env().merge(env.clone());
    let frame = operation_frame_from_env(&frame_env);
    spawn_future_started_with_frame(write_env(associate(sender, token), env), frame)
}

struct SharedState<S, T, E> {
    sender: Mutex<Option<S>>,
    result: Mutex<Option<Completion<T, E>>>,
    frame: Mutex<Option<MemoryBlock>>,
    abandon_stop_source: Mutex<Option<InplaceStopSource>>,
    handles: AtomicUsize,
    ready: Condvar,
}

pub struct Split<S>
where
    S: Sender,
{
    env: Env,
    completion_signatures: CompletionSignatures,
    state: Arc<SharedState<S, S::Output, S::Error>>,
}

impl<S> Clone for Split<S>
where
    S: Sender,
{
    fn clone(&self) -> Self {
        self.state.handles.fetch_add(1, Ordering::SeqCst);
        Self {
            env: self.env.clone(),
            completion_signatures: self.completion_signatures.clone(),
            state: self.state.clone(),
        }
    }
}

impl<S> Drop for Split<S>
where
    S: Sender,
{
    fn drop(&mut self) {
        if self.state.handles.fetch_sub(1, Ordering::SeqCst) == 1 {
            if let Some(stop_source) = self
                .state
                .abandon_stop_source
                .lock()
                .expect("split abandon stop source poisoned")
                .take()
            {
                stop_source.request_stop();
            }
        }
    }
}

pub fn split<S>(sender: S) -> Split<S>
where
    S: Sender + Send + 'static,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    let env = sender.env();
    let completion_signatures = sender.completion_signatures();
    Split {
        env,
        completion_signatures,
        state: Arc::new(SharedState {
            sender: Mutex::new(Some(sender)),
            result: Mutex::new(None),
            frame: Mutex::new(None),
            abandon_stop_source: Mutex::new(None),
            handles: AtomicUsize::new(1),
            ready: Condvar::new(),
        }),
    }
}

pub fn ensure_started<S>(sender: S) -> Split<S>
where
    S: Sender + Send + 'static,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    let split = split(sender);
    split.start_once(Env::new());
    split
}

fn ensure_started_with_frame<S>(sender: S, frame: Option<MemoryBlock>) -> Split<S>
where
    S: Sender + Send + 'static,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    let split = split(sender);
    split.keep_frame(frame);
    split.start_once(Env::new());
    split
}

fn spawn_future_started_with_frame<S>(sender: S, frame: Option<MemoryBlock>) -> Split<S>
where
    S: Sender + Send + 'static,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    let split = split(sender);
    let stop_source = InplaceStopSource::new();
    split.keep_frame(frame);
    split.enable_abandon_stop(stop_source.clone());
    split.start_once(Env::with::<GetStopToken>(stop_source.token()));
    split
}

fn operation_frame_from_env(env: &Env) -> Option<MemoryBlock> {
    env.get::<GetFrameAllocator>()
        .map(|allocator| allocator.allocate_frame(64, std::mem::align_of::<usize>()))
}

impl<S> Split<S>
where
    S: Sender + Send + 'static,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    fn keep_frame(&self, frame: Option<MemoryBlock>) {
        if frame.is_some() {
            *self.state.frame.lock().expect("split frame poisoned") = frame;
        }
    }

    fn enable_abandon_stop(&self, stop_source: InplaceStopSource) {
        *self
            .state
            .abandon_stop_source
            .lock()
            .expect("split abandon stop source poisoned") = Some(stop_source);
    }

    fn start_once(&self, env: Env) {
        let sender = self
            .state
            .sender
            .lock()
            .expect("split sender poisoned")
            .take();
        if let Some(sender) = sender {
            let state = self.state.clone();
            thread::spawn(move || {
                let completion = sender.submit_with_env(env);
                *state.result.lock().expect("split result poisoned") = Some(completion);
                state.ready.notify_all();
            });
        }
    }
}

impl<S> Sender for Split<S>
where
    S: Sender + Send + 'static,
    S::Output: Clone + Send + 'static,
    S::Error: Clone + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.env.clone()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures.clone()
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let guard = self.state.sender.lock().expect("split sender poisoned");
        guard
            .as_ref()
            .map(|sender| sender.completion_signatures_with_env(env))
            .unwrap_or_else(|| self.completion_signatures.clone())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.start_once(env);
        let mut guard = self.state.result.lock().expect("split result poisoned");
        loop {
            if let Some(completion) = guard.clone() {
                drop(guard);
                let _ = self
                    .state
                    .frame
                    .lock()
                    .expect("split frame poisoned")
                    .take();
                return completion;
            }
            guard = self.state.ready.wait(guard).expect("split result poisoned");
        }
    }
}

#[derive(Default)]
struct AsyncScopeState {
    in_flight: Mutex<usize>,
    empty: Condvar,
}

impl AsyncScopeState {
    fn begin(&self) {
        *self.in_flight.lock().expect("async scope poisoned") += 1;
    }

    fn finish(&self) {
        let mut in_flight = self.in_flight.lock().expect("async scope poisoned");
        *in_flight = in_flight.saturating_sub(1);
        if *in_flight == 0 {
            self.empty.notify_all();
        }
    }

    fn wait_empty(&self) {
        let mut in_flight = self.in_flight.lock().expect("async scope poisoned");
        while *in_flight != 0 {
            in_flight = self.empty.wait(in_flight).expect("async scope poisoned");
        }
    }

    fn op_count(&self) -> usize {
        *self.in_flight.lock().expect("async scope poisoned")
    }
}

struct ScopeTaskGuard {
    state: Arc<AsyncScopeState>,
}

impl Drop for ScopeTaskGuard {
    fn drop(&mut self) {
        self.state.finish();
    }
}

#[derive(Clone)]
pub struct AsyncScope {
    handles: Arc<Mutex<Vec<TaskHandle<()>>>>,
    state: Arc<AsyncScopeState>,
    stop_source: InplaceStopSource,
}

impl Default for AsyncScope {
    fn default() -> Self {
        Self {
            handles: Arc::new(Mutex::new(Vec::new())),
            state: Arc::new(AsyncScopeState::default()),
            stop_source: InplaceStopSource::new(),
        }
    }
}

impl AsyncScope {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.op_count() == 0
    }

    pub fn op_count(&self) -> usize {
        self.state.op_count()
    }

    pub fn request_stop(&self) {
        self.stop_source.request_stop();
    }

    pub fn spawn<S>(&self, sender: S)
    where
        S: Sender + Send + 'static,
        S::Output: Send + 'static,
        S::Error: Send + 'static,
    {
        self.spawn_with_env(sender, Env::new());
    }

    pub fn spawn_with_env<S>(&self, sender: S, env: Env)
    where
        S: Sender + Send + 'static,
        S::Output: Send + 'static,
        S::Error: Send + 'static,
    {
        self.state.begin();
        let state = self.state.clone();
        let frame_env = sender.env().merge(env.clone());
        let frame = operation_frame_from_env(&frame_env);
        let parent = env.query::<GetStopToken>().unwrap_or_default();
        let stop_token = parent.join(self.stop_source.token());
        let env = env.merge(Env::with::<GetStopToken>(stop_token));
        let handle = ThreadScheduler.spawn(move || {
            let _guard = ScopeTaskGuard { state };
            let _frame = frame;
            let _ = sender.submit_with_env(env);
        });
        self.handles
            .lock()
            .expect("async scope poisoned")
            .push(handle);
    }

    pub fn spawn_future<S>(&self, sender: S) -> Split<S>
    where
        S: Sender + Send + 'static,
        S::Output: Clone + Send + 'static,
        S::Error: Clone + Send + 'static,
    {
        let frame = operation_frame_from_env(&sender.env());
        let future = ensure_started_with_frame(sender, frame);
        let wait_for_completion = future.clone();
        self.state.begin();
        let state = self.state.clone();
        let stop_token = self.stop_source.token();
        let handle = ThreadScheduler.spawn(move || {
            let _guard = ScopeTaskGuard { state };
            let _ = wait_for_completion.submit_with_env(Env::with::<GetStopToken>(stop_token));
        });
        self.handles
            .lock()
            .expect("async scope poisoned")
            .push(handle);
        future
    }

    pub fn nest<S>(&self, sender: S) -> AsyncScopeNest<S>
    where
        S: Sender,
    {
        AsyncScopeNest {
            sender,
            scope: self.clone(),
        }
    }

    pub fn on_empty(&self) -> ScopeJoin {
        ScopeJoin {
            scope: self.clone(),
        }
    }

    pub fn join(self) -> ScopeJoin {
        ScopeJoin { scope: self }
    }
}

pub struct AsyncScopeNest<S> {
    sender: S,
    scope: AsyncScope,
}

impl<S> Sender for AsyncScopeNest<S>
where
    S: Sender,
{
    type Output = S::Output;
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn env(&self) -> Env {
        self.sender.env()
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        let env = joined_stop_env(env.clone(), &self.scope.stop_source);
        self.sender
            .completion_signatures_with_env(&env)
            .union(&CompletionSignatures::stopped())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        self.scope.state.begin();
        let _guard = ScopeTaskGuard {
            state: self.scope.state.clone(),
        };
        let env = joined_stop_env(env, &self.scope.stop_source);
        self.sender.submit_with_env(env)
    }
}

pub struct StartNow {
    scope: AsyncScope,
}

impl StartNow {
    pub fn async_wait(self) -> ScopeJoin {
        self.scope.on_empty()
    }
}

pub trait StartNowTuple: Sized {
    fn spawn_all_with_env(self, scope: &AsyncScope, env: Env);

    fn spawn_all(self, scope: &AsyncScope) {
        self.spawn_all_with_env(scope, Env::new());
    }
}

pub fn start_now<T>(scope: AsyncScope, senders: T) -> StartNow
where
    T: StartNowTuple,
{
    senders.spawn_all(&scope);
    StartNow { scope }
}

pub fn start_now_with_env<T>(scope: AsyncScope, senders: T, env: Env) -> StartNow
where
    T: StartNowTuple,
{
    senders.spawn_all_with_env(&scope, env);
    StartNow { scope }
}

impl StartNowTuple for () {
    fn spawn_all_with_env(self, _scope: &AsyncScope, _env: Env) {}
}

macro_rules! impl_start_now_tuple {
    ($($sender:ident $index:tt),+) => {
        impl<$($sender),+> StartNowTuple for ($($sender,)+)
        where
            $($sender: Sender + Send + 'static,)+
            $($sender::Output: Send + 'static,)+
            $($sender::Error: Send + 'static,)+
        {
            fn spawn_all_with_env(self, scope: &AsyncScope, env: Env) {
                $(scope.spawn_with_env(self.$index, env.clone());)+
            }
        }
    };
}

impl_start_now_tuple!(S1 0);
impl_start_now_tuple!(S1 0, S2 1);
impl_start_now_tuple!(S1 0, S2 1, S3 2);
impl_start_now_tuple!(S1 0, S2 1, S3 2, S4 3);
impl_start_now_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4);
impl_start_now_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4, S6 5);
impl_start_now_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4, S6 5, S7 6);
impl_start_now_tuple!(S1 0, S2 1, S3 2, S4 3, S5 4, S6 5, S7 6, S8 7);

pub struct ScopeJoin {
    scope: AsyncScope,
}

impl Sender for ScopeJoin {
    type Output = ();
    type Error = Infallible;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, _env: Env) -> Completion<Self::Output, Self::Error> {
        self.scope.state.wait_empty();
        let handles = self
            .scope
            .handles
            .lock()
            .expect("async scope poisoned")
            .drain(..)
            .collect::<Vec<_>>();
        for handle in handles {
            handle.join();
        }
        Completion::Value(())
    }
}

pub struct RepeatNSender<S> {
    sender: S,
    count: usize,
}

pub fn repeat_n_sender<S>(sender: S, count: usize) -> RepeatNSender<S>
where
    S: Sender<Output = ()> + Clone,
{
    RepeatNSender { sender, count }
}

impl<S> Sender for RepeatNSender<S>
where
    S: Sender<Output = ()> + Clone,
{
    type Output = ();
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        if self.count == 0 {
            CompletionSignatures::value::<()>()
        } else {
            self.sender
                .completion_signatures_with_env(env)
                .transform_values_to::<()>()
        }
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        for _ in 0..self.count {
            let sender = self.sender.clone();
            match sender.submit_with_env(env.clone()) {
                Completion::Value(()) => {}
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }
        Completion::Value(())
    }
}

pub fn repeat_n<F, S>(count: usize, factory: F) -> RepeatN<F>
where
    F: FnMut(usize) -> S,
    S: Sender<Output = ()>,
{
    RepeatN {
        count,
        factory,
        _marker: PhantomData,
    }
}

pub struct RepeatN<F> {
    count: usize,
    factory: F,
    _marker: PhantomData<fn()>,
}

impl<F, S, E> Sender for RepeatN<F>
where
    F: FnMut(usize) -> S,
    S: Sender<Output = (), Error = E>,
{
    type Output = ();
    type Error = E;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        if self.count == 0 {
            CompletionSignatures::value::<()>()
        } else {
            CompletionSignatures::for_sender::<Self>()
        }
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let mut factory = self.factory;
        for index in 0..self.count {
            match factory(index).submit_with_env(env.clone()) {
                Completion::Value(()) => {}
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }
        Completion::Value(())
    }
}

pub struct RepeatUntilSender<S> {
    sender: S,
}

pub fn repeat_until<S>(sender: S) -> RepeatUntilSender<S>
where
    S: Sender + Clone,
    S::Output: Into<bool> + 'static,
{
    RepeatUntilSender { sender }
}

impl<S> Sender for RepeatUntilSender<S>
where
    S: Sender + Clone,
    S::Output: Into<bool> + 'static,
{
    type Output = ();
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .transform_values_to::<()>()
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        loop {
            match self.sender.clone().submit_with_env(env.clone()) {
                Completion::Value(done) => {
                    if done.into() {
                        return Completion::Value(());
                    }
                }
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }
    }
}

pub struct RepeatUntil<F> {
    factory: F,
}

pub fn repeat_until_with<F, S>(factory: F) -> RepeatUntil<F>
where
    F: FnMut() -> S,
    S: Sender,
    S::Output: Into<bool>,
{
    RepeatUntil { factory }
}

impl<F, S, E> Sender for RepeatUntil<F>
where
    F: FnMut() -> S,
    S: Sender<Error = E>,
    S::Output: Into<bool>,
{
    type Output = ();
    type Error = E;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let mut factory = self.factory;
        loop {
            match factory().submit_with_env(env.clone()) {
                Completion::Value(done) => {
                    if done.into() {
                        return Completion::Value(());
                    }
                }
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }
    }
}

pub struct RepeatSender<S> {
    sender: S,
}

pub fn repeat<S>(sender: S) -> RepeatSender<S>
where
    S: Sender<Output = ()> + Clone,
{
    RepeatSender { sender }
}

impl<S> Sender for RepeatSender<S>
where
    S: Sender<Output = ()> + Clone,
{
    type Output = ();
    type Error = S::Error;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn completion_signatures(&self) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.completion_signatures_with_env(&Env::new())
    }

    fn completion_signatures_with_env(&self, env: &Env) -> CompletionSignatures
    where
        Self::Output: 'static,
        Self::Error: 'static,
    {
        self.sender
            .completion_signatures_with_env(env)
            .filter(|signature| signature.disposition() != CompletionDisposition::Value)
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        loop {
            match self.sender.clone().submit_with_env(env.clone()) {
                Completion::Value(()) => {}
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }
    }
}

pub struct Repeat<F> {
    factory: F,
}

pub fn repeat_with<F, S>(factory: F) -> Repeat<F>
where
    F: FnMut() -> S,
    S: Sender<Output = ()>,
{
    Repeat { factory }
}

impl<F, S, E> Sender for Repeat<F>
where
    F: FnMut() -> S,
    S: Sender<Output = (), Error = E>,
{
    type Output = ();
    type Error = E;

    fn submit(self) -> Completion<Self::Output, Self::Error> {
        self.submit_with_env(Env::new())
    }

    fn submit_with_env(self, env: Env) -> Completion<Self::Output, Self::Error> {
        let mut factory = self.factory;
        loop {
            match factory().submit_with_env(env.clone()) {
                Completion::Value(()) => {}
                Completion::Error(error) => return Completion::Error(error),
                Completion::Stopped => return Completion::Stopped,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn square(value: i32) -> i32 {
        value * value
    }

    #[test]
    fn just_then_sync_wait() {
        let result = sync_wait(just(21).then(|value| value * 2));
        assert_eq!(result, Ok(Some(42)));
    }

    #[test]
    fn connect_delivers_to_receiver() {
        let receiver = RecordingReceiver::<i32, Infallible>::new();
        submit(just(41).then(|value| value + 1), receiver.clone());
        assert_eq!(receiver.completion(), Some(Completion::Value(42)));
    }

    #[test]
    fn let_value_flattens_sender_returning_function() {
        let sender = just(20).let_value(|value| just(value + 22));
        assert_eq!(sync_wait(sender), Ok(Some(42)));
    }

    #[test]
    fn let_error_recovers_from_error() {
        let sender = just_error_as::<usize, _>("failed").let_error(|error| just(error.len()));
        assert_eq!(sync_wait(sender), Ok(Some(6)));
    }

    #[test]
    fn stopped_can_be_mapped_to_optional() {
        let sender = just_stopped::<i32, Infallible>().stopped_as_optional();
        assert_eq!(sync_wait(sender), Ok(Some(None)));
    }

    #[test]
    fn stopped_can_be_mapped_to_value() {
        let sender = just_stopped::<i32, Infallible>().upon_stopped(|| 42);
        assert_eq!(sync_wait(sender), Ok(Some(42)));
    }

    #[test]
    fn when_all_matches_readme_shape() {
        let scheduler = get_parallel_scheduler();
        let work = when_all((
            on(scheduler, just(0).then(square)),
            on(scheduler, just(1).then(square)),
            on(scheduler, just(2).then(square)),
        ));

        assert_eq!(sync_wait(work), Ok(Some((0, 1, 4))));
    }

    #[test]
    fn when_all_vec_preserves_order() {
        fn plus_one(value: i32) -> i32 {
            value + 1
        }

        let work = when_all_vec(vec![
            just(1).then(plus_one),
            just(2).then(plus_one),
            just(3).then(plus_one),
        ]);

        assert_eq!(sync_wait(work), Ok(Some(vec![2, 3, 4])));
    }

    #[test]
    fn when_all_propagates_error() {
        let work = when_all((
            just_error::<&'static str>("boom"),
            just(1).map_error(|never| match never {}),
        ));

        assert_eq!(sync_wait(work), Err("boom"));
    }

    #[test]
    fn bulk_mutates_value_for_each_index() {
        let sender = just(vec![0; 4]).bulk(4, |index, values| values[index] = index * index);
        assert_eq!(sync_wait(sender), Ok(Some(vec![0, 1, 4, 9])));
    }

    #[test]
    fn static_thread_pool_runs_scheduled_work() {
        let pool = StaticThreadPool::new(2);
        let sender = on(pool.scheduler(), just_from(|| thread::current().id()));
        let worker = sync_wait(sender)
            .expect("sender failed")
            .expect("sender stopped");
        assert_ne!(worker, thread::current().id());
    }

    #[test]
    fn split_replays_one_shared_result() {
        let calls = Arc::new(AtomicUsize::new(0));
        let sender = {
            let calls = calls.clone();
            just_from(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                42
            })
            .split()
        };

        assert_eq!(sync_wait(sender.clone()), Ok(Some(42)));
        assert_eq!(sync_wait(sender), Ok(Some(42)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn ensure_started_eagerly_starts_sender() {
        let started = Arc::new(AtomicBool::new(false));
        let sender = {
            let started = started.clone();
            just_from(move || {
                started.store(true, Ordering::SeqCst);
                7
            })
            .ensure_started()
        };

        while !started.load(Ordering::SeqCst) {
            thread::yield_now();
        }
        assert_eq!(sync_wait(sender), Ok(Some(7)));
    }

    #[test]
    fn async_scope_waits_for_spawned_work() {
        let scope = AsyncScope::new();
        let count = Arc::new(AtomicUsize::new(0));
        for _ in 0..8 {
            let count = count.clone();
            scope.spawn(just_from(move || {
                count.fetch_add(1, Ordering::SeqCst);
            }));
        }

        assert_eq!(sync_wait(scope.on_empty()), Ok(Some(())));
        assert_eq!(count.load(Ordering::SeqCst), 8);
    }

    #[test]
    fn repeat_n_stops_on_first_error() {
        let sender = repeat_n(4, |index| {
            just(index)
                .map_error(|never| -> &'static str { match never {} })
                .then_result(|index| if index == 2 { Err("bad") } else { Ok(()) })
        });

        assert_eq!(sync_wait(sender), Err("bad"));
    }

    #[test]
    fn retry_with_rebuilds_sender_until_success() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let sender = retry_n_with(3, {
            let attempts = attempts.clone();
            move || {
                let attempts = attempts.clone();
                just_from(move || attempts.fetch_add(1, Ordering::SeqCst) + 1)
                    .map_error(|never| -> &'static str { match never {} })
                    .then_result(|attempt| if attempt < 3 { Err("not yet") } else { Ok(42) })
            }
        });

        assert_eq!(sync_wait(sender), Ok(Some(42)));
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn materialize_and_dematerialize_round_trip() {
        let sender = just(42).materialize();
        assert_eq!(sync_wait(sender), Ok(Some(Completion::Value(42))));

        let sender = dematerialize(just(Completion::<_, &'static str>::Value(7)));
        assert_eq!(sync_wait(sender), Ok(Some(7)));
    }

    #[test]
    fn finally_runs_cleanup_after_value() {
        let cleaned = Arc::new(AtomicBool::new(false));
        let cleanup = {
            let cleaned = cleaned.clone();
            just_from(move || {
                cleaned.store(true, Ordering::SeqCst);
            })
        };

        let sender = just(42).finally(cleanup);
        assert_eq!(sync_wait(sender), Ok(Some(42)));
        assert!(cleaned.load(Ordering::SeqCst));
    }

    #[test]
    fn ignore_all_values_discards_success_payload() {
        let sender = just(42).ignore_all_values();
        assert_eq!(sync_wait(sender), Ok(Some(())));
    }

    #[test]
    fn transfer_when_all_runs_joined_work_on_scheduler() {
        let pool = StaticThreadPool::new(2);
        let sender = transfer_when_all(pool.scheduler(), (just(1), just(2)));
        assert_eq!(sync_wait(sender), Ok(Some((1, 2))));
    }

    #[test]
    fn when_any_vec_returns_first_completed_sender() {
        let sender = when_any_vec(vec![
            on(
                ThreadScheduler,
                just_from(|| {
                    thread::sleep(std::time::Duration::from_millis(25));
                    1
                })
                .boxed(),
            ),
            on(ThreadScheduler, just(2).boxed()),
        ]);

        assert_eq!(sync_wait(sender), Ok(Some(Indexed { index: 1, value: 2 })));
    }
}

// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! Dynamic workers: the `workerLoader` binding's namespaces, each a set of workers loaded at
//! runtime from code a worker supplies.
//!
//! A loaded worker is a [`WorkerStub`]. Its startup (fetching the source, compiling, linking)
//! runs as one shared future that begins as soon as the worker is loaded; the entrypoints and
//! classes handed out before it resolves wait on it, and a startup failure is the error every one
//! of them fails with.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::rc::Weak;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use futures::future::Shared;
use kj_rs::KjMaybe;
use kj_rs::KjOwn;
use kj_rs::KjRc;
use worker::Interface;

use crate::Result;
use crate::bridge::ffi;
use crate::channels::ActorClass;
use crate::channels::ActorClassChannel;
use crate::channels::Channel;
use crate::channels::DynamicSource;
use crate::channels::Frankenvalue;
use crate::channels::NewActor;
use crate::channels::PendingToken;
use crate::channels::RequestMetadata;
use crate::channels::SubrequestChannel;
use crate::channels::TokenUsage;
use crate::channels::WorkerInterface;
use crate::channels::attach;
use crate::config::Factory;
use crate::config::Server;
use crate::worker::WorkerService;

/// One `workerLoader` namespace. Bindings with the same `id` share a namespace, so a worker
/// loaded under a name by one binding is the one another finds under that name.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LoaderMode {
    Ordinary,
    Factory,
    Delegated,
}

#[derive(Default)]
struct NamespaceGrants {
    children: HashMap<String, Rc<WorkerLoaderNamespace>>,
    revoked_keys: HashSet<String>,
    revoked_prefixes: HashSet<String>,
    reject_all: bool,
}

pub struct WorkerLoaderNamespace {
    server: Weak<Server>,
    name: String,
    mode: LoaderMode,
    inherit_tails: bool,
    revoked: Cell<bool>,
    grants: RefCell<NamespaceGrants>,
    /// The named workers. A worker that aborts its isolate leaves the map, so the next load under
    /// its name compiles afresh. Unnamed workers are owned by their JS handles alone.
    isolates: RefCell<HashMap<String, Rc<WorkerStub>>>,
}

impl WorkerLoaderNamespace {
    /// `name` is the binding's name, for error logging.
    #[must_use]
    pub fn new(
        server: Weak<Server>,
        name: String,
        mode: LoaderMode,
        inherit_tails: bool,
    ) -> Rc<Self> {
        Rc::new(Self {
            server,
            name,
            mode,
            inherit_tails,
            revoked: Cell::new(false),
            grants: RefCell::new(NamespaceGrants::default()),
            isolates: RefCell::new(HashMap::new()),
        })
    }

    pub fn matches(&self, mode: LoaderMode, inherit_tails: bool) -> bool {
        self.mode == mode && self.inherit_tails == inherit_tails
    }

    pub fn require_factory(&self) -> Result<()> {
        if self.mode != LoaderMode::Factory {
            return Err(kj::failed!(
                "jsg.Error: This binding is not a WorkerLoader factory."
            ));
        }
        Ok(())
    }

    fn require_active(&self) -> Result<()> {
        if self.revoked.get() {
            return Err(kj::failed!(
                "jsg.Error: WorkerLoader namespace has been revoked."
            ));
        }
        Ok(())
    }

    fn require_key(name: &str) -> Result<()> {
        if name.is_empty() || name.len() > 256 {
            return Err(kj::failed!(
                "jsg.TypeError: WorkerLoader namespace keys must contain between 1 and 256 bytes."
            ));
        }
        Ok(())
    }

    pub fn create_namespace(&self, name: &str) -> Result<LoaderGrant> {
        self.require_factory()?;
        Self::require_key(name)?;
        let mut grants = self.grants.borrow_mut();
        if grants.reject_all
            || grants.revoked_keys.contains(name)
            || grants
                .revoked_prefixes
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            return Err(kj::failed!(
                "jsg.Error: WorkerLoader namespace has been revoked."
            ));
        }
        if let Some(child) = grants.children.get(name) {
            return Ok(LoaderGrant::delegable(Rc::clone(child)));
        }
        if grants.children.len() >= 1024 {
            return Err(kj::failed!(
                "jsg.Error: WorkerLoader namespace capacity exceeded."
            ));
        }
        let child = Self::new(
            self.server.clone(),
            self.name.clone(),
            LoaderMode::Delegated,
            false,
        );
        grants.children.insert(name.to_owned(), Rc::clone(&child));
        Ok(LoaderGrant::delegable(child))
    }

    pub fn revoke_namespace(&self, name: &str) -> Result<()> {
        self.require_factory()?;
        Self::require_key(name)?;
        let child = {
            let mut grants = self.grants.borrow_mut();
            grants.tombstone(name, false);
            grants.children.remove(name)
        };
        if let Some(child) = child {
            child.revoke();
        }
        Ok(())
    }

    pub fn revoke_prefix(&self, prefix: &str) -> Result<()> {
        self.require_factory()?;
        let bytes = prefix.as_bytes();
        let valid = matches!(bytes.len(), 65 | 82)
            && bytes.get(64) == Some(&b'/')
            && bytes.last() == Some(&b'/')
            && bytes.iter().enumerate().all(|(i, byte)| {
                i == 64 || i == bytes.len() - 1 || matches!(*byte, b'0'..=b'9' | b'a'..=b'f')
            });
        if !valid {
            return Err(kj::failed!(
                "jsg.TypeError: WorkerLoader namespace prefix is invalid."
            ));
        }
        let mut removed = Vec::new();
        {
            let mut grants = self.grants.borrow_mut();
            grants.tombstone(prefix, true);
            grants.children.retain(|key, child| {
                if !key.starts_with(prefix) {
                    return true;
                }
                removed.push(Rc::clone(child));
                false
            });
        }
        for child in removed {
            child.revoke();
        }
        Ok(())
    }

    fn revoke(&self) {
        self.revoked.set(true);
        let isolates = std::mem::take(&mut *self.isolates.borrow_mut());
        drop(isolates);
    }

    /// Loads (or, under a `name` already loaded, finds) a dynamic worker.
    pub fn load(
        self: &Rc<Self>,
        name: Option<&str>,
        source: KjOwn<DynamicSource>,
    ) -> Result<Rc<WorkerStub>> {
        self.require_active()?;
        if self.mode == LoaderMode::Factory {
            return Err(kj::failed!(
                "jsg.Error: WorkerLoader factories cannot load Workers directly."
            ));
        }
        let server = self
            .server
            .upgrade()
            .ok_or_else(|| kj::failed!("the server is shutting down"))?;
        let factory = server.factory();
        // Keep tenant-provided cache and namespace keys out of isolate names used in logs.
        let isolate_name = || format!("{}:dynamic:{:032x}", self.name, rand::random::<u128>());
        let stub = match name {
            Some(name) => {
                if name.len() > 1024 {
                    return Err(kj::failed!(
                        "jsg.TypeError: Dynamic Worker id exceeds 1024 bytes."
                    ));
                }
                if let Some(stub) = self.isolates.borrow().get(name) {
                    return Ok(Rc::clone(stub));
                }
                let evicted = {
                    let mut isolates = self.isolates.borrow_mut();
                    if isolates.len() >= 64 {
                        let key = isolates.iter().find_map(|(key, stub)| {
                            (Rc::strong_count(stub) == 1 && stub.started_service().is_ok())
                                .then(|| key.clone())
                        });
                        let Some(key) = key else {
                            return Err(kj::failed!(
                                "jsg.Error: WorkerLoader cache capacity exceeded."
                            ));
                        };
                        isolates.remove(&key)
                    } else {
                        None
                    }
                };
                drop(evicted);
                let stub = WorkerStub::new(
                    Rc::clone(factory),
                    self,
                    isolate_name(),
                    source,
                    Some(name.to_owned()),
                );
                self.isolates
                    .borrow_mut()
                    .insert(name.to_owned(), Rc::clone(&stub));
                stub
            }
            None => WorkerStub::new(Rc::clone(factory), self, isolate_name(), source, None),
        };

        // Startup runs whether or not anything calls the worker, and the task holds the stub
        // until it is done: an unnamed stub's only other owner is its JS handle, which GC may drop
        // while the source is still being fetched (the fetch re-enters the loading worker), and
        // an aborted named stub has left the map. A stub dropped before its service exists would
        // leave that service never unlinked.
        let keep = Rc::clone(&stub);
        factory.spawn_detached(async move {
            // A startup failure reaches the callers that await the stub.
            let _ = keep.startup().await;
        });
        Ok(stub)
    }

    /// Drops every loaded worker's links, as the server does its own at teardown.
    pub fn unlink(&self) {
        for stub in self.isolates.borrow().values() {
            stub.unlink();
        }
        for child in self.grants.borrow().children.values() {
            child.unlink();
        }
    }
}

impl NamespaceGrants {
    fn tombstone(&mut self, name: &str, prefix: bool) {
        let keys = if prefix {
            &self.revoked_prefixes
        } else {
            &self.revoked_keys
        };
        if self.reject_all || keys.contains(name) {
            return;
        }
        if self.revoked_keys.len() + self.revoked_prefixes.len() >= 16384 {
            self.reject_all = true;
            self.revoked_keys.clear();
            self.revoked_prefixes.clear();
        } else if prefix {
            self.revoked_prefixes.insert(name.to_owned());
        } else {
            self.revoked_keys.insert(name.to_owned());
        }
    }
}

// A grant can create a recipient grant that cannot be delegated again. The issuer remains usable.
pub struct LoaderGrant {
    namespace: Rc<WorkerLoaderNamespace>,
    can_transfer: bool,
}

#[expect(clippy::unnecessary_box_returns, reason = "cxx requires a Box")]
impl LoaderGrant {
    pub fn root(namespace: Rc<WorkerLoaderNamespace>) -> Self {
        Self {
            namespace,
            can_transfer: false,
        }
    }

    fn delegable(namespace: Rc<WorkerLoaderNamespace>) -> Self {
        Self {
            namespace,
            can_transfer: true,
        }
    }

    pub fn is_delegated_loader(&self) -> bool {
        self.namespace.mode == LoaderMode::Delegated
    }

    pub fn transfer_loader_grant(&self) -> Result<Box<Self>> {
        if self.namespace.mode != LoaderMode::Delegated {
            return Err(kj::failed!(
                "jsg.DOMException(DataCloneError): This WorkerLoader cannot be delegated."
            ));
        }
        if !self.can_transfer {
            return Err(kj::failed!(
                "jsg.DOMException(DataCloneError): This WorkerLoader cannot be delegated again."
            ));
        }
        self.namespace.require_active()?;
        Ok(Box::new(Self::root(Rc::clone(&self.namespace))))
    }

    pub fn load_from_grant(
        &self,
        name: KjMaybe<&str>,
        source: KjOwn<DynamicSource>,
    ) -> Result<Box<crate::channels::WorkerStub>> {
        Ok(Box::new(crate::channels::WorkerStub(
            self.namespace.load(name.into(), source)?,
        )))
    }
}

/// Invokes the loader's name- and identity-checked eviction on the event-loop thread.
#[derive(Clone)]
pub struct IsolateEviction(Rc<dyn Fn()>);

impl IsolateEviction {
    pub(crate) fn evict(&self) {
        (self.0)();
    }
}

/// A loaded dynamic worker. The runtime's `WorkerStubChannel`.
pub struct WorkerStub {
    /// Resolves with the started worker, or the startup error. Only clones are polled, so the
    /// result stays readable here (`Shared::peek`).
    startup: Shared<LocalBoxFuture<'static, Result<Rc<WorkerService>>>>,
    unlinked: Cell<bool>,
    namespace: Weak<WorkerLoaderNamespace>,
    cache_identity: Rc<()>,
}

impl WorkerStub {
    /// `on_abort` runs (once) when the worker aborts its isolate; a named stub uses it to leave
    /// its namespace. The stub's startup compiles the worker from its source (which the factory
    /// fetches) and links it.
    fn new(
        factory: Rc<Factory>,
        namespace: &Rc<WorkerLoaderNamespace>,
        isolate_name: String,
        source: KjOwn<DynamicSource>,
        cache_key: Option<String>,
    ) -> Rc<Self> {
        let fired = Cell::new(false);
        let owner = Rc::downgrade(namespace);
        let cache_identity = Rc::new(());
        let identity = Rc::clone(&cache_identity);
        let abort_owner = owner.clone();
        let evict: Rc<dyn Fn()> = Rc::new(move || {
            if fired.replace(true) {
                return;
            }
            if let (Some(namespace), Some(key)) = (abort_owner.upgrade(), &cache_key) {
                let mut isolates = namespace.isolates.borrow_mut();
                if isolates
                    .get(key)
                    .is_some_and(|stub| Rc::ptr_eq(&stub.cache_identity, &identity))
                {
                    let removed = isolates.remove(key);
                    drop(isolates);
                    drop(removed);
                }
            }
        });
        let server = namespace.server.clone();
        let inherit_tails = namespace.inherit_tails;
        let startup_owner = owner.clone();
        let abort_isolate = IsolateEviction(Rc::clone(&evict));
        Rc::new_cyclic(|stub| {
            let stub = stub.clone();
            let startup = async move {
                let result = async {
                    Self::check_namespace(&startup_owner)?;
                    let service = WorkerService::new_dynamic(
                        factory,
                        isolate_name,
                        source,
                        server,
                        abort_isolate,
                        inherit_tails,
                        stub,
                    )
                    .await?;
                    if let Err(error) = Self::check_namespace(&startup_owner) {
                        service.unlink();
                        return Err(error);
                    }
                    Ok(service)
                }
                .await;
                if result.is_err() {
                    evict();
                }
                result
            }
            .boxed_local()
            .shared();
            Self {
                startup,
                unlinked: Cell::new(false),
                namespace: owner,
                cache_identity,
            }
        })
    }

    fn check_namespace(owner: &Weak<WorkerLoaderNamespace>) -> Result<()> {
        owner
            .upgrade()
            .ok_or_else(|| kj::failed!("jsg.Error: WorkerLoader namespace has been revoked."))?
            .require_active()
    }

    pub(crate) fn retain(owner: &Weak<Self>) -> Result<Rc<Self>> {
        let stub = owner
            .upgrade()
            .ok_or_else(|| kj::failed!("jsg.Error: Dynamic Worker is no longer available."))?;
        stub.require_active()?;
        Ok(stub)
    }

    pub(crate) fn require_active(&self) -> Result<()> {
        Self::check_namespace(&self.namespace)
    }

    fn acquire_invocation(
        &self,
        admission: &ffi::LoaderAdmission,
    ) -> Result<KjOwn<ffi::LoaderInvocationLease>> {
        Ok(ffi::acquire_loader_invocation(
            admission,
            std::ptr::from_ref(self).addr(),
        )?)
    }

    /// Resolves once the worker has started; fails with the startup error.
    pub fn startup(&self) -> Shared<LocalBoxFuture<'static, Result<Rc<WorkerService>>>> {
        self.startup.clone()
    }

    /// The started worker, once startup has resolved.
    fn service(&self) -> Result<Rc<WorkerService>> {
        Self::check_namespace(&self.namespace)?;
        self.started_service()
    }

    fn started_service(&self) -> Result<Rc<WorkerService>> {
        match self.startup.peek() {
            Some(started) => started.clone(),
            None => Err(kj::failed!("the dynamic worker has not started")),
        }
    }

    /// Drops the worker's links now. After this, dropping the stub does nothing more.
    pub fn unlink(&self) {
        if let Ok(service) = self.started_service() {
            service.unlink();
        }
        self.unlinked.set(true);
    }
}

impl Drop for WorkerStub {
    /// Unlinks the worker on the next turn of the event loop: a stub is typically dropped while
    /// another isolate is current (or by a request inside the dynamic isolate itself, through
    /// `ctx.restore()`), so its isolate cannot be entered now. A stub already unlinked has
    /// nothing left to do.
    fn drop(&mut self) {
        if self.unlinked.get() {
            return;
        }
        let Ok(service) = self.started_service() else {
            return;
        };
        let factory = Rc::clone(service.factory());
        let unlink = DeferredUnlink(service);
        factory.spawn_detached(async move { drop(unlink) });
    }
}

// The factory cancels pending tasks before unlinking services. Even if this task never runs,
// its dynamic worker must drop the loopback channels that own it.
struct DeferredUnlink(Rc<WorkerService>);

impl Drop for DeferredUnlink {
    fn drop(&mut self) {
        self.0.unlink();
    }
}

#[expect(clippy::unnecessary_box_returns, reason = "cxx requires a Box")]
impl crate::channels::WorkerStub {
    pub(crate) async fn take_python_snapshot(
        &self,
        admission: &ffi::LoaderAdmission,
    ) -> Result<Vec<u8>> {
        let _lease = self.0.acquire_invocation(admission)?;
        let service = self.0.startup().await?;
        WorkerStub::check_namespace(&self.0.namespace)?;
        service.take_python_snapshot()
    }

    pub(crate) fn entrypoint(
        &self,
        name: KjMaybe<&str>,
        props: KjOwn<Frankenvalue>,
        limits: ffi::InvocationLimits,
        admission: KjRc<ffi::LoaderAdmission>,
    ) -> Box<SubrequestChannel> {
        SubrequestChannel::new(Rc::new(DynamicEntrypoint {
            stub: Rc::clone(&self.0),
            name: Option::<&str>::from(name).map(str::to_owned),
            props,
            limits: Rc::new(limits),
            admission,
        }))
    }

    pub(crate) fn actor_class(
        &self,
        name: KjMaybe<&str>,
        props: KjOwn<Frankenvalue>,
        limits: ffi::InvocationLimits,
        admission: KjRc<ffi::LoaderAdmission>,
    ) -> Box<ActorClassChannel> {
        ActorClassChannel::new(Rc::new(DynamicActorClass {
            stub: Rc::clone(&self.0),
            name: Option::<&str>::from(name).map(str::to_owned),
            props,
            limits: Rc::new(limits),
            admission,
        }))
    }
}

pub(crate) fn dynamic_transfer_error() -> crate::Error {
    kj::failed!(
        "jsg.DOMException(DataCloneError): Entrypoints to dynamically-loaded workers cannot be \
         transferred to other Workers, because the system does not know how to reload this \
         Worker from scratch. Instead, have the parent Worker expose an entrypoint which \
         constructs the dynamic worker and forwards to it."
    )
}

/// An entrypoint of a dynamic worker. Requests made before the worker has started wait for it.
struct DynamicEntrypoint {
    stub: Rc<WorkerStub>,
    /// `None` is the default entrypoint.
    name: Option<String>,
    props: KjOwn<Frankenvalue>,
    limits: Rc<ffi::InvocationLimits>,
    admission: KjRc<ffi::LoaderAdmission>,
}

impl Channel for DynamicEntrypoint {
    fn start_request(&self, metadata: KjOwn<RequestMetadata>) -> Result<KjOwn<WorkerInterface>> {
        WorkerStub::check_namespace(&self.stub.namespace)?;
        let lease = self.stub.acquire_invocation(&self.admission)?;
        let (stub, name) = (Rc::clone(&self.stub), self.name.clone());
        let props = ffi::frankenvalue_clone(&self.props);
        let limits = Rc::clone(&self.limits);
        // Starts the request on the started worker. The request keeps the stub alive until it
        // is done: the stub's drop unlinks the worker, which a request in flight must not see.
        let start = move || -> Result<KjOwn<WorkerInterface>> {
            let channel = stub
                .service()?
                .entrypoint_with_limits(name.as_deref(), Some(props), false, Some(limits))
                .ok_or_else(|| match &name {
                    Some(name) => kj::failed!("jsg.Error: Worker has no such entrypoint: {name}"),
                    None => kj::failed!("jsg.Error: Worker has no default entrypoint."),
                })?;
            channel.start_request(metadata)
        };
        let request = if self.stub.service().is_ok() {
            start()?
        } else {
            let startup = self.stub.startup();
            worker::PromisedInterface::new(async move {
                startup.await?;
                start()
            })
            .into_kj()
        };
        Ok(attach(request, (lease, Rc::clone(&self.stub))))
    }

    fn require_allows_transfer(&self) -> Result<()> {
        Err(dynamic_transfer_error())
    }

    fn token(&self, _usage: TokenUsage) -> Result<KjOwn<PendingToken>> {
        Err(dynamic_transfer_error())
    }
}

/// A Durable Object class of a dynamic worker. `when_ready` waits for the worker to start.
struct DynamicActorClass {
    stub: Rc<WorkerStub>,
    name: Option<String>,
    props: KjOwn<Frankenvalue>,
    limits: Rc<ffi::InvocationLimits>,
    admission: KjRc<ffi::LoaderAdmission>,
}

impl DynamicActorClass {
    /// The started worker's class; `when_ready` must have resolved.
    fn inner(&self) -> Result<Rc<dyn ActorClass>> {
        WorkerStub::check_namespace(&self.stub.namespace)?;
        let service = self.stub.started_service().map_err(|_| {
            kj::failed!("ActorClassChannel is not ready yet; should have awaited whenReady()")
        })?;
        let props = ffi::frankenvalue_clone(&self.props);
        service
            .actor_class_with_limits(
                self.name.as_deref(),
                Some(props),
                false,
                Some(Rc::clone(&self.limits)),
            )
            .ok_or_else(|| match &self.name {
                Some(name) => kj::failed!("jsg.Error: Worker has no such actor class: {name}"),
                None => kj::failed!("jsg.Error: Worker has no default actor class."),
            })
    }
}

impl ActorClass for DynamicActorClass {
    fn when_ready(&self) -> LocalBoxFuture<'_, Result<()>> {
        Box::pin(async move {
            WorkerStub::check_namespace(&self.stub.namespace)?;
            self.stub.startup().await?;
            self.inner().map(drop)
        })
    }

    fn new_actor(&self, request: NewActor<'_>) -> Result<KjOwn<ffi::ActorHandle>> {
        self.inner()?.new_actor(request)
    }

    fn start_request(
        &self,
        metadata: KjOwn<RequestMetadata>,
        actor: &ffi::ActorHandle,
    ) -> Result<KjOwn<WorkerInterface>> {
        WorkerStub::check_namespace(&self.stub.namespace)?;
        let lease = self.stub.acquire_invocation(&self.admission)?;
        let request = self.inner()?.start_request(metadata, actor)?;
        Ok(attach(request, (lease, Rc::clone(&self.stub))))
    }

    fn run_on_hibernate<'a>(
        &'a self,
        metadata: KjOwn<RequestMetadata>,
        actor: &'a ffi::ActorHandle,
    ) -> LocalBoxFuture<'a, Result<()>> {
        Box::pin(async move { self.inner()?.run_on_hibernate(metadata, actor).await })
    }

    fn require_allows_transfer(&self) -> Result<()> {
        Err(dynamic_transfer_error())
    }

    fn token(&self, _usage: TokenUsage) -> Result<KjOwn<PendingToken>> {
        Err(dynamic_transfer_error())
    }
}
